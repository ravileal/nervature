use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

/// Tabela declarativa de rotas do `POST /ingest`, lida uma vez no boot.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ConfigRotas {
    #[serde(default)]
    pub produtores: BTreeMap<String, Produtor>,
    #[serde(default)]
    pub topico_padrao: Option<String>,
    /// Topicos + assinantes (secao `topicos`): o hub reconcilia isso no boot.
    /// Vazio = modo antigo, sem provisionamento.
    #[serde(default)]
    pub topicos: BTreeMap<String, TopicoConfig>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Produtor {
    /// JSON Pointer no corpo que decide a rota (ex.: `/eventType`).
    pub seletor: String,
    /// valor do seletor -> lista de topicos.
    #[serde(default)]
    pub rotas: BTreeMap<String, Vec<String>>,
    /// nome do campo de saida -> JSON Pointer no corpo de entrada.
    #[serde(default)]
    pub campos: BTreeMap<String, String>,
}

/// Um topico da secao `topicos`: o que o hub cria no boot.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct TopicoConfig {
    #[serde(default)]
    pub descricao: Option<String>,
    #[serde(default)]
    pub assinantes: Vec<AssinanteConfig>,
}

/// Um assinante declarado no arquivo. Os campos opcionais caem no MESMO default do
/// `NovoAssinanteRequest` (ver `db::assinantes::criar_assinante`), senao o reconcile
/// acusaria divergencia falsa em todo boot.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AssinanteConfig {
    pub nome: String,
    #[serde(default = "tipo_padrao")]
    pub tipo: String,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub comando: Option<String>,
    #[serde(default)]
    pub segredo: Option<String>,
    #[serde(default)]
    pub max_tentativas: Option<i64>,
    #[serde(default)]
    pub backoff_ms: Option<i64>,
    #[serde(default)]
    pub timeout_ms: Option<i64>,
}

fn tipo_padrao() -> String {
    String::from("webhook")
}

#[derive(Debug, PartialEq, Eq)]
pub enum ErroRotas {
    SemProdutores,
    ProdutorDesconhecido(String),
    ProdutorAmbiguo,
    SemTopicoPadrao,
}

/// Resultado da resolucao: os topicos, a origem e o payload ja mapeado.
#[derive(Debug, PartialEq)]
pub struct Resolucao {
    pub fonte: String,
    pub topicos: Vec<String>,
    pub payload: Value,
}

impl ConfigRotas {
    pub fn carregar(caminho: &Path) -> Result<Self> {
        let bruto = std::fs::read_to_string(caminho)
            .with_context(|| format!("lendo tabela de rotas em {}", caminho.display()))?;
        let config: ConfigRotas = serde_json::from_str(&bruto)
            .with_context(|| format!("interpretando tabela de rotas em {}", caminho.display()))?;
        Ok(config)
    }

    pub fn resolver(&self, origem: Option<&str>, corpo: &Value) -> Result<Resolucao, ErroRotas> {
        let (fonte, produtor) = self.escolher_produtor(origem)?;

        let chave = corpo
            .pointer(&produtor.seletor)
            .and_then(chave_do_seletor);

        let topicos = match chave.as_deref().and_then(|k| produtor.rotas.get(k)) {
            Some(lista) if !lista.is_empty() => lista.clone(),
            _ => {
                let padrao = self
                    .topico_padrao
                    .as_deref()
                    .map(str::trim)
                    .unwrap_or_default();
                if padrao.is_empty() {
                    return Err(ErroRotas::SemTopicoPadrao);
                }
                vec![padrao.to_string()]
            }
        };

        let mut payload = Map::new();
        payload.insert("fonte".to_string(), json!(fonte));
        for (campo, ponteiro) in &produtor.campos {
            let valor = corpo
                .pointer(ponteiro)
                .cloned()
                .unwrap_or_else(|| Value::String(String::new()));
            payload.insert(campo.clone(), valor);
        }
        payload.insert("bruto".to_string(), corpo.clone());

        Ok(Resolucao {
            fonte,
            topicos,
            payload: Value::Object(payload),
        })
    }

    /// Recusa a subida quando o arquivo cita topico que nao existe na secao `topicos`.
    ///
    /// O produtor e fire-and-forget: publicar em topico inexistente devolve 404 e o evento
    /// se perde. Melhor nao subir do que subir cego (foi assim que o evento `Rename` se
    /// perdia antes de o topico `arquivo.renomeado` existir).
    pub fn validar(&self) -> Result<(), String> {
        if self.topicos.is_empty() {
            return Ok(());
        }
        let mut faltando: BTreeSet<&str> = BTreeSet::new();
        for produtor in self.produtores.values() {
            for topicos in produtor.rotas.values() {
                for topico in topicos {
                    if !self.topicos.contains_key(topico) {
                        faltando.insert(topico);
                    }
                }
            }
        }
        if let Some(padrao) = self
            .topico_padrao
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if !self.topicos.contains_key(padrao) {
                faltando.insert(padrao);
            }
        }
        if faltando.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "topicos citados nas rotas mas ausentes da secao `topicos`: {}",
                faltando.into_iter().collect::<Vec<_>>().join(", ")
            ))
        }
    }

    fn escolher_produtor(&self, origem: Option<&str>) -> Result<(String, &Produtor), ErroRotas> {
        if let Some(origem) = origem.map(str::trim).filter(|s| !s.is_empty()) {
            let produtor = self
                .produtores
                .get(origem)
                .ok_or_else(|| ErroRotas::ProdutorDesconhecido(origem.to_string()))?;
            return Ok((origem.to_string(), produtor));
        }

        match self.produtores.len() {
            0 => Err(ErroRotas::SemProdutores),
            1 => {
                let (nome, produtor) = self.produtores.iter().next().expect("um produtor");
                Ok((nome.clone(), produtor))
            }
            _ => Err(ErroRotas::ProdutorAmbiguo),
        }
    }
}

/// Converte o valor apontado pelo seletor numa chave de rota.
fn chave_do_seletor(valor: &Value) -> Option<String> {
    match valor {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Null => None,
        outro => serde_json::to_string(outro).ok(),
    }
}

#[cfg(test)]
mod testes {
    use super::*;

    const EXEMPLO: &str = r#"{
      "produtores": {
        "sonarr": {
          "seletor": "/eventType",
          "rotas": {
            "Download":          ["midia.importada"],
            "Grab":              ["episodio.prioridade"],
            "SeriesAdd":         ["midia.adicionada"],
            "SeriesDelete":      ["serie.removida", "limpeza"],
            "EpisodeFileDelete": ["arquivo.removido"],
            "Rename":            ["arquivo.renomeado"]
          },
          "campos": {
            "evento":      "/eventType",
            "titulo":      "/series/title",
            "series_id":   "/series/id",
            "caminho":     "/episodeFile/path",
            "temporada":   "/episodes/0/seasonNumber",
            "episodios":   "/episodes/0/episodeNumber",
            "download_id": "/downloadId"
          }
        }
      },
      "topico_padrao": "nao.classificado"
    }"#;

    fn config() -> ConfigRotas {
        serde_json::from_str(EXEMPLO).expect("config de exemplo")
    }

    fn payload_download() -> Value {
        json!({
            "eventType": "Download",
            "series": {"id": 42, "title": "Teste Hub", "tvdbId": 12345},
            "episodes": [{"seasonNumber": 1, "episodeNumber": 3}],
            "episodeFile": {"path": "/animes/Teste Hub/S01E03.mkv"},
            "downloadId": "ABC123"
        })
    }

    const EXEMPLO_TOPICOS: &str = r#"{
      "topicos": {
        "midia.importada": {"descricao": "Importada", "assinantes": [
          {"nome": "ptbr-subs", "tipo": "webhook", "url": "http://ptbr-subs:8080/eventos"}]},
        "episodio.prioridade": {"assinantes": []},
        "midia.adicionada": {"assinantes": []},
        "serie.removida": {"assinantes": []},
        "arquivo.removido": {"assinantes": []},
        "arquivo.renomeado": {"assinantes": []},
        "nao.classificado": {"assinantes": []}
      },
      "produtores": {
        "sonarr": {
          "seletor": "/eventType",
          "rotas": {
            "Download": ["midia.importada"],
            "Grab": ["episodio.prioridade"],
            "SeriesAdd": ["midia.adicionada"],
            "SeriesDelete": ["serie.removida"],
            "EpisodeFileDelete": ["arquivo.removido"],
            "Rename": ["arquivo.renomeado"]
          },
          "campos": {}
        }
      },
      "topico_padrao": "nao.classificado"
    }"#;

    #[test]
    fn validar_aprova_quando_todo_topico_citado_existe() {
        let c: ConfigRotas = serde_json::from_str(EXEMPLO_TOPICOS).expect("config");
        assert!(c.validar().is_ok());
    }

    #[test]
    fn validar_recusa_topico_citado_nas_rotas_e_ausente() {
        let mut c: ConfigRotas = serde_json::from_str(EXEMPLO_TOPICOS).expect("config");
        c.topicos.remove("arquivo.renomeado");
        let erro = c.validar().expect_err("deveria recusar");
        assert!(erro.contains("arquivo.renomeado"), "mensagem: {erro}");
    }

    #[test]
    fn validar_recusa_topico_padrao_ausente() {
        let mut c: ConfigRotas = serde_json::from_str(EXEMPLO_TOPICOS).expect("config");
        c.topicos.remove("nao.classificado");
        assert!(c.validar().is_err());
    }

    #[test]
    fn validar_ignora_arquivo_sem_secao_topicos() {
        let c: ConfigRotas = serde_json::from_str(EXEMPLO).expect("config");
        assert!(c.validar().is_ok());
    }

    #[test]
    fn seletor_por_json_pointer_decide_a_rota() {
        let r = config().resolver(None, &payload_download()).expect("resolve");
        assert_eq!(r.fonte, "sonarr");
        assert_eq!(r.topicos, vec!["midia.importada"]);
    }

    #[test]
    fn campos_usam_json_pointer_e_ausente_vira_string_vazia() {
        let r = config().resolver(None, &payload_download()).expect("resolve");
        assert_eq!(r.payload["evento"], json!("Download"));
        assert_eq!(r.payload["titulo"], json!("Teste Hub"));
        assert_eq!(r.payload["series_id"], json!(42));
        assert_eq!(r.payload["temporada"], json!(1));
        assert_eq!(r.payload["episodios"], json!(3));
        assert_eq!(r.payload["caminho"], json!("/animes/Teste Hub/S01E03.mkv"));
        assert_eq!(r.payload["download_id"], json!("ABC123"));
        assert_eq!(r.payload["fonte"], json!("sonarr"));
        assert_eq!(r.payload["bruto"], payload_download());

        // SeriesAdd nao tem episodeFile/episodes/downloadId: tudo vira "".
        let add = json!({
            "eventType": "SeriesAdd",
            "series": {"id": 42, "title": "Teste Hub", "tvdbId": 12345}
        });
        let r = config().resolver(None, &add).expect("resolve");
        assert_eq!(r.topicos, vec!["midia.adicionada"]);
        assert_eq!(r.payload["caminho"], json!(""));
        assert_eq!(r.payload["temporada"], json!(""));
        assert_eq!(r.payload["download_id"], json!(""));
    }

    #[test]
    fn uma_rota_vira_n_topicos() {
        let r = config().resolver(None, &json!({"eventType": "SeriesDelete"})).expect("resolve");
        assert_eq!(r.topicos, vec!["serie.removida", "limpeza"]);
    }

    #[test]
    fn nada_casou_cai_no_topico_padrao() {
        let r = config().resolver(None, &json!({"eventType": "Test"})).expect("resolve");
        assert_eq!(r.topicos, vec!["nao.classificado"]);
    }

    #[test]
    fn topico_padrao_vazio_e_erro() {
        let mut c = config();
        c.topico_padrao = None;
        assert_eq!(
            c.resolver(None, &json!({"eventType": "Test"})),
            Err(ErroRotas::SemTopicoPadrao)
        );
    }

    #[test]
    fn origem_escolhe_o_produtor() {
        let c = config();
        assert_eq!(
            c.resolver(Some("nope"), &json!({})),
            Err(ErroRotas::ProdutorDesconhecido("nope".to_string()))
        );
        let r = c.resolver(Some("sonarr"), &json!({"eventType": "Grab"})).expect("resolve");
        assert_eq!(r.fonte, "sonarr");
        assert_eq!(r.topicos, vec!["episodio.prioridade"]);
    }

    #[test]
    fn sem_produtores_e_ambiguo() {
        let vazio: ConfigRotas = serde_json::from_str(r#"{"produtores":{},"topico_padrao":"x"}"#).unwrap();
        assert_eq!(vazio.resolver(None, &json!({})), Err(ErroRotas::SemProdutores));

        let dois: ConfigRotas = serde_json::from_str(
            r#"{"produtores":{"a":{"seletor":"/e"},"b":{"seletor":"/e"}},"topico_padrao":"x"}"#,
        )
        .unwrap();
        assert_eq!(dois.resolver(None, &json!({})), Err(ErroRotas::ProdutorAmbiguo));
    }
}
