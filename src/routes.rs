use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

/// Table declarativa of routes of_the `POST /ingest`, lida the vez in_the boot.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ConfigRotas {
    #[serde(default)]
    pub produtores: BTreeMap<String, Produtor>,
    #[serde(default)]
    pub default_topic: Option<String>,
    /// Topics + subscribers (secao `topics`): the hub reconcilia isso in_the boot.
    /// Empty = modo antigo, without provisioning.
    #[serde(default)]
    pub topics: BTreeMap<String, TopicConfig>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Produtor {
    /// JSON Pointer in_the body that decide the route (ex.: `/eventType`).
    pub seletor: String,
    /// valor of_the seletor -> lista of topics.
    #[serde(default)]
    pub routes: BTreeMap<String, Vec<String>>,
    /// name of_the campo of output -> JSON Pointer in_the body of input.
    #[serde(default)]
    pub campos: BTreeMap<String, String>,
}

/// Um topic of_the secao `topics`: the that the hub creates in_the boot.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct TopicConfig {
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub subscribers: Vec<SubscriberConfig>,
}

/// Um subscriber declarado in_the file. Os campos opcionais caem in_the MESMO default of_the
/// `NewSubscriberRequest` (ver `db::subscribers::create_subscriber`), senao the reconcile
/// acusaria divergencia falsa in every boot.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SubscriberConfig {
    pub name: String,
    #[serde(default = "kind_padrao")]
    pub kind: String,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub secret: Option<String>,
    #[serde(default)]
    pub max_attempts: Option<i64>,
    #[serde(default)]
    pub backoff_ms: Option<i64>,
    #[serde(default)]
    pub timeout_ms: Option<i64>,
}

fn kind_padrao() -> String {
    String::from("webhook")
}

#[derive(Debug, PartialEq, Eq)]
pub enum ErrorRotas {
    SemProdutores,
    ProdutorDesconhecido(String),
    ProdutorAmbiguo,
    SemTopicoPadrao,
}

/// Outcome of_the resolucao: the topics, the origem and the payload already mapeado.
#[derive(Debug, PartialEq)]
pub struct Resolucao {
    pub source: String,
    pub topics: Vec<String>,
    pub payload: Value,
}

impl ConfigRotas {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("lendo table of routes in {}", path.display()))?;
        let config: ConfigRotas = serde_json::from_str(&raw)
            .with_context(|| format!("interpretando table of routes in {}", path.display()))?;
        Ok(config)
    }

    pub fn resolver(&self, origem: Option<&str>, body: &Value) -> Result<Resolucao, ErrorRotas> {
        let (source, produtor) = self.escolher_produtor(origem)?;

        let key = body
            .pointer(&produtor.seletor)
            .and_then(key_do_seletor);

        let topics = match key.as_deref().and_then(|k| produtor.routes.get(k)) {
            Some(lista) if !lista.is_empty() => lista.clone(),
            _ => {
                let padrao = self
                    .default_topic
                    .as_deref()
                    .map(str::trim)
                    .unwrap_or_default();
                if padrao.is_empty() {
                    return Err(ErrorRotas::SemTopicoPadrao);
                }
                vec![padrao.to_string()]
            }
        };

        let mut payload = Map::new();
        payload.insert("source".to_string(), json!(source));
        for (campo, ponteiro) in &produtor.campos {
            let valor = body
                .pointer(ponteiro)
                .cloned()
                .unwrap_or_else(|| Value::String(String::new()));
            payload.insert(campo.clone(), valor);
        }
        payload.insert("raw".to_string(), body.clone());

        Ok(Resolucao {
            source,
            topics,
            payload: Value::Object(payload),
        })
    }

    /// Recusa the subida when the file cita topic that not exists in_the secao `topics`.
    ///
    /// O produtor and fire-and-forget: publicar in topic not_found returns 404 and the event
    /// if perde. Melhor not subir of_the that subir cego (foi like_this that the event `Rename` if
    /// perdia before of the topic `file.renamed` existir).
    pub fn validar(&self) -> Result<(), String> {
        if self.topics.is_empty() {
            return Ok(());
        }
        let mut faltando: BTreeSet<&str> = BTreeSet::new();
        for produtor in self.produtores.values() {
            for topics in produtor.routes.values() {
                for topic in topics {
                    if !self.topics.contains_key(topic) {
                        faltando.insert(topic);
                    }
                }
            }
        }
        if let Some(padrao) = self
            .default_topic
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if !self.topics.contains_key(padrao) {
                faltando.insert(padrao);
            }
        }
        if faltando.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "topics citados in_the routes but ausentes of secao `topics`: {}",
                faltando.into_iter().collect::<Vec<_>>().join(", ")
            ))
        }
    }

    fn escolher_produtor(&self, origem: Option<&str>) -> Result<(String, &Produtor), ErrorRotas> {
        if let Some(origem) = origem.map(str::trim).filter(|s| !s.is_empty()) {
            let produtor = self
                .produtores
                .get(origem)
                .ok_or_else(|| ErrorRotas::ProdutorDesconhecido(origem.to_string()))?;
            return Ok((origem.to_string(), produtor));
        }

        match self.produtores.len() {
            0 => Err(ErrorRotas::SemProdutores),
            1 => {
                let (name, produtor) = self.produtores.iter().next().expect("a produtor");
                Ok((name.clone(), produtor))
            }
            _ => Err(ErrorRotas::ProdutorAmbiguo),
        }
    }
}

/// Converte the valor apontado by_the seletor numa key of route.
fn key_do_seletor(valor: &Value) -> Option<String> {
    match valor {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Null => None,
        outro => serde_json::to_string(outro).ok(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXEMPLO: &str = r#"{
      "produtores": {
        "sonarr": {
          "seletor": "/eventType",
          "routes": {
            "Download":          ["media.imported"],
            "Grab":              ["episode.priority"],
            "SeriesAdd":         ["media.added"],
            "SeriesDelete":      ["series.removed", "cleanup"],
            "EpisodeFileDelete": ["file.removed"],
            "Rename":            ["file.renamed"]
          },
          "campos": {
            "event":      "/eventType",
            "title":      "/series/title",
            "series_id":   "/series/id",
            "path":     "/episodeFile/path",
            "season":   "/episodes/0/seasonNumber",
            "episodes":   "/episodes/0/episodeNumber",
            "download_id": "/downloadId"
          }
        }
      },
      "default_topic": "not.classified"
    }"#;

    fn config() -> ConfigRotas {
        serde_json::from_str(EXEMPLO).expect("config of exemplo")
    }

    fn payload_download() -> Value {
        json!({
            "eventType": "Download",
            "series": {"id": 42, "title": "Test Hub", "tvdbId": 12345},
            "episodes": [{"seasonNumber": 1, "episodeNumber": 3}],
            "episodeFile": {"path": "/animes/Test Hub/S01And03.mkv"},
            "downloadId": "ABC123"
        })
    }

    const EXEMPLO_TOPICOS: &str = r#"{
      "topics": {
        "media.imported": {"description": "Imported", "subscribers": [
          {"name": "ptbr-subs", "kind": "webhook", "url": "http://ptbr-subs:8080/events"}]},
        "episode.priority": {"subscribers": []},
        "media.added": {"subscribers": []},
        "series.removed": {"subscribers": []},
        "file.removed": {"subscribers": []},
        "file.renamed": {"subscribers": []},
        "not.classified": {"subscribers": []}
      },
      "produtores": {
        "sonarr": {
          "seletor": "/eventType",
          "routes": {
            "Download": ["media.imported"],
            "Grab": ["episode.priority"],
            "SeriesAdd": ["media.added"],
            "SeriesDelete": ["series.removed"],
            "EpisodeFileDelete": ["file.removed"],
            "Rename": ["file.renamed"]
          },
          "campos": {}
        }
      },
      "default_topic": "not.classified"
    }"#;

    #[test]
    fn validar_aprova_when_todo_topic_citado_exists() {
        let c: ConfigRotas = serde_json::from_str(EXEMPLO_TOPICOS).expect("config");
        assert!(c.validar().is_ok());
    }

    #[test]
    fn validar_recusa_topic_citado_in_the_routes_e_missing() {
        let mut c: ConfigRotas = serde_json::from_str(EXEMPLO_TOPICOS).expect("config");
        c.topics.remove("file.renamed");
        let error = c.validar().expect_err("deveria recusar");
        assert!(error.contains("file.renamed"), "mensagem: {error}");
    }

    #[test]
    fn validar_recusa_default_topic_missing() {
        let mut c: ConfigRotas = serde_json::from_str(EXEMPLO_TOPICOS).expect("config");
        c.topics.remove("not.classified");
        assert!(c.validar().is_err());
    }

    #[test]
    fn validar_ignora_file_sem_secao_topics() {
        let c: ConfigRotas = serde_json::from_str(EXEMPLO).expect("config");
        assert!(c.validar().is_ok());
    }

    #[test]
    fn seletor_por_json_pointer_decide_a_route() {
        let r = config().resolver(None, &payload_download()).expect("resolve");
        assert_eq!(r.source, "sonarr");
        assert_eq!(r.topics, vec!["media.imported"]);
    }

    #[test]
    fn campos_usam_json_pointer_e_missing_vira_string_vazia() {
        let r = config().resolver(None, &payload_download()).expect("resolve");
        assert_eq!(r.payload["event"], json!("Download"));
        assert_eq!(r.payload["title"], json!("Test Hub"));
        assert_eq!(r.payload["series_id"], json!(42));
        assert_eq!(r.payload["season"], json!(1));
        assert_eq!(r.payload["episodes"], json!(3));
        assert_eq!(r.payload["path"], json!("/animes/Test Hub/S01And03.mkv"));
        assert_eq!(r.payload["download_id"], json!("ABC123"));
        assert_eq!(r.payload["source"], json!("sonarr"));
        assert_eq!(r.payload["raw"], payload_download());

        // SeriesAdd not tem episodeFile/episodes/downloadId: tudo vira "".
        let add = json!({
            "eventType": "SeriesAdd",
            "series": {"id": 42, "title": "Test Hub", "tvdbId": 12345}
        });
        let r = config().resolver(None, &add).expect("resolve");
        assert_eq!(r.topics, vec!["media.added"]);
        assert_eq!(r.payload["path"], json!(""));
        assert_eq!(r.payload["season"], json!(""));
        assert_eq!(r.payload["download_id"], json!(""));
    }

    #[test]
    fn uma_route_vira_n_topics() {
        let r = config().resolver(None, &json!({"eventType": "SeriesDelete"})).expect("resolve");
        assert_eq!(r.topics, vec!["series.removed", "cleanup"]);
    }

    #[test]
    fn nada_casou_cai_no_default_topic() {
        let r = config().resolver(None, &json!({"eventType": "Test"})).expect("resolve");
        assert_eq!(r.topics, vec!["not.classified"]);
    }

    #[test]
    fn default_topic_empty_e_error() {
        let mut c = config();
        c.default_topic = None;
        assert_eq!(
            c.resolver(None, &json!({"eventType": "Test"})),
            Err(ErrorRotas::SemTopicoPadrao)
        );
    }

    #[test]
    fn origem_escolhe_o_produtor() {
        let c = config();
        assert_eq!(
            c.resolver(Some("nope"), &json!({})),
            Err(ErrorRotas::ProdutorDesconhecido("nope".to_string()))
        );
        let r = c.resolver(Some("sonarr"), &json!({"eventType": "Grab"})).expect("resolve");
        assert_eq!(r.source, "sonarr");
        assert_eq!(r.topics, vec!["episode.priority"]);
    }

    #[test]
    fn sem_produtores_e_ambiguo() {
        let empty: ConfigRotas = serde_json::from_str(r#"{"produtores":{},"topico_padrao":"x"}"#).unwrap();
        assert_eq!(empty.resolver(None, &json!({})), Err(ErrorRotas::SemProdutores));

        let two: ConfigRotas = serde_json::from_str(
            r#"{"produtores":{"a":{"seletor":"/e"},"b":{"seletor":"/e"}},"topico_padrao":"x"}"#,
        )
        .unwrap();
        assert_eq!(two.resolver(None, &json!({})), Err(ErrorRotas::ProdutorAmbiguo));
    }
}
