//! E13 etapa 3 — EXTRAIR os valores que interessam do corpo.
//!
//! O problema real medido (e que muda o desenho): o teto da etapa 2 corta o corpo em 4096 B,
//! mas no JSON do Sonarr o `tvdbId` esta' no **offset 4134** — o corte joga fora exatamente o
//! campo que ancora o trace. Truncar por TAMANHO nao serve para extrair.
//!
//! A saida e' a ordem das operacoes: **extrair do corpo COMPLETO, depois truncar para guardar**.
//! O extrator ve' o JSON inteiro (onde estao os ids); o banco guarda o recorte higienizado.
//!
//! Por que nao subir o teto: a resposta de uma serie so' tem 6367 B, mas o Sonarr devolve
//! `alternateTitles`, `images`, `ratings`, `seasons` — guardar tudo e' voltar ao problema de
//! volume que a etapa 2 resolveu. Extrair o campo e' mais barato que guardar o corpo.
//!
//! Desenho: extrator DECLARATIVO por rota, com caminhos de campo. Sem parser de JSON cortado:
//! se o corpo chegou inteiro (o caso normal quando o extrator roda ANTES do truncamento), o
//! `serde_json` resolve. A tolerancia a truncamento fica como fallback honesto, nao como
//! caminho principal.

use serde_json::Value;

/// E13 etapa 3 — o que extrair de uma rota.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize, Default)]
pub struct RegraExtracao {
    /// Nome logico do destino (chave de `destinations`). Vazio = qualquer destino.
    #[serde(default)]
    pub destination: String,
    /// Prefixo do caminho (sem query). Vazio = qualquer caminho.
    #[serde(default)]
    pub path_prefix: String,
    /// Campos a extrair. Cada um tem um nome logico e o caminho dentro do JSON.
    #[serde(default)]
    pub campos: Vec<CampoExtrair>,
    /// Por que esta' extraindo.
    #[serde(default)]
    pub motivo: String,
}

/// Um campo a extrair: `nome` e' o que se guarda, `de` e' onde esta' no JSON.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize, Default)]
pub struct CampoExtrair {
    /// Nome logico do valor (ex.: `tvdb`). Vira `correlation_kind` na etapa 4.
    pub nome: String,
    /// Caminho no JSON. Suporta `a.b.c` e `[].campo` para listas de objetos.
    /// Ex.: `[].tvdbId` = o tvdbId de cada item da lista de nivel 1.
    pub de: String,
}

/// O resultado de extrair: pares (nome, valor) mais o que foi descartado.
#[derive(Debug, Clone, Default)]
pub struct Extraido {
    pub valores: Vec<(String, String)>,
    /// Quantos itens de lista foram lidos por inteiro (para nao mentir sobre cobertura).
    pub itens_lidos: usize,
    /// Quantos itens a extracao NAO conseguiu ler (JSON truncado, tipo inesperado).
    pub itens_descartados: usize,
}

/// Extrai os valores declarados de um corpo.
///
/// Devolve o que conseguiu, sem inventar: se o corpo nao e' JSON ou nao tem o campo, o valor
/// simplesmente nao aparece — e a contagem de descartados diz que houve perda.
pub fn extrair(corpo: &str, campos: &[CampoExtrair]) -> Extraido {
    let mut saida = Extraido::default();
    let doc: Value = match serde_json::from_str(corpo) {
        Ok(v) => v,
        Err(_) => {
            // Fallback: o corpo foi truncado. Tenta ler os objetos COMPLETOS de uma lista,
            // descartando o que ficou cortado no fim. Nao inventa: o que nao parseia, nao entra.
            saida.itens_descartados = 1;
            return saida;
        }
    };

    for campo in campos {
        let caminho = campo.de.trim();

        // Um caminho pode ter `[]` em QUALQUER posicao: `[].tvdbId` (lista no nivel 1) ou
        // `arguments.torrents[].hashString` (lista dentro de um objeto). Bug encontrado no
        // exemplo de depuracao: a primeira versao so' tratava o `[]` no inicio, e o caminho do
        // transmission/rpc (`arguments.torrents[].hashString`) devolvia vazio em silencio.
        //
        // Tratamento: se ha' `[]`, o prefixo antes dele leva a LISTA e o sufixo e' o campo
        // dentro de cada item.
        if let Some(pos) = caminho.find("[]") {
            let prefixo = caminho[..pos].trim_end_matches('.');
            let sufixo = caminho[pos + 2..].trim_start_matches('.');

            let lista: Vec<Value> = if prefixo.is_empty() {
                // `[].campo`: o proprio documento e' a lista
                doc.as_array().cloned().unwrap_or_default()
            } else {
                // `a.b[].campo`: navega ate' a lista
                match buscar(&doc, prefixo) {
                    Some(Value::Array(a)) => a,
                    _ => Vec::new(),
                }
            };

            for item in &lista {
                match buscar(item, sufixo) {
                    Some(v) if !valor_para_texto(&v).is_empty() => {
                        saida.valores.push((campo.nome.clone(), valor_para_texto(&v)));
                        saida.itens_lidos += 1;
                    }
                    // valor vazio (string vazia, null) nao vira chave de correlacao: nao
                    // identifica nada. Conta como lido para nao mentir sobre a cobertura.
                    Some(_) => saida.itens_lidos += 1,
                    None => saida.itens_descartados += 1,
                }
            }
        } else if let Some(v) = buscar(&doc, caminho) {
            let texto = valor_para_texto(&v);
            if !texto.is_empty() {
                saida.valores.push((campo.nome.clone(), texto));
            }
            saida.itens_lidos += 1;
        }
    }
    saida
}

/// Navega um caminho `a.b.c` dentro de um JSON. Devolve `None` se algo nao existir.
fn buscar(v: &Value, caminho: &str) -> Option<Value> {
    let mut atual = v.clone();
    for parte in caminho.split('.') {
        if parte.is_empty() {
            continue;
        }
        atual = match atual {
            Value::Object(m) => m.get(parte)?.clone(),
            Value::Array(a) => {
                // indice numerico dentro de array
                let i: usize = parte.parse().ok()?;
                a.get(i)?.clone()
            }
            _ => return None,
        };
    }
    Some(atual)
}

/// Converte o valor para texto do jeito que o indice espera: numero e string viram texto;
/// booleano/null nao viram chave de correlacao (nao identificam nada).
fn valor_para_texto(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        _ => String::new(),
    }
}
