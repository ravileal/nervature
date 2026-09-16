use serde::{Deserialize, Serialize};
use sqlx::FromRow;

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Topico {
    pub id: i64,
    pub nome: String,
    pub descricao: Option<String>,
    pub criado_em: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Assinante {
    pub id: i64,
    pub topico_id: i64,
    pub nome: String,
    pub url: Option<String>,
    pub ativo: i64,
    pub segredo: Option<String>,
    pub max_tentativas: i64,
    pub backoff_ms: i64,
    pub criado_em: String,
    pub tipo: String,
    pub comando: Option<String>,
    pub timeout_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Evento {
    pub id: i64,
    pub topico_id: i64,
    pub payload: String,
    pub cabecalhos: Option<String>,
    pub chave_idempotencia: Option<String>,
    pub recebido_em: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Entrega {
    pub id: i64,
    pub evento_id: i64,
    pub assinante_id: i64,
    pub status: String,
    pub tentativas: i64,
    pub proxima_tentativa_em: Option<String>,
    pub ultimo_erro: Option<String>,
    pub criado_em: String,
    pub atualizado_em: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct Tentativa {
    pub id: i64,
    pub entrega_id: i64,
    pub numero: i64,
    pub status_http: Option<i64>,
    pub codigo_saida: Option<i64>,
    pub saida: Option<String>,
    pub erro: Option<String>,
    pub ms: Option<i64>,
    pub criado_em: String,
}

#[derive(Debug, Deserialize)]
pub struct NovoTipoRequest {
    pub nome: String,
    pub descricao: Option<String>,
}

fn tipo_padrao() -> String {
    String::from("webhook")
}

#[derive(Debug, Deserialize)]
pub struct NovoAssinanteRequest {
    pub nome: String,
    pub url: Option<String>,
    pub segredo: Option<String>,
    pub max_tentativas: Option<i64>,
    pub backoff_ms: Option<i64>,
    #[serde(default = "tipo_padrao")]
    pub tipo: String,
    pub comando: Option<String>,
    pub timeout_ms: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct AssinanteResumo {
    pub id: i64,
    pub nome: String,
    pub url: Option<String>,
    pub ativo: i64,
    pub max_tentativas: i64,
    pub backoff_ms: i64,
    pub tipo: String,
    pub comando: Option<String>,
    pub timeout_ms: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct TopicoComAssinantes {
    pub id: i64,
    pub nome: String,
    pub descricao: Option<String>,
    pub criado_em: String,
    pub assinantes: Vec<AssinanteResumo>,
}

#[derive(Debug, Serialize, FromRow)]
pub struct EntregaResumo {
    pub id: i64,
    pub status: String,
    pub tentativas: i64,
    pub proxima_tentativa_em: Option<String>,
    pub ultimo_erro: Option<String>,
    pub evento_id: i64,
    pub topico: String,
    pub assinante: String,
    pub url: Option<String>,
    pub tipo: String,
    pub codigo_saida: Option<i64>,
    pub saida: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct EventoAceito {
    pub id: i64,
    pub entregas_criadas: u64,
    pub duplicado: bool,
}
