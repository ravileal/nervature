pub mod comando;
pub mod webhook;

use crate::cache::AssinanteCache;
use crate::modelos::Evento;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TipoDestino {
    Webhook,
    Comando,
}

impl TipoDestino {
    pub fn da_str(valor: &str) -> Self {
        match valor {
            "comando" => TipoDestino::Comando,
            _ => TipoDestino::Webhook,
        }
    }

    pub fn como_str(self) -> &'static str {
        match self {
            TipoDestino::Webhook => "webhook",
            TipoDestino::Comando => "comando",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Resultado {
    pub ok: bool,
    pub codigo: Option<i32>,
    pub detalhe: String,
    pub ms: u64,
}

#[derive(Debug, Clone)]
pub struct ConfigExecutor {
    pub socket: String,
    pub imagem: String,
    pub rede: String,
    pub timeout_ms: u64,
    /// Nomes de variaveis de ambiente do hub repassadas ao container do executor.
    pub env: Vec<String>,
}

#[derive(Clone)]
pub enum Executor {
    Docker(bollard::Docker),
    /// Executa o comando direto no host, sem container. Existe apenas para
    /// testes; o binario nunca liga este modo.
    Local,
    Indisponivel(String),
}

pub struct Contexto {
    pub http: reqwest::Client,
    pub executor: Executor,
    pub config: ConfigExecutor,
}

pub async fn despachar(
    ctx: &Contexto,
    evento: &Evento,
    assinante: &AssinanteCache,
    numero: i64,
) -> Resultado {
    match assinante.tipo {
        TipoDestino::Webhook => webhook::entregar(&ctx.http, evento, assinante, numero).await,
        TipoDestino::Comando => comando::entregar(ctx, evento, assinante, numero).await,
    }
}
