use anyhow::Result;
use sqlx::SqlitePool;
use std::collections::HashMap;
use std::sync::RwLock;

use crate::destinos::TipoDestino;
use crate::modelos::Assinante;

#[derive(Debug, Clone)]
pub struct AssinanteCache {
    pub id: i64,
    pub topico_id: i64,
    pub topico_nome: String,
    pub nome: String,
    pub url: Option<String>,
    pub segredo: Option<String>,
    pub max_tentativas: i64,
    pub backoff_ms: i64,
    pub tipo: TipoDestino,
    pub comando: Option<String>,
    pub timeout_ms: Option<i64>,
}

pub struct CacheAssinantes {
    por_topico: RwLock<HashMap<String, Vec<AssinanteCache>>>,
    por_id: RwLock<HashMap<i64, AssinanteCache>>,
}

impl CacheAssinantes {
    pub fn novo() -> Self {
        Self {
            por_topico: RwLock::new(HashMap::new()),
            por_id: RwLock::new(HashMap::new()),
        }
    }

    pub async fn carregar(&self, pool: &SqlitePool) -> Result<usize> {
        let linhas = sqlx::query_as::<_, Assinante>(
            "SELECT * FROM assinantes WHERE ativo = 1 ORDER BY id",
        )
        .fetch_all(pool)
        .await?;

        let topicos = sqlx::query_as::<_, (i64, String)>("SELECT id, nome FROM topicos")
            .fetch_all(pool)
            .await?;
        let nomes: HashMap<i64, String> = topicos.into_iter().collect();

        let mut por_topico: HashMap<String, Vec<AssinanteCache>> = HashMap::new();
        let mut por_id: HashMap<i64, AssinanteCache> = HashMap::new();

        for assinante in linhas {
            let topico_nome = nomes
                .get(&assinante.topico_id)
                .cloned()
                .unwrap_or_else(|| String::from("desconhecido"));

            let item = AssinanteCache {
                id: assinante.id,
                topico_id: assinante.topico_id,
                topico_nome: topico_nome.clone(),
                nome: assinante.nome,
                url: assinante.url,
                segredo: assinante.segredo,
                max_tentativas: assinante.max_tentativas,
                backoff_ms: assinante.backoff_ms,
                tipo: TipoDestino::da_str(&assinante.tipo),
                comando: assinante.comando,
                timeout_ms: assinante.timeout_ms,
            };

            por_topico
                .entry(topico_nome)
                .or_default()
                .push(item.clone());
            por_id.insert(item.id, item);
        }

        let total = por_id.len();
        *self.por_topico.write().unwrap() = por_topico;
        *self.por_id.write().unwrap() = por_id;
        Ok(total)
    }

    pub fn buscar_por_id(&self, id: i64) -> Option<AssinanteCache> {
        self.por_id.read().unwrap().get(&id).cloned()
    }

    pub fn por_topico(&self, topico: &str) -> Vec<AssinanteCache> {
        self.por_topico
            .read()
            .unwrap()
            .get(topico)
            .cloned()
            .unwrap_or_default()
    }
}
