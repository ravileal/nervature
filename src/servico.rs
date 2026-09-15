use sqlx::SqlitePool;

use crate::assinatura::verificar_assinatura;
use crate::cache::CacheAssinantes;
use crate::db;
use crate::modelos::EventoAceito;

#[derive(Debug)]
pub enum ErroIngestao {
    AssinaturaInvalida,
    TopicoInexistente,
    Interno(anyhow::Error),
}

impl From<anyhow::Error> for ErroIngestao {
    fn from(erro: anyhow::Error) -> Self {
        ErroIngestao::Interno(erro)
    }
}

/// Valida a assinatura (quando ha segredo configurado), faz dedupe por chave de
/// idempotencia, insere o evento e cria as entregas (fan-out para os assinantes ativos).
pub async fn ingerir_evento(
    pool: &SqlitePool,
    _cache: &CacheAssinantes,
    hmac_segredo: Option<&str>,
    topico: &str,
    corpo: &[u8],
    cabecalhos: Option<&str>,
    chave_idempotencia: Option<&str>,
    assinatura: &str,
) -> Result<EventoAceito, ErroIngestao> {
    if let Some(segredo) = hmac_segredo {
        if !verificar_assinatura(segredo.as_bytes(), corpo, assinatura) {
            return Err(ErroIngestao::AssinaturaInvalida);
        }
    }

    let topico = db::buscar_topico_por_nome(pool, topico).await?;
    let Some(topico) = topico else {
        return Err(ErroIngestao::TopicoInexistente);
    };

    if let Some(chave) = chave_idempotencia {
        if let Some(evento) = db::evento_por_chave(pool, chave).await? {
            return Ok(EventoAceito {
                id: evento.id,
                entregas_criadas: 0,
                duplicado: true,
            });
        }
    }

    let payload = String::from_utf8_lossy(corpo).to_string();
    let evento = db::inserir_evento(pool, topico.id, &payload, cabecalhos, chave_idempotencia).await?;
    let entregas_criadas =
        db::criar_entregas_para_evento(pool, evento.id, topico.id).await?;

    Ok(EventoAceito {
        id: evento.id,
        entregas_criadas,
        duplicado: false,
    })
}
