use std::time::Instant;

use crate::assinatura::assinar;
use crate::cache::AssinanteCache;
use crate::modelos::Evento;

use super::Resultado;

/// Entrega HTTP identica a versao anterior: mesmo `reqwest` (timeout de 10s,
/// configurado em `dispatcher`), mesmos headers `X-Webhook-Bus-*` e mesmo HMAC.
pub async fn entregar(
    cliente: &reqwest::Client,
    evento: &Evento,
    assinante: &AssinanteCache,
    numero: i64,
) -> Resultado {
    let Some(url) = assinante.url.as_deref() else {
        return Resultado {
            ok: false,
            codigo: None,
            detalhe: "assinante tipo=webhook sem url".to_string(),
            ms: 0,
        };
    };

    let mut requisicao = cliente
        .post(url)
        .header("Content-Type", "application/json")
        .header("X-Webhook-Bus-Evento", evento.id.to_string())
        .header("X-Webhook-Bus-Tentativa", numero.to_string())
        .body(evento.payload.clone());

    if let Some(segredo) = assinante.segredo.as_deref() {
        if !segredo.is_empty() {
            requisicao = requisicao.header(
                "X-Webhook-Bus-Assinatura",
                assinar(segredo.as_bytes(), evento.payload.as_bytes()),
            );
        }
    }

    let inicio = Instant::now();
    let resposta = requisicao.send().await;
    let ms = inicio.elapsed().as_millis() as u64;

    match resposta {
        Ok(resposta) => {
            let status = resposta.status();
            let codigo = status.as_u16() as i32;
            if status.is_success() {
                Resultado {
                    ok: true,
                    codigo: Some(codigo),
                    detalhe: String::new(),
                    ms,
                }
            } else {
                Resultado {
                    ok: false,
                    codigo: Some(codigo),
                    detalhe: format!("HTTP {codigo}"),
                    ms,
                }
            }
        }
        Err(e) => Resultado {
            ok: false,
            codigo: None,
            detalhe: e.to_string(),
            ms,
        },
    }
}
