//! E13 etapa 1 — testes da regra de IGNORAR no log (distinta do bypass).
//!
//! A confusao que estes testes previnem: `deve_interceptar` decide se a request PASSA pelo
//! proxy; `deve_registrar` decide se ela vira LINHA no log. Sao coisas diferentes, e misturar
//! as duas quebraria o fluxo (uma request ignorada no log AINDA tem que ser encaminhada).
use webhook_bus::proxy::{ProxyConfig, RegraIgnorar};

fn cfg() -> ProxyConfig {
    ProxyConfig {
        listen_port: 9090,
        ignore_paths: vec![
            RegraIgnorar {
                destination: "vpn".into(),
                path_prefix: "/transmission/rpc".into(),
                motivo: "polling do rpc".into(),
            },
            RegraIgnorar {
                destination: "sonarr".into(),
                path_prefix: "/api/v3/qualityProfile".into(),
                motivo: "config estatica".into(),
            },
        ],
        ..Default::default()
    }
}

#[test]
fn ignora_a_rota_declarada() {
    let c = cfg();
    assert!(!c.deve_registrar("vpn:9091", "/transmission/rpc"));
    assert!(!c.deve_registrar("sonarr:8989", "/api/v3/qualityProfile"));
}

#[test]
fn registra_o_resto() {
    let c = cfg();
    // as rotas que ALAVANCAM o trace tem que continuar entrando
    assert!(c.deve_registrar("sonarr:8989", "/api/v3/queue"));
    assert!(c.deve_registrar("sonarr:8989", "/api/v3/command"));
    assert!(c.deve_registrar("sonarr:8989", "/api/v3/series"));
    assert!(c.deve_registrar("jellyfin:8096", "/Items"));
    assert!(c.deve_registrar("seerr:5055", "/api/v1/media"));
}

#[test]
fn a_query_nao_muda_o_match() {
    let c = cfg();
    // sem isto, `?apikey=xxx` faria a regra parar de casar
    assert!(!c.deve_registrar("vpn:9091", "/transmission/rpc?foo=1"));
    assert!(!c.deve_registrar("sonarr:8989", "/api/v3/qualityProfile?apikey=abc"));
}

#[test]
fn o_destino_precisa_bater() {
    let c = cfg();
    // a MESMA rota em outro destino NAO e' ignorada: a regra e' (destino, rota)
    assert!(c.deve_registrar("jellyfin:8096", "/transmission/rpc"));
    assert!(c.deve_registrar("seerr:5055", "/api/v3/qualityProfile"));
}

#[test]
fn o_match_do_destino_ignora_maiuscula_e_porta() {
    let c = cfg();
    assert!(!c.deve_registrar("VPN:9091", "/transmission/rpc"));
    assert!(!c.deve_registrar("Sonarr:8989", "/api/v3/qualityProfile"));
}

#[test]
fn regra_vazia_ignora_tudo_daquele_lado() {
    // destino vazio = qualquer destino; rota vazia = qualquer rota
    let c = ProxyConfig {
        ignore_paths: vec![RegraIgnorar {
            destination: "".into(),
            path_prefix: "/health".into(),
            motivo: "healthcheck".into(),
        }],
        ..Default::default()
    };
    assert!(!c.deve_registrar("sonarr:8989", "/health"));
    assert!(!c.deve_registrar("jellyfin:8096", "/health"));
    assert!(c.deve_registrar("sonarr:8989", "/api/v3/queue"));
}

#[test]
fn sem_regra_nada_e_ignorado() {
    let c = ProxyConfig::default();
    assert!(c.deve_registrar("vpn:9091", "/transmission/rpc"));
    assert!(c.deve_registrar("sonarr:8989", "/api/v3/queue"));
}
