//! E4 — testes da regra de escopo do proxy.
//!
//! A decisao do usuario foi "interceptar TUDO que nao sai da rede". Isso e' uma regra
//! NEGATIVA, entao o que precisa de teste nao e' o que passa — e' o que NAO passa (o bypass).
//! Se estes testes falharem, o proxy vira loop (intercepta a si mesmo), intercepta o ingress,
//! ou passa a ser saida de rede. Os tres estao na lista de riscos do estudo.

use std::collections::BTreeMap;
use webhook_bus::proxy::{Bypass, ProxyConfig};

fn config() -> ProxyConfig {
    let mut destinations = BTreeMap::new();
    destinations.insert("sonarr".to_string(), "sonarr:8989".to_string());
    destinations.insert("jellyfin".to_string(), "jellyfin:8096".to_string());

    ProxyConfig {
        listen_port: 8096,
        bypass: Bypass {
            self_names: vec!["bus".into(), "localhost".into(), "127.0.0.1".into()],
            ingress: vec!["nginx".into()],
            egress: vec!["1.1.1.1".into()],
            services: vec![],
        },
        destinations,
        // `..Default::default()` de proposito: este helper testa o ESCOPO (bypass), nao a
        // captura nem o bypass de rota. Sem isto, cada campo novo na ProxyConfig quebra o
        // teste por um motivo que nao tem a ver com o que ele verifica.
        ..Default::default()
    }
}

#[test]
fn intercepta_trafego_entre_servicos() {
    let c = config();
    // O caso que o usuario quer ver: servico falando com servico.
    assert!(c.deve_interceptar("sonarr:8989"));
    assert!(c.deve_interceptar("jellyfin:8096"));
    assert!(c.deve_interceptar("sonarr")); // sem porta tambem
}

#[test]
fn nao_intercepta_a_si_mesmo() {
    // Risco "loop de proxy": se o hub interceptasse o proprio nome, ele proxia a si mesmo.
    let c = config();
    assert!(!c.deve_interceptar("bus:8095"));
    assert!(!c.deve_interceptar("bus"));
    assert!(!c.deve_interceptar("127.0.0.1:8095"));
}

#[test]
fn nao_intercepta_o_ingress() {
    // O nginx ja' e' o ingress e termina TLS na borda: interceptar seria duplicar o papel.
    let c = config();
    assert!(!c.deve_interceptar("nginx:80"));
    assert!(!c.deve_interceptar("nginx"));
}

#[test]
fn nao_intercepta_egress() {
    // Decisao explicita do usuario: o que sai da rede fica FORA do escopo.
    let c = config();
    assert!(!c.deve_interceptar("1.1.1.1:443"));
    assert!(!c.deve_interceptar("1.1.1.1"));
}

#[test]
fn case_insensitive_e_com_e_sem_porta() {
    let c = config();
    assert!(!c.deve_interceptar("NGINX:80"));
    assert!(!c.deve_interceptar("Bus:8095"));
    assert!(c.deve_interceptar("SONARR:8989"));
}

#[test]
fn destino_real_resolve_pelo_mapa() {
    let c = config();
    // O log tem que dizer o alvo VERDADEIRO, nao o nome que o cliente usou.
    assert_eq!(c.destino_real("sonarr"), "sonarr:8989");
    assert_eq!(c.destino_real("sonarr:8989"), "sonarr:8989");
    // Desconhecido: devolve o proprio host (nao inventa destino).
    assert_eq!(c.destino_real("desconhecido:1234"), "desconhecido:1234");
}

#[test]
fn validacao_recusa_destino_mal_formado() {
    let mut c = config();
    c.destinations.insert("quebrado".into(), "sem-porta".into());
    assert!(c.validar().is_err(), "destino sem :porta deve ser recusado na subida");

    let mut c = config();
    c.destinations.insert("porta_ruim".into(), "host:abc".into());
    assert!(c.validar().is_err(), "porta nao numerica deve ser recusada");
}

#[test]
fn validacao_recusa_porta_zero() {
    let mut c = config();
    c.listen_port = 0;
    assert!(c.validar().is_err());
}
