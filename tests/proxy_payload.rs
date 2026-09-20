//! E13 etapa 2 — testes da captura de payload.
//!
//! O que estes testes protegem:
//!   1. o PADRAO e' nao capturar nada (a decisao "so' metadados" continua valendo)
//!   2. a captura e' por rota, nao global
//!   3. o TETO trunca — e o hash continua sendo o do corpo COMPLETO (senao nao serviria de prova)
//!   4. corpo binario nao quebra (cai para base64)
use webhook_bus::proxy::{ProxyConfig, RegraCaptura};

fn cfg() -> ProxyConfig {
    ProxyConfig {
        capture_body: vec![RegraCaptura {
            destination: "sonarr".into(),
            path_prefix: "/api/v3/command".into(),
            response: false,
            motivo: "o comando diz QUAL acao foi pedida".into(),
        }],
        max_body_bytes: 64,
        ..Default::default()
    }
}

#[test]
fn por_padrao_nao_captura_nada() {
    let c = ProxyConfig::default();
    assert_eq!(c.captura_corpo("sonarr:8989", "/api/v3/command"), (false, false));
    assert_eq!(c.captura_corpo("vpn:9091", "/transmission/rpc"), (false, false));
}

#[test]
fn captura_a_rota_declarada() {
    let c = cfg();
    let (req, resp) = c.captura_corpo("sonarr:8989", "/api/v3/command");
    assert!(req, "o request da rota declarada tem que ser capturado");
    assert!(!resp, "o response so' e' capturado se `response: true`");
}

#[test]
fn nao_captura_outra_rota() {
    let c = cfg();
    assert_eq!(c.captura_corpo("sonarr:8989", "/api/v3/queue"), (false, false));
    assert_eq!(c.captura_corpo("sonarr:8989", "/api/v3/series"), (false, false));
}

#[test]
fn a_query_nao_muda_o_match() {
    let c = cfg();
    let (req, _) = c.captura_corpo("sonarr:8989", "/api/v3/command?apikey=abc");
    assert!(req, "a query nao pode impedir a captura");
}

#[test]
fn o_destino_precisa_bater() {
    let c = cfg();
    // a mesma rota em outro destino nao e' capturada
    assert_eq!(c.captura_corpo("jellyfin:8096", "/api/v3/command"), (false, false));
}

#[test]
fn corpo_pequeno_passa_inteiro() {
    let c = cfg();
    let corpo = b"{\"name\":\"RefreshSeries\"}";
    let (texto, hash, truncado, encoding) = c.preparar_corpo(corpo);
    assert_eq!(texto, "{\"name\":\"RefreshSeries\"}");
    assert!(!truncado, "corpo menor que o teto nao e' truncado");
    assert_eq!(encoding, "utf8");
    // SHA-256 do corpo completo — valor calculado de forma independente (sha256sum), para o
    // teste provar o ALGORITMO e nao apenas a consistencia interna da funcao.
    assert_eq!(
        hash,
        "161859df35d677f882bb921b449d99b8a61f1158d5796abc494316b42ccb038a",
        "hash inesperado — se este valor mudou, o algoritmo mudou"
    );
}

#[test]
fn corpo_grande_e_truncado_mas_o_hash_e_do_completo() {
    let c = cfg();
    let grande = vec![b'a'; 200];
    let (texto, hash, truncado, _) = c.preparar_corpo(&grande);
    assert!(truncado, "corpo acima do teto tem que ser marcado como truncado");
    assert_eq!(texto.len(), 64, "o texto guardado para no teto (max_body_bytes)");

    // O ponto central: o hash continua sendo do corpo INTEIRO (200 bytes), nao do recorte.
    // Sem isso, o hash nao serviria para provar o que a transacao realmente carregou.
    let (_, hash_pequeno, _, _) = c.preparar_corpo(&vec![b'a'; 64]);
    assert_ne!(
        hash, hash_pequeno,
        "se o hash do corpo truncado fosse igual ao do recorte, nao provaria nada"
    );
}

#[test]
fn corpo_binario_cai_para_base64() {
    let c = cfg();
    let binario = vec![0xFF, 0xFE, 0x00, 0x01, 0x80];
    let (texto, _, _, encoding) = c.preparar_corpo(&binario);
    assert_eq!(encoding, "base64");
    assert!(texto.chars().all(|ch| ch.is_ascii_alphanumeric() || "+/=".contains(ch)));
}
