use webhook_bus::dispatcher::backoff_ms;

const HORA: u64 = 3_600_000;

#[test]
fn progressao_exponencial() {
    assert_eq!(backoff_ms(30_000, 1), 30_000);
    assert_eq!(backoff_ms(30_000, 2), 60_000);
    assert_eq!(backoff_ms(30_000, 3), 120_000);
    assert_eq!(backoff_ms(30_000, 4), 240_000);
    assert_eq!(backoff_ms(30_000, 5), 480_000);
}

#[test]
fn respeita_teto_de_uma_hora() {
    assert_eq!(backoff_ms(30_000, 7), 1_920_000);
    assert_eq!(backoff_ms(30_000, 8), HORA);
    assert_eq!(backoff_ms(30_000, 20), HORA);
}

#[test]
fn base_ja_no_teto() {
    assert_eq!(backoff_ms(HORA, 1), HORA);
    assert_eq!(backoff_ms(HORA, 3), HORA);
}

#[test]
fn base_zero_nao_estoura() {
    assert_eq!(backoff_ms(0, 5), 0);
}

#[test]
fn tentativa_zero_nao_entra_em_panico() {
    assert_eq!(backoff_ms(30_000, 0), 30_000);
}
