use webhook_bus::dispatcher::backoff_ms;

const HOUR: u64 = 3_600_000;

#[test]
fn progressao_exponencial() {
    assert_eq!(backoff_ms(30_000, 1), 30_000);
    assert_eq!(backoff_ms(30_000, 2), 60_000);
    assert_eq!(backoff_ms(30_000, 3), 120_000);
    assert_eq!(backoff_ms(30_000, 4), 240_000);
    assert_eq!(backoff_ms(30_000, 5), 480_000);
}

#[test]
fn respects_cap_de_uma_hora() {
    assert_eq!(backoff_ms(30_000, 7), 1_920_000);
    assert_eq!(backoff_ms(30_000, 8), HOUR);
    assert_eq!(backoff_ms(30_000, 20), HOUR);
}

#[test]
fn base_ja_no_cap() {
    assert_eq!(backoff_ms(HOUR, 1), HOUR);
    assert_eq!(backoff_ms(HOUR, 3), HOUR);
}

#[test]
fn base_zero_nao_estoura() {
    assert_eq!(backoff_ms(0, 5), 0);
}

#[test]
fn attempt_zero_nao_enters_em_panico() {
    assert_eq!(backoff_ms(30_000, 0), 30_000);
}
