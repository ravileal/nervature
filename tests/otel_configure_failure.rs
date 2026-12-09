//! Configuração OTel: falha ao instalar o subscriber precisa ser explícita.
//! Binarário de teste separado para não contaminar os outros com um subscriber global.

use nervature::otel::{configure, enabled};

#[test]
fn second_configure_fails_loudly_when_subscriber_already_installed() {
    let runtime = tokio::runtime::Runtime::new().expect("runtime para o exporter OTLP");
    let _runtime = runtime.enter();

    let first = configure(true, None, 1.0)
        .expect("primeiro configure")
        .expect("guard do primeiro configure");
    assert!(enabled());

    let second = configure(true, None, 1.0);
    assert!(
        second.is_err(),
        "try_init falho não pode virar Ok com provider destacado"
    );
    assert!(!enabled(), "o estado deve ser resetado depois da falha");

    drop(first);
}
