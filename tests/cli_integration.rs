//! Integração real do binário nervature-cli. testes de rede rodam quando NERVATURE_TOKEN existe.

use std::path::PathBuf;
use std::process::Command;

fn cli() -> Command {
    Command::new(env!("CARGO_BIN_EXE_nervature-cli"))
}

fn temp_file(name: &str, body: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("nervature-cli-{}-{name}", std::process::id()));
    std::fs::write(&path, body).expect("escrever fixture");
    path
}

#[test]
fn exit_codes_zero_to_four_are_exercised() {
    // 3: config inválida.
    let invalid = temp_file("invalid.yml", "version: 2\nnamespace: anime2\n");
    let out = cli()
        .args(["config", "validate"])
        .arg(&invalid)
        .args(["--namespace", "anime2"])
        .output()
        .expect("executar cli");
    assert_eq!(out.status.code(), Some(3), "stderr: {}", String::from_utf8_lossy(&out.stderr));

    // 1: arquivo inexistente.
    let missing = std::env::temp_dir().join(format!("nervature-cli-missing-{}", std::process::id()));
    let out = cli()
        .arg("config")
        .arg("plan")
        .arg(&missing)
        .args(["--namespace", "anime2"])
        .output()
        .expect("executar cli");
    assert_eq!(out.status.code(), Some(1), "stderr: {}", String::from_utf8_lossy(&out.stderr));

    // 2: uso inválido.
    let out = cli().args(["config", "bogus"]).output().expect("executar cli");
    assert_eq!(out.status.code(), Some(2));

    // 4: rede/HTTP inválida.
    let out = cli()
        .args(["--base-url", "not-a-url", "hub", "status"])
        .output()
        .expect("executar cli");
    assert_eq!(out.status.code(), Some(4));

    // 0: comando de rede real, quando o hub e o token estão disponíveis.
    if let Ok(token) = std::env::var("NERVATURE_TOKEN") {
        let out = cli()
            .env("NERVATURE_TOKEN", &token)
            .args(["hub", "status"])
            .output()
            .expect("executar cli");
        assert_eq!(out.status.code(), Some(0), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    }
}

#[test]
fn real_plan_emits_diff_and_does_not_mutate_hub() {
    let token = match std::env::var("NERVATURE_TOKEN") {
        Ok(token) => token,
        Err(_) => {
            eprintln!("skip: NERVATURE_TOKEN ausente");
            return;
        }
    };

    // M7: duas execuções reais do executável, mesma entrada, bytes idênticos.
    let first = cli()
        .env("NERVATURE_TOKEN", &token)
        .args(["config", "status", "--json"])
        .output()
        .expect("executar cli");
    let second = cli()
        .env("NERVATURE_TOKEN", &token)
        .args(["config", "status", "--json"])
        .output()
        .expect("executar cli");
    assert_eq!(first.status.code(), Some(0));
    assert_eq!(first.stdout, second.stdout, "--json não determinístico entre execuções");

    let before = first.stdout;
    let baseline = temp_file(
        "baseline.yml",
        "version: 1\nnamespace: anime2\ntopics:\n  anime.legacy: {}\n",
    );
    let desired = temp_file(
        "desired.yml",
        "version: 1\nnamespace: anime2\ntopics:\n  anime.registry: {}\n",
    );
    // Bloqueante: o diff precisa sair do call site real de produção.
    let plan = cli()
        .env("NERVATURE_TOKEN", &token)
        .arg("config")
        .arg("plan")
        .arg(&desired)
        .args(["--namespace", "anime2"])
        .arg("--baseline")
        .arg(&baseline)
        .output()
        .expect("executar cli");
    let stdout = String::from_utf8_lossy(&plan.stdout);
    assert_eq!(plan.status.code(), Some(0), "stderr: {}", String::from_utf8_lossy(&plan.stderr));
    assert!(stdout.contains("# namespace: anime2"), "sem diff no plan: {stdout}");
    assert!(stdout.contains("+ topic:anime.registry"), "sem adição no diff: {stdout}");
    assert!(stdout.contains("- topic:anime.legacy"), "sem remoção no diff: {stdout}");

    let after = cli()
        .env("NERVATURE_TOKEN", &token)
        .args(["config", "status", "--json"])
        .output()
        .expect("executar cli");
    assert_eq!(before, after.stdout, "plan mutou o hub");
}
