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

#[test]
fn nrv_version_and_help_reflect_the_invoked_bin_name() {
    let nrv = option_env!("CARGO_BIN_EXE_nrv").expect("bin nrv deve estar declarado no Cargo.toml");

    let version = Command::new(nrv).arg("--version").output().expect("executar nrv");
    assert!(version.status.success());
    let text = String::from_utf8_lossy(&version.stdout);
    assert!(text.contains("nrv"), "--version não diz nrv: {text}");
    assert!(!text.contains("nervature-cli"), "--version mente sobre o bin: {text}");

    let help = Command::new(nrv).arg("--help").output().expect("executar nrv");
    let help_text = String::from_utf8_lossy(&help.stdout);
    assert!(help_text.contains("nrv"), "--help não diz nrv: {help_text}");

    let long = Command::new(env!("CARGO_BIN_EXE_nervature-cli"))
        .arg("--version")
        .output()
        .expect("executar nervature-cli");
    assert!(
        String::from_utf8_lossy(&long.stdout).contains("nervature-cli"),
        "nome longo deixou de funcionar"
    );
}

#[test]
fn short_alias_plan_and_long_name_are_both_dry_run() {
    let token = match std::env::var("NERVATURE_TOKEN") {
        Ok(token) => token,
        Err(_) => {
            eprintln!("skip: NERVATURE_TOKEN ausente");
            return;
        }
    };
    let desired = temp_file(
        "alias.yml",
        "version: 1\nnamespace: couple-finance\ntopics: {}\n",
    );
    let before = cli()
        .env("NERVATURE_TOKEN", &token)
        .args(["config", "status", "--json"])
        .output()
        .expect("executar cli");

    let nrv = option_env!("CARGO_BIN_EXE_nrv").expect("bin nrv deve estar declarado no Cargo.toml");
    let short = Command::new(nrv)
        .env("NERVATURE_TOKEN", &token)
        .args(["cfg", "p"])
        .arg(&desired)
        .args(["--namespace", "couple-finance", "--json"])
        .output()
        .expect("executar nrv cfg p");
    let out = String::from_utf8_lossy(&short.stdout);
    assert_eq!(short.status.code(), Some(0), "stderr: {}", String::from_utf8_lossy(&short.stderr));
    assert!(out.contains("\"dry_run\":true"), "não é dry-run: {out}");
    assert!(out.contains("\"changed\":false"), "houve mudança: {out}");

    let long = cli()
        .env("NERVATURE_TOKEN", &token)
        .args(["config", "plan"])
        .arg(&desired)
        .args(["--namespace", "couple-finance", "--json"])
        .output()
        .expect("executar nome longo");
    assert_eq!(long.status.code(), Some(0), "nome longo quebrou");

    let after = cli()
        .env("NERVATURE_TOKEN", &token)
        .args(["config", "status", "--json"])
        .output()
        .expect("executar cli");
    assert_eq!(before.stdout, after.stdout, "plan curto/longo mutou o hub");
}
