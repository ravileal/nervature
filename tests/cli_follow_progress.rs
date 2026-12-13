//! Follow progress (impl 2): the real `nervature-cli` binary against a stub
//! hub serving a poll sequence. DURING proof: intermediate markers (4/17,
//! 9/17) are printed to stderr while later polls still answer `running`, and
//! they are absent from the terminal body — so they cannot come from the end.
//! Negatives: `--json` keeps stdout a single final object with no PROGRESS
//! anywhere; the pipe path never emits ANSI escapes.
use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::{Command, Output};

const MANIFEST: &str = r#"{
  "version": 1,
  "namespace": "anime2",
  "pipelines": [{"slug": "anime-tracker", "name": "Anime tracker", "stages": [{"name": "capture", "command": "pipeline-capture"}]}]
}"#;

fn serve_sequence(bodies: Vec<String>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind stub");
    let addr = listener.local_addr().expect("addr");
    std::thread::spawn(move || {
        for body in bodies {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let mut buf = [0u8; 8192];
            let _ = stream.read(&mut buf);
            let headers = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(headers.as_bytes());
            let _ = stream.write_all(body.as_bytes());
            let _ = stream.flush();
        }
    });
    format!("http://{addr}")
}

fn running(output: &str) -> String {
    serde_json::json!({
        "run": {"status": "running"},
        "steps": [{"name": "provision", "status": "running", "output": output}]
    })
    .to_string()
}

fn succeeded(output: &str) -> String {
    serde_json::json!({
        "run": {"status": "succeeded"},
        "steps": [{"name": "provision", "status": "succeeded", "exit_code": 0, "output": output}]
    })
    .to_string()
}

fn failed(output: &str, error: &str) -> String {
    serde_json::json!({
        "run": {"status": "failed", "error": error},
        "steps": [{"name": "provision", "status": "failed", "exit_code": 3, "output": output, "error": error}]
    })
    .to_string()
}

fn run_cli(bodies: Vec<String>, json: bool) -> Output {
    let base = serve_sequence(bodies);
    let dir = tempfile::TempDir::new().expect("tempdir");
    std::fs::write(dir.path().join("nerv.json"), MANIFEST).expect("manifest");
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_nervature-cli"));
    cmd.args(["--base-url", &base, "--token", "test-token"]);
    if json {
        cmd.arg("--json");
    }
    cmd.args(["pipeline", "run", "anime-tracker"])
        .current_dir(dir.path())
        .env("NERV_PIPELINE_POLL_MS", "10");
    cmd.output().expect("spawn cli")
}

fn success_bodies() -> Vec<String> {
    vec![
        r#"{"run_id": 7}"#.to_string(),
        running("PROGRESS 4/17 paths de armazenamento\ntrabalhando\n"),
        running("PROGRESS 9/17 settings do transmission\n"),
        running("PROGRESS 9/17 settings do transmission\n"),
        succeeded("PROGRESS 17/17 verifica claim do Plex (pulada)\nfeito\n"),
    ]
}

#[test]
fn follow_pipe_prints_progress_during_run_and_dedupes() {
    let out = run_cli(success_bodies(), false);
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(out.status.success(), "exit={:?} stderr={stderr}", out.status.code());
    let value: serde_json::Value =
        serde_json::from_str(stdout.trim()).expect("stdout e um unico objeto JSON final");
    assert_eq!(value["status"], "succeeded");
    assert!(!stdout.contains("4/17"), "stdout final nao pode conter progresso intermediario: {stdout}");
    assert!(
        stderr.contains("[run 7] PROGRESS 4/17"),
        "4/17 so existia nos polls running (DURANTE): {stderr}"
    );
    assert_eq!(
        stderr.matches("[run 7] PROGRESS 9/17").count(),
        1,
        "9/17 repetido pela stub deve sair uma vez: {stderr}"
    );
    assert!(stderr.contains("PROGRESS 17/17"), "marcador final via cauda da etapa: {stderr}");
    assert!(!stderr.contains('\u{1b}'), "pipe nao-TTY sem ANSI: {stderr:?}");
}

#[test]
fn follow_json_keeps_single_object_and_no_progress_anywhere() {
    let out = run_cli(success_bodies(), true);
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(out.status.success(), "exit={:?} stderr={stderr}", out.status.code());
    let value: serde_json::Value =
        serde_json::from_str(stdout.trim()).expect("stdout e um unico objeto JSON final");
    assert_eq!(value["status"], "succeeded");
    assert!(!stdout.contains("PROGRESS"), "--json sem PROGRESS no stdout: {stdout}");
    assert!(!stderr.contains("PROGRESS"), "--json sem progresso no stderr: {stderr}");
}

#[test]
fn follow_failure_preserves_detail_marker_and_redacts() {
    // O "segredo" e o proprio token da CLI: toda superficie do follow o redige.
    let bodies = vec![
        r#"{"run_id": 7}"#.to_string(),
        running("PROGRESS 7/17 gera .env\ntoken=test-token\n"),
        failed(
            "comeco\nPROGRESS 7/17 gera .env\nfalhou token=test-token agora\n",
            "explodeu",
        ),
    ];
    let out = run_cli(bodies, false);
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(!out.status.success(), "falha no meio deve sair !=0: {stdout} {stderr}");
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr.contains("PROGRESS 7/17"), "ultimo marcador preservado: {stderr}");
    assert!(stderr.contains("saida da etapa"), "detalhamento atual (cauda) preservado: {stderr}");
    assert!(stderr.contains("o que fazer"), "roteiro de recuperacao preservado: {stderr}");
    assert!(stderr.contains("***REDACTED***"), "token redigido na mensagem: {stderr}");
    assert!(
        !format!("{stdout}{stderr}").contains("test-token"),
        "token vazou em alguma superficie do follow"
    );
}
