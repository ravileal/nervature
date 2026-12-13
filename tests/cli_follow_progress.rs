//! Follow progress (impl 2): the real `nervature-cli` binary against a stub
//! hub serving a poll sequence. DURING proof: intermediate markers (4/17,
//! 9/17) are printed to stderr while later polls still answer `running`, and
//! they are absent from the terminal body — so they cannot come from the end.
//! Negatives: `--json` keeps stdout a single final object with no PROGRESS
//! anywhere; the pipe path never emits ANSI escapes.
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::{Child, Command, Output, Stdio};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::time::{Duration, Instant};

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

fn running_two(output_a: &str, output_b: &str) -> String {
    serde_json::json!({
        "run": {"status": "running"},
        "steps": [
            {"name": "checkout", "status": "running", "output": output_a},
            {"name": "gates", "status": "running", "output": output_b}
        ]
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

/// Stub "stepped": cada corpo so e servido quando o teste libera `gate`.
/// `arrived` sinaliza que a requisicao foi aceita (antes da resposta), para
/// medir a fase ANTES sem depender de `cmd.output()` ao final do processo.
fn serve_stepped(bodies: Vec<String>, arrived: Sender<()>, gate: Receiver<()>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind stub");
    let addr = listener.local_addr().expect("addr");
    std::thread::spawn(move || {
        for (i, body) in bodies.into_iter().enumerate() {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let mut buf = [0u8; 8192];
            let _ = stream.read(&mut buf);
            let _ = arrived.send(());
            if i > 0 {
                let _ = gate.recv();
            }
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

/// Spawna a CLI com stdout/stderr em pipe e entrega cada linha por canal,
/// permitindo observar as fases enquanto o run ainda responde `running`.
fn spawn_cli_stepped(base: &str) -> (Child, Receiver<String>, Receiver<String>, tempfile::TempDir) {
    let dir = tempfile::TempDir::new().expect("tempdir");
    std::fs::write(dir.path().join("nerv.json"), MANIFEST).expect("manifest");
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_nervature-cli"));
    cmd.args(["--base-url", base, "--token", "test-token"])
        .args(["pipeline", "run", "anime-tracker"])
        .current_dir(dir.path())
        .env("NERV_PIPELINE_POLL_MS", "10")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().expect("spawn cli");
    let (out_tx, out_rx) = channel();
    let (err_tx, err_rx) = channel();
    let stdout = child.stdout.take().expect("stdout pipe");
    let stderr = child.stderr.take().expect("stderr pipe");
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if out_tx.send(line).is_err() {
                break;
            }
        }
    });
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            if err_tx.send(line).is_err() {
                break;
            }
        }
    });
    (child, out_rx, err_rx, dir)
}

/// Drena o que chegou ate `wait`; usado em cada fase para medir o estado real.
fn drain(rx: &Receiver<String>, wait: Duration) -> Vec<String> {
    let mut out = Vec::new();
    let deadline = Instant::now() + wait;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        match rx.recv_timeout(remaining) {
            Ok(line) => out.push(line),
            Err(_) => break,
        }
    }
    out
}

fn append_lines(target: &mut String, lines: Vec<String>) {
    for line in lines {
        target.push_str(&line);
        target.push('\n');
    }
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

/// Polls com output comum (sem nenhum marcador `PROGRESS`), como os stages da
/// pipeline `event-hub`. A porcentagem deve vir do status do stage.
fn no_marker_bodies() -> Vec<String> {
    vec![
        r#"{"run_id": 7}"#.to_string(),
        running("compilando\n"),
        running("compilando\nmais um passo\n"),
        succeeded("concluido\n"),
    ]
}

#[test]
fn follow_pipe_shows_status_fallback_and_live_lines_without_markers() {
    let out = run_cli(no_marker_bodies(), false);
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(out.status.success(), "exit={:?} stderr={stderr}", out.status.code());

    // DEPOIS: stdout segue um unico objeto JSON final, sem progresso/detalhe.
    let value: serde_json::Value =
        serde_json::from_str(stdout.trim()).expect("stdout e um unico objeto JSON final");
    assert_eq!(value["status"], "succeeded");
    assert!(!stdout.contains("[1/1]"), "stdout nao pode conter progresso: {stdout}");
    assert!(!stdout.contains("provision │"), "stdout nao pode conter detalhe: {stdout}");

    // DURANTE: as linhas so existiam nos polls `running` (antes do `succeeded`).
    assert!(
        stderr.contains("[run 7] [1/1]"),
        "fallback por status deve renderizar [i/n] no pipe: {stderr}"
    );
    assert!(
        stderr.contains("0%"),
        "sem marcador, done=0/total=1 deve renderizar 0%: {stderr}"
    );
    assert!(
        stderr.contains("provision │ compilando"),
        "linha nova de output ao vivo: {stderr}"
    );
    assert!(
        stderr.contains("provision │ mais um passo"),
        "linha nova do segundo poll ao vivo: {stderr}"
    );
    assert_eq!(
        stderr.matches("provision │ compilando").count(),
        1,
        "linha ja emitida nao pode repetir (dedup): {stderr}"
    );

    // Negativas: sem marcador inventado, sem ANSI em pipe.
    assert!(!stderr.contains("PROGRESS"), "sem marcador nao pode aparecer PROGRESS: {stderr}");
    assert!(!stderr.contains('\u{1b}'), "pipe nao-TTY sem ANSI: {stderr:?}");
}

#[test]
fn follow_pipe_phases_antes_durante_depois_without_markers() {
    let (gate_tx, gate_rx) = channel();
    let (arrived_tx, arrived_rx) = channel();
    let base = serve_stepped(no_marker_bodies(), arrived_tx, gate_rx);
    let (mut child, out_rx, err_rx, _dir) = spawn_cli_stepped(&base);
    let mut stderr = String::new();
    let mut stdout = String::new();

    // ANTES: dispatch aceito, nenhum poll `running` servido ainda.
    arrived_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("dispatch aceito antes de qualquer progresso");
    append_lines(&mut stderr, drain(&err_rx, Duration::from_millis(120)));
    assert!(
        child.try_wait().expect("try_wait").is_none(),
        "ANTES: processo segue ativo (estado de origem visivel)"
    );
    assert!(!stderr.contains("[1/1]"), "ANTES: ainda sem [i/n]: {stderr}");
    assert!(!stderr.contains("provision │"), "ANTES: ainda sem linha viva: {stderr}");
    assert!(!stderr.contains("0%"), "ANTES: ainda sem porcentagem: {stderr}");
    assert!(!stderr.contains("PROGRESS"), "ANTES: nenhum marcador: {stderr}");

    // DURANTE: primeiro poll `running`, antes de existir estado terminal.
    gate_tx.send(()).expect("libera poll 1");
    append_lines(&mut stderr, drain(&err_rx, Duration::from_millis(200)));
    assert!(stderr.contains("[run 7] [1/1]"), "DURANTE: [i/n] no pipe: {stderr}");
    assert!(stderr.contains("0%"), "DURANTE: porcentagem de done=0: {stderr}");
    assert!(stderr.contains("provision │ compilando"), "DURANTE: linha viva: {stderr}");
    assert!(
        child.try_wait().expect("try_wait").is_none(),
        "DURANTE: hub ainda responde running"
    );
    assert!(
        !stderr.contains("concluido com sucesso"),
        "DURANTE: estado final ainda ausente: {stderr}"
    );
    assert!(!stderr.contains("PROGRESS"), "DURANTE: sem marcador inventado: {stderr}");
    assert!(!stderr.contains('\u{1b}'), "DURANTE: pipe sem ANSI: {stderr:?}");
    append_lines(&mut stdout, drain(&out_rx, Duration::from_millis(60)));
    assert!(stdout.trim().is_empty(), "DURANTE: stdout ainda sem JSON final: {stdout}");

    // DURANTE (2): linha nova do segundo poll, sem reemitir a anterior.
    gate_tx.send(()).expect("libera poll 2");
    append_lines(&mut stderr, drain(&err_rx, Duration::from_millis(200)));
    assert!(stderr.contains("provision │ mais um passo"), "DURANTE: nova linha: {stderr}");
    assert_eq!(
        stderr.matches("provision │ compilando").count(),
        1,
        "DURANTE: linha antiga nao repetida: {stderr}"
    );
    assert!(
        child.try_wait().expect("try_wait").is_none(),
        "DURANTE: ainda running no segundo poll"
    );

    // DEPOIS: so agora o hub responde o estado terminal.
    gate_tx.send(()).expect("libera terminal");
    let status = child.wait().expect("wait");
    assert!(status.success(), "DEPOIS: exit={status:?} stderr={stderr}");
    append_lines(&mut stdout, drain(&out_rx, Duration::from_millis(200)));
    append_lines(&mut stderr, drain(&err_rx, Duration::from_millis(120)));
    let value: serde_json::Value =
        serde_json::from_str(stdout.trim()).expect("DEPOIS: stdout e um unico JSON final");
    assert_eq!(value["status"], "succeeded", "DEPOIS: estado terminal: {stdout}");
    assert!(
        stderr.contains("[run 7] concluido com sucesso"),
        "DEPOIS: conclusao presente no stderr: {stderr}"
    );
    assert!(!stdout.contains("[1/1]"), "DEPOIS: stdout sem progresso: {stdout}");
    assert!(!stdout.contains("provision │"), "DEPOIS: stdout sem detalhe: {stdout}");
    assert!(!stderr.contains("PROGRESS"), "DEPOIS: nenhum marcador: {stderr}");
    assert!(!stderr.contains('\u{1b}'), "DEPOIS: pipe sem ANSI: {stderr:?}");
}

#[test]
fn follow_live_lines_are_redacted_and_capped_per_poll() {
    let mut output = String::from("token=test-token\n");
    for i in 1..=14 {
        output.push_str(&format!("linha {i}\n"));
    }
    let out = run_cli(
        vec![r#"{"run_id": 7}"#.to_string(), running(&output), succeeded("ok\n")],
        false,
    );
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(out.status.success(), "exit={:?} stderr={stderr}", out.status.code());
    // Redação: nem o token da CLI nem o valor vazam em nenhuma superfície.
    assert!(!format!("{stdout}{stderr}").contains("test-token"), "token vazou: {stderr}");
    assert!(stderr.contains("***REDACTED***"), "linha viva redigida: {stderr}");
    // Limite: 15 linhas completas novas -> 10 impressas + aviso do restante.
    assert!(stderr.contains("linha 9"), "nonata linha impressa (10a inclui o token): {stderr}");
    assert!(!stderr.contains("linha 10"), "acima do limite nao imprime: {stderr}");
    assert!(stderr.contains("+5 linhas neste poll"), "aviso de truncamento: {stderr}");
}

#[test]
fn follow_live_budget_is_shared_across_stages_per_poll() {
    let a = (1..=8).map(|i| format!("a{i}\n")).collect::<String>();
    let b = (1..=8).map(|i| format!("b{i}\n")).collect::<String>();
    let out = run_cli(
        vec![r#"{"run_id": 7}"#.to_string(), running_two(&a, &b), succeeded("ok\n")],
        false,
    );
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(out.status.success(), "exit={:?} stderr={stderr}", out.status.code());

    // 16 linhas novas no mesmo poll: no maximo 10 no total, com um unico aviso.
    let detail_lines = stderr.lines().filter(|line| line.contains(" │ ")).count();
    assert_eq!(detail_lines, 10, "orcamento e por poll, nao por stage: {stderr}");
    assert!(stderr.contains("a8"), "primeiro stage consume 8 linhas: {stderr}");
    assert!(stderr.contains("b2"), "segundo stage recebe o resto do orcamento: {stderr}");
    assert!(!stderr.contains("b3"), "acima do orcamento nao imprime: {stderr}");
    assert!(stderr.contains("+6 linhas neste poll"), "aviso unico do excedente: {stderr}");
    assert_eq!(stderr.matches("linhas neste poll").count(), 1, "aviso so uma vez: {stderr}");
    assert!(!stdout.contains("a1"), "stdout nao recebe detalhe: {stdout}");
}

#[test]
fn follow_json_without_markers_keeps_stdout_and_stderr_clean() {
    let out = run_cli(no_marker_bodies(), true);
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(out.status.success(), "exit={:?} stderr={stderr}", out.status.code());
    let value: serde_json::Value =
        serde_json::from_str(stdout.trim()).expect("stdout e um unico objeto JSON final");
    assert_eq!(value["status"], "succeeded");
    for needle in ["[1/1]", "provision │", "PROGRESS", "0%"] {
        assert!(!stdout.contains(needle), "--json stdout limpo ({needle}): {stdout}");
        assert!(!stderr.contains(needle), "--json stderr limpo ({needle}): {stderr}");
    }
}
