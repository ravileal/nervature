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

fn write_json_response(stream: &mut std::net::TcpStream, body: &str) {
    let headers = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(headers.as_bytes());
    let _ = stream.write_all(body.as_bytes());
    let _ = stream.flush();
}

/// `nrv pipeline run` probes GET /health before POST /nerv/run; the stub
/// answers it without consuming one of the scripted bodies.
fn is_health_probe(buf: &[u8]) -> bool {
    String::from_utf8_lossy(buf).starts_with("GET /health ")
}

fn serve_sequence(bodies: Vec<String>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind stub");
    let addr = listener.local_addr().expect("addr");
    std::thread::spawn(move || {
        for body in bodies {
            loop {
                let Ok((mut stream, _)) = listener.accept() else {
                    return;
                };
                let mut buf = [0u8; 8192];
                let n = stream.read(&mut buf).unwrap_or(0);
                if is_health_probe(&buf[..n]) {
                    write_json_response(&mut stream, r#"{"ok":true}"#);
                    continue;
                }
                write_json_response(&mut stream, &body);
                break;
            }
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
            loop {
                let Ok((mut stream, _)) = listener.accept() else {
                    return;
                };
                let mut buf = [0u8; 8192];
                let n = stream.read(&mut buf).unwrap_or(0);
                if is_health_probe(&buf[..n]) {
                    write_json_response(&mut stream, r#"{"ok":true}"#);
                    continue;
                }
                let _ = arrived.send(());
                if i > 0 {
                    let _ = gate.recv();
                }
                write_json_response(&mut stream, &body);
                break;
            }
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

// --- FB-1 Task 2: structured step progress preferred over legacy text ---

fn running_progress(output: &str, progress: serde_json::Value) -> String {
    serde_json::json!({
        "run": {"status": "running"},
        "steps": [{"name": "provision", "status": "running", "output": output, "progress": progress}]
    })
    .to_string()
}

fn succeeded_progress(output: &str, progress: serde_json::Value) -> String {
    serde_json::json!({
        "run": {"status": "succeeded"},
        "steps": [{"name": "provision", "status": "succeeded", "exit_code": 0, "output": output, "progress": progress}]
    })
    .to_string()
}

fn failed_progress(output: &str, error: &str, progress: serde_json::Value) -> String {
    serde_json::json!({
        "run": {"status": "failed", "error": error},
        "steps": [{"name": "provision", "status": "failed", "exit_code": 3, "output": output, "error": error, "progress": progress}]
    })
    .to_string()
}

fn structured_bodies() -> Vec<String> {
    vec![
        r#"{"run_id": 7}"#.to_string(),
        running_progress(
            "PROGRESS 9/17 legado nao pode vencer\n",
            serde_json::json!({
                "total": 9, "completed": 4, "percent": 44,
                "current": {"name": "vpn up", "waiting": false},
                "last_completed": "compose config", "failed": null, "done": false
            }),
        ),
        running_progress(
            "PROGRESS 9/17 legado nao pode vencer\n",
            serde_json::json!({
                "total": 9, "completed": 4, "percent": 44,
                "current": {"name": "vpn healthy", "waiting": true, "timeout_secs": 600},
                "last_completed": "vpn up", "failed": null, "done": false
            }),
        ),
        // Poll repetido da mesma espera: nao pode reemitir nem avancar %.
        running_progress(
            "PROGRESS 9/17 legado nao pode vencer\n",
            serde_json::json!({
                "total": 9, "completed": 4, "percent": 44,
                "current": {"name": "vpn healthy", "waiting": true, "timeout_secs": 600},
                "last_completed": "vpn up", "failed": null, "done": false
            }),
        ),
        running_progress(
            "PROGRESS 9/17 legado nao pode vencer\n",
            serde_json::json!({
                "total": 9, "completed": 5, "percent": 55,
                "current": {"name": "stack up", "waiting": false},
                "last_completed": "vpn healthy", "failed": null, "done": false
            }),
        ),
        succeeded_progress(
            "feito\n",
            serde_json::json!({
                "total": 9, "completed": 9, "percent": 100,
                "current": null, "last_completed": "nginx healthy",
                "failed": null, "done": true
            }),
        ),
    ]
}

#[test]
fn follow_pipe_prefers_structured_progress_and_keeps_percent_during_wait() {
    let (gate_tx, gate_rx) = channel();
    let (arrived_tx, arrived_rx) = channel();
    let bodies = structured_bodies();
    let base = serve_stepped(bodies.clone(), arrived_tx, gate_rx);
    let (mut child, out_rx, err_rx, _dir) = spawn_cli_stepped(&base);
    let mut stderr = String::new();
    let mut stdout = String::new();

    // ANTES: dispatch aceito e primeiro poll ainda bloqueado no stub.
    arrived_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("dispatch aceito");
    arrived_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("primeiro poll aceito");
    append_lines(&mut stderr, drain(&err_rx, Duration::from_millis(120)));
    assert!(
        child.try_wait().expect("try_wait").is_none(),
        "ANTES: processo ativo"
    );
    assert!(
        !stderr.contains("4/9"),
        "ANTES: ainda sem progresso: {stderr}"
    );
    assert!(
        !stderr.contains("44%"),
        "ANTES: ainda sem percentual: {stderr}"
    );
    assert!(
        !stderr.contains("PROGRESS 9/17"),
        "ANTES: legado ignorado: {stderr}"
    );

    // DURANTE 1: primeiro snapshot estruturado (vpn up, nao espera).
    gate_tx.send(()).expect("libera poll 1");
    arrived_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("poll 2 aceito");
    append_lines(&mut stderr, drain(&err_rx, Duration::from_millis(180)));
    assert!(
        stderr.contains("[run 7] provision 4/9 44% · vpn up"),
        "DURANTE 1: completed/total/percent/fase: {stderr}"
    );
    assert!(
        !stderr.contains("PROGRESS 9/17"),
        "DURANTE 1: progresso estruturado prefere ao marcador legado: {stderr}"
    );
    assert!(
        child.try_wait().expect("try_wait").is_none(),
        "DURANTE 1: ainda running"
    );
    append_lines(&mut stdout, drain(&out_rx, Duration::from_millis(50)));
    assert!(
        stdout.trim().is_empty(),
        "DURANTE 1: stdout ainda sem JSON final: {stdout}"
    );

    // DURANTE 2: entra em espera nomeada com teto; percentual permanece 44%.
    gate_tx.send(()).expect("libera poll 2");
    arrived_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("poll 3 aceito");
    append_lines(&mut stderr, drain(&err_rx, Duration::from_millis(180)));
    let waiting_line = "[run 7] provision 4/9 44% · vpn healthy (aguardando, teto 600s)";
    assert!(
        stderr.contains(waiting_line),
        "DURANTE 2: fase de espera nomeada com mesmo percentual: {stderr}"
    );
    assert!(
        !stderr.contains("55%"),
        "DURANTE 2: espera nao avanca percentual: {stderr}"
    );
    assert_eq!(
        stderr.matches(waiting_line).count(),
        1,
        "DURANTE 2: linha de espera emitida uma vez: {stderr}"
    );

    // DURANTE 3: poll repetido da espera nao reemite nem avanca.
    gate_tx.send(()).expect("libera poll 3");
    arrived_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("poll 4 aceito");
    append_lines(&mut stderr, drain(&err_rx, Duration::from_millis(160)));
    assert_eq!(
        stderr.matches(waiting_line).count(),
        1,
        "DURANTE 3: espera repetida deduplicada: {stderr}"
    );
    assert!(
        !stderr.contains("55%"),
        "DURANTE 3: nada de percentual falso: {stderr}"
    );

    // DURANTE 4: proximo substep real concluido avanca o percentual.
    gate_tx.send(()).expect("libera poll 4");
    arrived_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("poll 5 aceito");
    append_lines(&mut stderr, drain(&err_rx, Duration::from_millis(180)));
    assert!(
        stderr.contains("[run 7] provision 5/9 55% · stack up"),
        "DURANTE 4: proximo substep real: {stderr}"
    );
    assert!(
        child.try_wait().expect("try_wait").is_none(),
        "DURANTE 4: ainda running"
    );

    // DEPOIS: snapshot final done=true com 100% e ultimo substep nomeado.
    gate_tx.send(()).expect("libera poll terminal");
    let status = child.wait().expect("wait");
    assert!(status.success(), "DEPOIS: exit={status:?} stderr={stderr}");
    append_lines(&mut stdout, drain(&out_rx, Duration::from_millis(200)));
    append_lines(&mut stderr, drain(&err_rx, Duration::from_millis(150)));
    let value: serde_json::Value =
        serde_json::from_str(stdout.trim()).expect("DEPOIS: stdout e um unico JSON final");
    assert_eq!(
        value["status"], "succeeded",
        "DEPOIS: estado terminal: {stdout}"
    );
    assert!(
        stderr.contains("[run 7] provision 9/9 100% · concluido (nginx healthy)"),
        "DEPOIS: snapshot final renderizado: {stderr}"
    );
    assert!(
        !stderr.contains("PROGRESS 9/17"),
        "DEPOIS: marcador legado nunca venceu o estruturado: {stderr}"
    );
    assert!(!stderr.contains('\u{1b}'), "pipe sem ANSI: {stderr:?}");
}

#[test]
fn follow_failure_reports_structured_failed_substep_cause_and_last_completed() {
    let bodies = vec![
        r#"{"run_id": 7}"#.to_string(),
        running_progress(
            "aguardando\n",
            serde_json::json!({
                "total": 9, "completed": 4, "percent": 44,
                "current": {"name": "vpn healthy", "waiting": true, "timeout_secs": 600},
                "last_completed": "vpn up", "failed": null, "done": false
            }),
        ),
        failed_progress(
            "PROGRESS 4/9 legado\nfalhou token=test-token\n",
            "explodeu",
            serde_json::json!({
                "total": 9, "completed": 4, "percent": 44,
                "current": {"name": "vpn healthy", "waiting": true, "timeout_secs": 600},
                "last_completed": "vpn up",
                "failed": {
                    "substep": "vpn healthy",
                    "cause": "timeout de 600s aguardando health da vpn (token=test-token)"
                },
                "done": false
            }),
        ),
    ];
    let out = run_cli(bodies, false);
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    assert_eq!(out.status.code(), Some(1), "stderr: {stderr}");
    assert!(
        stderr.contains("substep \"vpn healthy\""),
        "falha nomeia o substep: {stderr}"
    );
    assert!(
        stderr.contains("ultimo concluido: \"vpn up\""),
        "falha preserva last_completed: {stderr}"
    );
    assert!(
        stderr.contains("timeout de 600s aguardando health da vpn"),
        "falha inclui a causa nomeada: {stderr}"
    );
    assert!(
        stderr.contains("explodeu"),
        "erro atual do step preservado: {stderr}"
    );
    assert!(
        stderr.contains("o que fazer"),
        "roteiro de recuperacao preservado: {stderr}"
    );
    assert!(
        stderr.contains("***REDACTED***"),
        "causa redigida: {stderr}"
    );
    assert!(
        !format!("{stdout}{stderr}").contains("test-token"),
        "token vazou na falha estruturada"
    );
}

#[test]
fn follow_json_with_structured_progress_keeps_stdout_and_stderr_clean() {
    let out = run_cli(structured_bodies(), true);
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(
        out.status.success(),
        "exit={:?} stderr={stderr}",
        out.status.code()
    );
    let value: serde_json::Value =
        serde_json::from_str(stdout.trim()).expect("stdout e um unico objeto JSON final");
    assert_eq!(value["status"], "succeeded");
    for needle in [
        "4/9",
        "44%",
        "5/9",
        "55%",
        "vpn healthy",
        "aguardando",
        "PROGRESS",
        "[run ",
    ] {
        assert!(
            !stdout.contains(needle),
            "--json stdout limpo ({needle}): {stdout}"
        );
        assert!(
            !stderr.contains(needle),
            "--json stderr limpo ({needle}): {stderr}"
        );
    }
}

fn strip_ansi(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            match chars.peek() {
                Some('[') => {
                    chars.next();
                    for n in chars.by_ref() {
                        if ('@'..='~').contains(&n) {
                            break;
                        }
                    }
                }
                Some(']') => {
                    chars.next();
                    while let Some(n) = chars.next() {
                        if n == '\u{7}' {
                            break;
                        }
                        if n == '\u{1b}' {
                            if chars.peek() == Some(&'\\') {
                                chars.next();
                            }
                            break;
                        }
                    }
                }
                Some(_) => {
                    chars.next();
                }
                None => {}
            }
        } else if c == '\r' {
            out.push('\n');
        } else {
            out.push(c);
        }
    }
    out
}

#[test]
fn follow_tty_shows_structured_progress_phase_percent_and_waiting() {
    let base = serve_sequence(structured_bodies());
    let dir = tempfile::TempDir::new().expect("tempdir");
    std::fs::write(dir.path().join("nerv.json"), MANIFEST).expect("manifest");
    let bin = env!("CARGO_BIN_EXE_nervature-cli");
    let shell = format!(
        "{} --base-url {} --token test-token pipeline run anime-tracker",
        bin, base
    );
    let out = Command::new("script")
        .args(["-qec", &shell, "/dev/null"])
        .current_dir(dir.path())
        .env("NERV_PIPELINE_POLL_MS", "60")
        .env("TERM", "xterm-256color")
        .stdin(Stdio::null())
        .output()
        .expect("spawn cli under pty");
    let raw = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        out.status.success(),
        "TTY exit={:?} raw={raw:?}",
        out.status.code()
    );
    let text = strip_ansi(&raw);
    assert!(text.contains("4/9"), "TTY mostra completed/total: {text}");
    assert!(text.contains("44%"), "TTY mostra percentual real: {text}");
    assert!(text.contains("vpn up"), "TTY mostra fase atual: {text}");
    assert!(
        text.contains("vpn healthy (aguardando, teto 600s) · 44% (4/9)"),
        "TTY mostra espera nomeada com teto e percentual mantido: {text}"
    );
    assert!(
        !text.contains("vpn healthy (aguardando, teto 600s) · 55%"),
        "TTY nao avanca percentual durante a espera: {text}"
    );
    assert!(
        text.contains("5/9"),
        "TTY mostra proximo substep real: {text}"
    );
    assert!(
        text.contains("55%"),
        "TTY mostra 55% no substep real: {text}"
    );
    assert!(text.contains("9/9"), "TTY mostra snapshot final: {text}");
    assert!(text.contains("100%"), "TTY mostra 100% no fim: {text}");
    assert!(
        text.contains("nginx healthy"),
        "TTY mostra ultimo substep: {text}"
    );
    assert!(
        !text.contains("PROGRESS 9/17"),
        "TTY prefere estruturado ao legado: {text}"
    );
    assert!(
        !text.contains("test-token"),
        "token nao vaza no TTY: {text}"
    );
}

fn running_progress_attempt(
    output: &str,
    attempt_count: u64,
    started_at: &str,
    progress: serde_json::Value,
) -> String {
    serde_json::json!({
        "run": {"status": "running"},
        "steps": [{
            "name": "provision",
            "status": "running",
            "attempt_count": attempt_count,
            "started_at": started_at,
            "output": output,
            "progress": progress
        }]
    })
    .to_string()
}

fn succeeded_progress_attempt(
    output: &str,
    attempt_count: u64,
    started_at: &str,
    progress: serde_json::Value,
) -> String {
    serde_json::json!({
        "run": {"status": "succeeded"},
        "steps": [{
            "name": "provision",
            "status": "succeeded",
            "exit_code": 0,
            "attempt_count": attempt_count,
            "started_at": started_at,
            "output": output,
            "progress": progress
        }]
    })
    .to_string()
}

#[test]
fn follow_pipe_retry_resets_structured_progress_for_new_attempt() {
    let bodies = vec![
        r#"{"run_id": 7}"#.to_string(),
        running_progress_attempt(
            "tentativa 1\n",
            1,
            "2026-12-17T10:00:00.000Z",
            serde_json::json!({
                "total": 9, "completed": 4, "percent": 44,
                "current": {"name": "vpn healthy", "waiting": true, "timeout_secs": 600},
                "last_completed": "vpn up", "failed": null, "done": false
            }),
        ),
        running_progress_attempt(
            "tentativa 1\n",
            1,
            "2026-12-17T10:00:00.000Z",
            serde_json::json!({
                "total": 9, "completed": 5, "percent": 55,
                "current": {"name": "nginx recreate", "waiting": false},
                "last_completed": "app healthy", "failed": null, "done": false
            }),
        ),
        running_progress_attempt(
            "tentativa 2\n",
            2,
            "2026-12-17T10:02:00.000Z",
            serde_json::json!({
                "total": 9, "completed": 0, "percent": 0,
                "current": {"name": "pre-up artifacts", "waiting": false},
                "last_completed": null, "failed": null, "done": false
            }),
        ),
        running_progress_attempt(
            "tentativa 2\n",
            2,
            "2026-12-17T10:02:00.000Z",
            serde_json::json!({
                "total": 9, "completed": 1, "percent": 11,
                "current": {"name": "run env", "waiting": false},
                "last_completed": "pre-up artifacts", "failed": null, "done": false
            }),
        ),
        succeeded_progress_attempt(
            "feito\n",
            2,
            "2026-12-17T10:02:00.000Z",
            serde_json::json!({
                "total": 9, "completed": 9, "percent": 100,
                "current": null, "last_completed": "nginx healthy",
                "failed": null, "done": true
            }),
        ),
    ];
    let out = run_cli(bodies, false);
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(
        out.status.success(),
        "exit={:?} stderr={stderr}",
        out.status.code()
    );
    assert!(
        stderr.contains("[run 7] provision 4/9 44% · vpn healthy (aguardando, teto 600s)"),
        "tentativa 1 aparece: {stderr}"
    );
    assert!(
        stderr.contains("[run 7] provision 5/9 55% · nginx recreate"),
        "avanco da tentativa 1 aparece: {stderr}"
    );
    let retry_line = "[run 7] provision 0/9 0% · pre-up artifacts";
    assert!(
        stderr.contains(retry_line),
        "novo attempt recomeca em 0% com fase propria: {stderr}"
    );
    assert_eq!(
        stderr.matches(retry_line).count(),
        1,
        "linha do retry emitida uma vez: {stderr}"
    );
    let retry_position = stderr.find(retry_line).expect("retry pos");
    let old_position = stderr
        .find("[run 7] provision 5/9 55% · nginx recreate")
        .expect("old pos");
    assert!(
        old_position < retry_position,
        "retry vem depois da tentativa anterior: {stderr}"
    );
    let retry_slice_end = (retry_position + retry_line.len()).min(stderr.len());
    let retry_slice = &stderr[retry_position..retry_slice_end];
    assert!(
        !retry_slice.contains("nginx recreate") && !retry_slice.contains("55%"),
        "negativo: retry nao mantem fase/percentual antigos: {retry_slice}"
    );
    assert!(
        stderr.contains("[run 7] provision 1/9 11% · run env"),
        "tentativa 2 avanca do zero: {stderr}"
    );
    assert!(
        stderr.contains("[run 7] provision 9/9 100% · concluido (nginx healthy)"),
        "snapshot final da tentativa 2: {stderr}"
    );
    assert!(
        !stderr.contains('\u{1b}'),
        "pipe nao-TTY sem ANSI: {stderr:?}"
    );
}

#[test]
fn follow_tty_reports_structured_failed_substep_cause_and_last_completed() {
    let bodies = vec![
        r#"{"run_id": 7}"#.to_string(),
        running_progress(
            "aguardando\n",
            serde_json::json!({
                "total": 9, "completed": 4, "percent": 44,
                "current": {"name": "vpn healthy", "waiting": true, "timeout_secs": 600},
                "last_completed": "vpn up", "failed": null, "done": false
            }),
        ),
        failed_progress(
            "PROGRESS 4/9 legado\nfalhou token=test-token\n",
            "explodeu",
            serde_json::json!({
                "total": 9, "completed": 4, "percent": 44,
                "current": {"name": "vpn healthy", "waiting": true, "timeout_secs": 600},
                "last_completed": "vpn up",
                "failed": {
                    "substep": "vpn healthy",
                    "cause": "timeout de 600s aguardando health da vpn (token=test-token)"
                },
                "done": false
            }),
        ),
    ];
    let base = serve_sequence(bodies);
    let dir = tempfile::TempDir::new().expect("tempdir");
    std::fs::write(dir.path().join("nerv.json"), MANIFEST).expect("manifest");
    let bin = env!("CARGO_BIN_EXE_nervature-cli");
    let shell = format!(
        "{} --base-url {} --token test-token pipeline run anime-tracker",
        bin, base
    );
    let out = Command::new("script")
        .args(["-qec", &shell, "/dev/null"])
        .current_dir(dir.path())
        .env("NERV_PIPELINE_POLL_MS", "60")
        .env("TERM", "xterm-256color")
        .stdin(Stdio::null())
        .output()
        .expect("spawn cli under pty");
    let raw = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(out.status.code(), Some(1), "TTY falha sai !=0: raw={raw:?}");
    let text = strip_ansi(&raw);
    assert!(
        text.contains("substep \"vpn healthy\""),
        "TTY falha nomeia o substep: {text}"
    );
    assert!(
        text.contains("ultimo concluido: \"vpn up\""),
        "TTY falha preserva last_completed: {text}"
    );
    assert!(
        text.contains("timeout de 600s aguardando health da vpn"),
        "TTY falha inclui a causa nomeada: {text}"
    );
    assert!(
        text.contains("explodeu"),
        "TTY falha preserva o erro atual do step: {text}"
    );
    assert!(
        text.contains("o que fazer"),
        "TTY falha preserva o roteiro de recuperacao: {text}"
    );
    assert!(
        text.contains("***REDACTED***"),
        "TTY falha redige a causa: {text}"
    );
    assert!(
        !text.contains("test-token"),
        "token nao vaza na falha TTY: {text}"
    );
    assert!(
        !text.contains("concluido com sucesso") && !text.contains("100%"),
        "negativo: falha TTY nao renderiza sucesso/100%: {text}"
    );
}
