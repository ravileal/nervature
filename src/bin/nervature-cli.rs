//! CLI fino sobre a API do Nervature. Ver spec `docs/superpowers/specs/2026-12-08-cli-fino-design.md`.

use anyhow::Result;
use axum::http::HeaderValue;
use clap::{CommandFactory, Parser, Subcommand, ValueEnum};
use futures_util::{SinkExt, Stream, StreamExt};
use nervature::nrv_chat::{
    ack_frame, channel_endpoint, first_object, message_frame, parse_ack_line,
    parse_message as parse_chat_message, should_emit, url_encode,
};
use nervature::routes::{InputField, InputKind};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io::IsTerminal;
use std::time::Duration as StdDuration;
use tokio::net::TcpStream;
use tokio::time::{timeout, Duration, Instant};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

/// Renderiza o diff determinístico entre duas versões do arquivo de config.
fn render_diff(namespace: &str, before: &str, after: &str) -> Result<String> {
    let old = lines(before)?;
    let new = lines(after)?;
    let mut out = format!("# namespace: {namespace}\n");
    for (section, prefix) in [
        ("topics", "topic:"),
        ("activities", "activity:"),
        ("pipelines", "pipeline:"),
    ] {
        let removed: Vec<_> = old
            .iter()
            .filter(|line| line.starts_with(&prefix) && !new.contains(*line))
            .collect();
        let added: Vec<_> = new
            .iter()
            .filter(|line| line.starts_with(&prefix) && !old.contains(*line))
            .collect();
        if removed.is_empty() && added.is_empty() {
            continue;
        }
        out.push_str(&format!("## {section}\n"));
        for line in removed {
            out.push_str(&format!("- {line}\n"));
        }
        for line in added {
            out.push_str(&format!("+ {line}\n"));
        }
    }
    Ok(redact_text(&out))
}

/// Converte um arquivo de config em linhas estáveis e ordenadas por seção.
fn lines(text: &str) -> Result<BTreeSet<String>> {
    if text.trim().is_empty() {
        return Ok(BTreeSet::new());
    }
    let cfg = nervature::repo_config::parse(text)?;
    let value = serde_json::to_value(cfg)?;
    let mut out = BTreeSet::new();
    if let Some(topics) = value.get("topics").and_then(|v| v.as_object()) {
        for name in topics.keys() {
            out.insert(format!("topic:{name}"));
        }
    }
    for section in ["activities", "pipelines"] {
        if let Some(items) = value.get(section).and_then(|v| v.as_array()) {
            for (index, item) in items.iter().enumerate() {
                let name = item
                    .get("name")
                    .or_else(|| item.get("id"))
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("#{index}"));
                out.insert(format!("{section}:{name}"));
            }
        }
    }
    Ok(out)
}

/// Erro de CLI com código de saída explícito (0 ok, 1 geral, 2 uso, 3 config inválida, 4 rede).
#[derive(Debug)]
struct CliError {
    code: i32,
    message: String,
}

fn config_error(message: String) -> CliError {
    CliError { code: 3, message }
}

/// One declared run input, answered interactively. The fake keeps the prompt path deterministic
/// in tests; the real impl is the only place that touches `cliclack`.
trait Prompter {
    fn text(&mut self, field: &InputField) -> Result<String, CliError>;
    fn select(&mut self, field: &InputField) -> Result<String, CliError>;
    fn confirm(&mut self, field: &InputField) -> Result<bool, CliError>;
    fn secret(&mut self, field: &InputField) -> Result<String, CliError>;
}

fn prompt_error(err: std::io::Error) -> CliError {
    config_error(format!("prompt failed: {err}"))
}

/// Prompt text: the label plus the manifest `help`, when declared.
fn prompt_label(field: &InputField) -> String {
    match field
        .help
        .as_deref()
        .map(str::trim)
        .filter(|help| !help.is_empty())
    {
        Some(help) => format!("{} [{help}]", field.label),
        None => field.label.clone(),
    }
}

struct CliclackPrompter;

impl Prompter for CliclackPrompter {
    fn text(&mut self, field: &InputField) -> Result<String, CliError> {
        let mut prompt = cliclack::input(prompt_label(field)).required(field.required);
        if let Some(default) = field.default.as_deref() {
            prompt = prompt.default_input(default);
        }
        prompt.interact().map_err(prompt_error)
    }

    fn select(&mut self, field: &InputField) -> Result<String, CliError> {
        // Items carry (value, label, hint): the prompt shows labels, interact returns the
        // chosen value, and the initial value resolves the declared default by value.
        let items: Vec<(String, String, String)> = field
            .options
            .iter()
            .map(|option| {
                (
                    option.value().to_string(),
                    option.display_label().to_string(),
                    String::new(),
                )
            })
            .collect();
        let mut prompt = cliclack::select(prompt_label(field)).items(&items);
        if let Some(default) = field.default.as_deref() {
            prompt = prompt.initial_value(default.to_string());
        }
        prompt.interact().map_err(prompt_error)
    }

    fn confirm(&mut self, field: &InputField) -> Result<bool, CliError> {
        let mut prompt = cliclack::confirm(prompt_label(field))
            .initial_value(field.default.as_deref() == Some("true"));
        prompt.interact().map_err(prompt_error)
    }

    fn secret(&mut self, field: &InputField) -> Result<String, CliError> {
        let mut prompt = cliclack::password(prompt_label(field));
        if !field.required {
            prompt = prompt.allow_empty();
        }
        prompt.interact().map_err(prompt_error)
    }
}

#[cfg(test)]
enum FakeAnswer {
    Text(String),
    Select(String),
    Confirm(bool),
    Secret(String),
}

/// Deterministic `Prompter` for tests: answers are consumed in order and the asked fields are
/// recorded so tests can prove that a supplied value never reached the prompt.
#[cfg(test)]
struct FakePrompter {
    answers: std::collections::VecDeque<FakeAnswer>,
    asked: Vec<String>,
}

#[cfg(test)]
impl FakePrompter {
    fn new(answers: Vec<FakeAnswer>) -> Self {
        Self {
            answers: answers.into(),
            asked: Vec::new(),
        }
    }

    fn next(&mut self, field: &InputField) -> FakeAnswer {
        self.asked.push(field.name.clone());
        self.answers
            .pop_front()
            .unwrap_or_else(|| panic!("prompt inesperado para {}", field.name))
    }
}

#[cfg(test)]
impl Prompter for FakePrompter {
    fn text(&mut self, field: &InputField) -> Result<String, CliError> {
        match self.next(field) {
            FakeAnswer::Text(value) => Ok(value),
            _ => panic!("resposta de texto esperada para {}", field.name),
        }
    }

    fn select(&mut self, field: &InputField) -> Result<String, CliError> {
        match self.next(field) {
            FakeAnswer::Select(value) => Ok(value),
            _ => panic!("resposta de select esperada para {}", field.name),
        }
    }

    fn confirm(&mut self, field: &InputField) -> Result<bool, CliError> {
        match self.next(field) {
            FakeAnswer::Confirm(value) => Ok(value),
            _ => panic!("resposta de confirm esperada para {}", field.name),
        }
    }

    fn secret(&mut self, field: &InputField) -> Result<String, CliError> {
        match self.next(field) {
            FakeAnswer::Secret(value) => Ok(value),
            _ => panic!("resposta de secret esperada para {}", field.name),
        }
    }
}

/// Default-value token resolved by the CLI (never by the hub or the prompter impls) to the
/// process working directory at resolution time.
const CWD_DEFAULT_TOKEN: &str = "$cwd";

/// Pure core of the token resolution: `$cwd` becomes `cwd`; any other default passes through.
fn resolve_default_with_cwd(default: Option<&str>, cwd: &std::path::Path) -> Option<String> {
    match default {
        Some(CWD_DEFAULT_TOKEN) => Some(cwd.to_string_lossy().into_owned()),
        Some(other) => Some(other.to_string()),
        None => None,
    }
}

/// The effective default of `field` with `$cwd` resolved against the process cwd.
fn effective_default(field: &InputField) -> Result<Option<String>, CliError> {
    match field.default.as_deref() {
        Some(CWD_DEFAULT_TOKEN) => {
            let cwd = std::env::current_dir().map_err(|err| {
                config_error(format!(
                    "cannot resolve $cwd default for {:?}: {err}",
                    field.name
                ))
            })?;
            Ok(resolve_default_with_cwd(field.default.as_deref(), &cwd))
        }
        other => Ok(other.map(|s| s.to_string())),
    }
}

/// Answers one declared field through the injected prompter, with the effective default
/// (token resolved) — every prompter impl therefore stays token-agnostic.
fn prompt_input(field: &InputField, prompter: &mut dyn Prompter) -> Result<String, CliError> {
    let mut effective = field.clone();
    effective.default = effective_default(field)?;
    let field = &effective;
    match field.kind {
        InputKind::Text => prompter.text(field),
        InputKind::Select => prompter.select(field),
        InputKind::Confirm => prompter.confirm(field).map(|flag| flag.to_string()),
        InputKind::Secret => prompter.secret(field),
    }
}

/// CLI-side validation of a resolved value. Messages name the field and never echo the value.
fn validate_input_value(field: &InputField, value: &str) -> Result<(), CliError> {
    if field.required && value.trim().is_empty() {
        return Err(config_error(format!("input {:?} is required", field.name)));
    }
    match field.kind {
        InputKind::Select if !field.allows_option_value(value) => Err(config_error(format!(
            "input {:?} must be one of the declared options",
            field.name
        ))),
        InputKind::Confirm if !matches!(value, "true" | "false") => Err(config_error(format!(
            "input {:?} must be \"true\" or \"false\"",
            field.name
        ))),
        _ => Ok(()),
    }
}

/// Canonical resolution of the declared inputs: `--input` > `--values` > `NERVATURE_INPUT_<NAME>`
/// > prompt (TTY only) > manifest default. The CLI applies the default before the POST so a
/// `required` field with a default never depends on the hub's `missing_input` rule.
fn resolve_pipeline_inputs(
    pipeline: &nervature::routes::PipelineConfig,
    cli: &BTreeMap<String, String>,
    values: &BTreeMap<String, String>,
    env: &dyn Fn(&str) -> Option<String>,
    tty: bool,
    prompter: &mut dyn Prompter,
) -> Result<BTreeMap<String, String>, CliError> {
    let declared = |name: &str| pipeline.inputs.iter().any(|field| field.name == name);
    if let Some(name) = cli
        .keys()
        .chain(values.keys())
        .find(|name| !declared(name.as_str()))
    {
        return Err(config_error(format!(
            "input {name:?} is not declared by pipeline {:?}",
            pipeline.slug
        )));
    }
    if let Some(name) = cli.keys().chain(values.keys()).find(|name| {
        pipeline
            .inputs
            .iter()
            .any(|field| field.name == name.as_str() && field.kind == InputKind::Secret)
    }) {
        return Err(config_error(format!(
            "input {name:?} is a secret: pass it via NERVATURE_INPUT_{name} or the TTY prompt, never --input/--values"
        )));
    }

    let mut resolved = BTreeMap::new();
    for field in &pipeline.inputs {
        let supplied = cli
            .get(&field.name)
            .cloned()
            .or_else(|| values.get(&field.name).cloned())
            .or_else(|| env(&field.name));
        // Conditional field (`when`): not supplied and the referenced earlier input did not
        // resolve to the expected value — skip without prompting and without required errors.
        // An explicitly supplied value always wins and is kept.
        if supplied.is_none() && !nervature::routes::input_condition_met(field, &resolved) {
            continue;
        }
        let value = match supplied {
            Some(value) => value,
            None if tty && !field.hidden => prompt_input(field, prompter)?,
            None => match effective_default(field)? {
                Some(default) => default,
                None if field.required => {
                    return Err(config_error(format!(
                        "input {:?} is required; pass --input {}=<value>, --values <file> or set NERVATURE_INPUT_{} (no TTY to prompt)",
                        field.name, field.name, field.name
                    )))
                }
                None => continue,
            },
        };
        validate_input_value(field, &value)?;
        // An empty answer to an optional field means "not supplied": the non-TTY path already
        // omits it, and the hub would store an empty string otherwise.
        if !field.required && value.trim().is_empty() {
            continue;
        }
        resolved.insert(field.name.clone(), value);
    }
    Ok(resolved)
}

/// Resolve the run's environment selection: the `--environment` flag
/// wins; without it, a TTY prompts a select when the pipeline declares
/// environments in the manifest (`environments` keys). If a
/// `default_environment` is declared by the pipeline and no flag is
/// provided, it is used automatically when no TTY is available (or as
/// the preselected default in the interactive prompt). No declaration
/// and no flag keeps the historical body byte-identical (`None`). A
/// flag naming an undeclared environment — or used where the pipeline
/// declares none (or is not declared at all) — is a named config error
/// before anything is sent. The selected name travels as
/// `input.environment`, which the hub already understands; the
/// destination itself is resolved by the engine from the provision
/// manifest, never from `nerv.json`.
// This is the corrected resolve_pipeline_environment function
// Replace the function in src/bin/nervature-cli.rs

fn resolve_pipeline_environment(
    pipeline: Option<&nervature::routes::PipelineConfig>,
    slug: &str,
    flag: Option<String>,
    tty: bool,
    prompter: &mut dyn Prompter,
) -> Result<Option<String>, CliError> {
    let declared: Vec<String> = pipeline
        .map(|pipeline| pipeline.environments.keys().cloned().collect())
        .unwrap_or_default();
    let default_env = pipeline
        .and_then(|pipeline| pipeline.default_environment.clone());
    if let Some(raw) = flag {
        let name = raw.trim().to_string();
        if pipeline.is_none() {
            return Err(config_error(format!(
                "pipeline {slug:?} is not declared by the manifest; --environment requires a declared pipeline"
            )));
        }
        if declared.is_empty() {
            return Err(config_error(format!(
                "pipeline {slug:?} declares no environments; --environment {name:?} has nothing to select"
            )));
        }
        if !declared.iter().any(|candidate| candidate == &name) {
            return Err(config_error(format!(
                "environment {name:?} is not declared by pipeline {slug:?} (declared: {})",
                declared.join(", ")
            )));
        }
        return Ok(Some(name));
    }
    // No flag: if default_environment is declared and no TTY, use it automatically
    // If TTY, fall through to prompt with default as preselected
    if let Some(ref default_env) = default_env {
        if !declared.iter().any(|candidate| candidate == default_env) {
            return Err(config_error(format!(
                "default_environment {default_env:?} is not declared by pipeline {slug:?} (declared: {})",
                declared.join(", ")
            )));
        }
        if !tty {
            return Ok(Some(default_env.clone()));
        }
        // TTY: fall through to prompt with default_env as preselected
    }
    if declared.is_empty() || !tty {
        return Ok(None);
    }
    // Prompt select (wizard); the manifest default is preselected
    // when declared so an absent-minded enter never targets production.
    let default = default_env.unwrap_or_else(|| declared[0].clone());
    let field = InputField {
        name: "environment".to_string(),
        label: "Environment".to_string(),
        kind: InputKind::Select,
        required: true,
        default: Some(default),
        options: declared
            .iter()
            .map(|name| nervature::routes::SelectOption::Legacy(name.clone()))
            .collect(),
        help: Some("Deployment environment declared by the manifest".to_string()),
        when: None,
        hidden: false,
    };
    let value = prompter.select(&field)?;
    if !declared.iter().any(|candidate| candidate == &value) {
        return Err(config_error(format!(
            "environment {value:?} is not declared by pipeline {slug:?} (declared: {})",
            declared.join(", ")
        )));
    }
    Ok(Some(value))
}


/// Parses repeated `--input NAME=VALUE` flags. Values are not echoed in errors.
fn parse_input_flags(raw: &[String]) -> Result<BTreeMap<String, String>, CliError> {
    let mut inputs = BTreeMap::new();
    for item in raw {
        let Some((name, value)) = item.split_once('=') else {
            return Err(config_error(
                "--input expects NAME=VALUE (a value without '=' is refused)".to_string(),
            ));
        };
        if name.is_empty() {
            return Err(config_error(
                "--input expects a non-empty NAME before '='".to_string(),
            ));
        }
        inputs.insert(name.to_string(), value.to_string());
    }
    Ok(inputs)
}

/// Reads the plain `--values` JSON (`{NAME: value}`); strings and booleans are accepted.
fn load_values_file(path: &str) -> Result<BTreeMap<String, String>, CliError> {
    let text = std::fs::read_to_string(path)
        .map_err(|_| config_error(format!("cannot read --values file {path:?}")))?;
    let value: serde_json::Value = serde_json::from_str(&text)
        .map_err(|err| config_error(format!("invalid --values JSON: {err}")))?;
    let Some(map) = value.as_object() else {
        return Err(config_error(
            "--values must be a JSON object {NAME: value}".to_string(),
        ));
    };
    let mut values = BTreeMap::new();
    for (name, value) in map {
        let text = match value {
            serde_json::Value::String(text) => text.clone(),
            serde_json::Value::Bool(flag) => flag.to_string(),
            _ => {
                return Err(config_error(format!(
                    "--values field {name:?} must be a string or boolean"
                )))
            }
        };
        values.insert(name.clone(), text);
    }
    Ok(values)
}

/// Reads `NERVATURE_INPUT_<NAME>` for a declared field.
fn env_input(name: &str) -> Option<String> {
    std::env::var(format!("NERVATURE_INPUT_{name}")).ok()
}

/// Validação local: não existe `/config/validate`, nada é enviado ao hub.
/// O namespace alvo é passado por `--namespace`; falha vem antes de qualquer diff.
fn validate_text(text: &str, namespace: &str) -> Result<(), CliError> {
    // O parse já prefixa com "invalid config:"; não duplicar.
    let cfg = nervature::repo_config::parse(text).map_err(|err| CliError {
        code: 3,
        message: err.to_string(),
    })?;
    nervature::repo_config::validate(&cfg, namespace).map_err(|err| CliError {
        code: 3,
        message: format!("invalid config: {err}"),
    })?;
    Ok(())
}

/// Base padrão é o hub host; nunca 8095 (porta do binário hub).
fn default_base_url() -> String {
    "http://127.0.0.1:8097".to_string()
}

/// Corpo enviado a /config/plan e /config/apply. Plan usa dry_run=true; prune é sempre false.
fn config_body(namespace: &str, config: &str, dry_run: bool) -> serde_json::Value {
    serde_json::json!({
        "namespace": namespace,
        "config": config,
        "dry_run": dry_run,
        "prune": false,
    })
}

/// 512 KiB: same ceiling as `repo_config`; larger sources are refused before parsing.
const MANIFEST_MAX_BYTES: usize = 512 * 1024;

/// Fetches a remote manifest: HTTPS (validated by `parse_nerv_source`), 30s timeout, no redirects
/// (a redirect could leave the pinned host) and a 512 KiB cap. Network/HTTP failures are exit 4.
async fn fetch_manifest(url: &str) -> Result<String, CliError> {
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|err| CliError {
            code: 4,
            message: format!("network error: {err}"),
        })?;
    let response = client.get(url).send().await.map_err(|err| CliError {
        code: 4,
        message: format!("network error: {err}"),
    })?;
    let status = response.status();
    if !status.is_success() {
        return Err(CliError {
            code: 4,
            message: format!("source fetch failed: HTTP {status}"),
        });
    }
    if let Some(len) = response.content_length() {
        if len > MANIFEST_MAX_BYTES as u64 {
            return Err(CliError {
                code: 4,
                message: format!("source too large ({len} bytes > {MANIFEST_MAX_BYTES} limit)"),
            });
        }
    }
    // Stream the body with the cap applied per chunk: a chunked response without a
    // `content-length` cannot allocate past the limit before being refused.
    let mut stream = response.bytes_stream();
    let mut bytes: Vec<u8> = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|err| CliError {
            code: 4,
            message: format!("network error: {err}"),
        })?;
        if bytes.len() + chunk.len() > MANIFEST_MAX_BYTES {
            return Err(CliError {
                code: 4,
                message: format!("source too large (> {MANIFEST_MAX_BYTES} bytes limit)"),
            });
        }
        bytes.extend_from_slice(&chunk);
    }
    String::from_utf8(bytes).map_err(|_| CliError {
        code: 4,
        message: "source is not valid UTF-8".to_string(),
    })
}

/// Picks the pipeline slug: the explicit one, or the single one declared in the manifest.
fn resolve_pipeline_slug(
    cfg: &nervature::repo_config::RepoConfigFile,
    slug: Option<String>,
) -> Result<String, CliError> {
    if let Some(slug) = slug {
        return Ok(slug);
    }
    let slugs: Vec<&str> = cfg.pipelines.iter().map(|p| p.slug.as_str()).collect();
    match slugs.as_slice() {
        [only] => Ok((*only).to_string()),
        [] => Err(CliError {
            code: 3,
            message: "manifest declares no pipeline; pass a slug".to_string(),
        }),
        _ => Err(CliError {
            code: 3,
            message: format!(
                "manifest declares multiple pipelines ({}); pass a slug",
                slugs.join(", ")
            ),
        }),
    }
}

/// Builds the `POST /nerv/run` body: local mode sends no `source`/`name` (nothing to pin), remote
/// mode sends the canonical source and the name (default: the slug). Declared inputs are
/// normalized under `input.inputs`; a pipeline without inputs keeps the exact old body.
fn nerv_run_body(
    cfg: &nervature::repo_config::RepoConfigFile,
    text: &str,
    slug: &str,
    source: Option<&nervature::routes::NervSourceSpec>,
    name: Option<String>,
    inputs: &BTreeMap<String, String>,
    environment: Option<&str>,
) -> Result<serde_json::Value, CliError> {
    let mut body = serde_json::json!({
        "namespace": cfg.namespace,
        "config": text,
        "pipeline": slug,
    });
    // `input.environment` rides beside `input.inputs`; with neither, the
    // body stays exactly the historical one (no `input` key at all).
    if !inputs.is_empty() || environment.is_some() {
        let mut input = serde_json::Map::new();
        if let Some(environment) = environment {
            input.insert(
                "environment".to_string(),
                serde_json::Value::String(environment.to_string()),
            );
        }
        if !inputs.is_empty() {
            input.insert("inputs".to_string(), serde_json::json!(inputs));
        }
        body["input"] = serde_json::Value::Object(input);
    }
    match source {
        Some(spec) => {
            body["source"] = serde_json::Value::String(spec.canonical_url.clone());
            body["name"] = serde_json::Value::String(name.unwrap_or_else(|| slug.to_string()));
        }
        None => {
            if name.is_some() {
                // A name without a source is meaningless to the hub (it persists source pins only).
                return Err(CliError {
                    code: 3,
                    message: "--name requires --from".to_string(),
                });
            }
        }
    }
    Ok(body)
}

/// Orçamento da espera pelo hub em `pipeline run`: constante interna, sem flag nova.
const HUB_HEALTH_BUDGET: Duration = Duration::from_secs(30);
/// Intervalo entre sondas de saúde enquanto o hub está subindo.
const HUB_HEALTH_INTERVAL: Duration = Duration::from_millis(250);
/// Timeout curto por tentativa: uma sonda nunca segura a espera inteira.
const HUB_HEALTH_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(2);

/// Detalha a cadeia de causas de um erro: o `Display` do reqwest para no
/// nível superior ("error sending request...") e esconderia a causa real
/// (ex.: "Connection refused") que o erro código 4 precisa nomear.
fn health_error_detail(err: &dyn std::error::Error) -> String {
    let mut detail = err.to_string();
    let mut source = err.source();
    while let Some(cause) = source {
        detail.push_str(": ");
        detail.push_str(&cause.to_string());
        source = cause.source();
    }
    detail
}

/// Espera o hub ficar pronto sondando `GET {base}/health` sem token: conexão
/// recusada, timeout por tentativa e resposta não-2xx são transitórios e são
/// repetidos até `budget` estourar; um 2xx na primeira sonda retorna já.
/// Estourado o orçamento, o erro (código 4) nomeia base, orçamento e último
/// erro — a sonda nunca envia token, então nada dele pode vazar aqui.
async fn wait_for_hub_health(
    base_url: &str,
    budget: Duration,
    interval: Duration,
) -> Result<(), CliError> {
    let url = format!("{}/health", base_url.trim_end_matches('/'));
    let client = reqwest::Client::builder()
        .timeout(HUB_HEALTH_ATTEMPT_TIMEOUT)
        .build()
        .map_err(|err| CliError {
            code: 4,
            message: format!(
                "hub health check failed for {base_url} after {budget:?}: {}",
                health_error_detail(&err)
            ),
        })?;
    let deadline = Instant::now() + budget;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let attempt_timeout = remaining.min(HUB_HEALTH_ATTEMPT_TIMEOUT);
        let failure = match timeout(attempt_timeout, client.get(&url).send()).await {
            Ok(Ok(response)) => {
                let status = response.status();
                if status.is_success() {
                    return Ok(());
                }
                format!("HTTP {status}")
            }
            Ok(Err(err)) => health_error_detail(&err),
            Err(_) => format!("timeout after {attempt_timeout:?}"),
        };
        let now = Instant::now();
        if now >= deadline {
            return Err(CliError {
                code: 4,
                message: format!(
                    "hub health check failed for {base_url} after {budget:?}: {failure}"
                ),
            });
        }
        let sleep_for = interval.min(deadline.saturating_duration_since(now));
        tokio::time::sleep(sleep_for).await;
    }
}

/// Token inicial do `pipeline run`: presente (flag/env/arquivo ja resolveram)
/// volta na hora, sem sonda nem re-resolucao; ausente, espera o hub ficar
/// pronto via `wait_for_hub_health` e resolve de novo — num oneshot recem-subido
/// o arquivo `mesh-token` so existe depois que o hub provisiona no boot.
async fn resolve_token_after_hub_ready<F>(
    initial: Option<String>,
    base_url: &str,
    budget: Duration,
    interval: Duration,
    resolve_again: F,
) -> Result<Option<String>, CliError>
where
    F: FnOnce() -> Option<String>,
{
    if let Some(token) = initial.filter(|token| !token.trim().is_empty()) {
        return Ok(Some(token));
    }
    // Token file (and its late generation during hub boot) only applies to a
    // loopback hub; a non-loopback URL without a flag/env token fails fast
    // with the token-required error instead of waiting for a health that
    // cannot supply one.
    if !is_loopback_base_url(base_url) {
        return Ok(None);
    }
    wait_for_hub_health(base_url, budget, interval).await?;
    Ok(resolve_again())
}

/// `nrv pipeline run`: reads `./nerv.json` (or `--from`), validates it locally with the library,
/// sends `POST /nerv/run` and prints the `{run_id}` contract.
///
/// Local mode sends no `source`/`name`: the hub persists only sources it can pin (HTTPS + allowlist).
async fn pipeline_run(
    base: &str,
    token: Option<&str>,
    slug: Option<String>,
    from: Option<String>,
    name: Option<String>,
    input_flags: Vec<String>,
    values_file: Option<String>,
    environment: Option<String>,
    detach: bool,
    compact: bool,
) -> Result<(), CliError> {
    let Some(secret) = token.map(str::trim).filter(|token| !token.is_empty()) else {
        return Err(CliError {
            code: 3,
            message: "mesh token required (--token or NERVATURE_TOKEN); nothing was sent"
                .to_string(),
        });
    };

    let mut source = None;
    let text = match from {
        Some(raw) => {
            let spec = nervature::routes::parse_nerv_source(&raw).map_err(|err| CliError {
                code: 3,
                message: format!("invalid --from: {err}"),
            })?;
            let text = fetch_manifest(&spec.canonical_url).await?;
            source = Some(spec);
            text
        }
        None => std::fs::read_to_string("nerv.json").map_err(|_| CliError {
            code: 3,
            message: "nerv.json not found; use --from <source>".to_string(),
        })?,
    };

    let cfg = nervature::repo_config::parse(&text).map_err(|err| CliError {
        code: 3,
        message: format!("invalid manifest: {err}"),
    })?;
    nervature::repo_config::validate(&cfg, &cfg.namespace).map_err(|err| CliError {
        code: 3,
        message: format!("invalid manifest: {err}"),
    })?;
    let slug = resolve_pipeline_slug(&cfg, slug)?;

    let cli_inputs = parse_input_flags(&input_flags)?;
    let file_inputs = match values_file.as_deref() {
        Some(path) => load_values_file(path)?,
        None => BTreeMap::new(),
    };
    let declared_pipeline = cfg.pipelines.iter().find(|pipeline| pipeline.slug == slug);
    let tty = std::io::stdin().is_terminal();
    let mut prompter = CliclackPrompter;
    let selected_environment =
        resolve_pipeline_environment(declared_pipeline, &slug, environment, tty, &mut prompter)?;
    let mut secret_names: Vec<String> = Vec::new();
    let inputs = match declared_pipeline {
        Some(pipeline) => {
            secret_names = pipeline
                .inputs
                .iter()
                .filter(|field| field.kind == InputKind::Secret)
                .map(|field| field.name.clone())
                .collect();
            resolve_pipeline_inputs(
                pipeline,
                &cli_inputs,
                &file_inputs,
                &env_input,
                tty,
                &mut prompter,
            )?
        }
        // A manifest may pin the run slug without declaring it; the hub rejects that run. Keep
        // the old behavior unless the caller supplied values for undeclared fields.
        None if cli_inputs.is_empty() && file_inputs.is_empty() => BTreeMap::new(),
        None => {
            return Err(config_error(format!(
                "pipeline {slug:?} is not declared by the manifest"
            )))
        }
    };

    let body = nerv_run_body(
        &cfg,
        &text,
        &slug,
        source.as_ref(),
        name,
        &inputs,
        selected_environment.as_deref(),
    )?;

    wait_for_hub_health(base, HUB_HEALTH_BUDGET, HUB_HEALTH_INTERVAL).await?;

    let value = request_json(base, "/nerv/run", Some(body), Some(secret)).await?;
    if value.get("run_id").and_then(|v| v.as_i64()).is_none() {
        return Err(CliError {
            code: 1,
            message: "protocol error: response has no run_id".to_string(),
        });
    }
    if detach {
        print_json(&value, compact);
        return Ok(());
    }
    // Only secret-kind input values must never come back in an error
    // message; ordinary inputs (paths, domains, ports in output) stay
    // visible so addresses and progress remain readable.
    let redactions: Vec<String> = inputs
        .iter()
        .filter(|(name, _)| secret_names.contains(name))
        .map(|(_, value)| value.clone())
        .collect();
    follow_run(base, secret, &value, &redactions, compact).await
}

// ---------------------------------------------------------------------------------------------
// Fila CI/CD (spec/50): `pipeline queue|cancel|events|subscriptions|subscribe|unsubscribe`.
//
// Superfície consome a API HTTP do hub (fonte única); nada de lógica de fila/locks/eventos
// aqui. Token só no header `x-mesh-token`; segredo de inscrição só do `--secret-file` e só
// no corpo POST — nunca em argv, URL, log ou saída.
// ---------------------------------------------------------------------------------------------

/// Campo de texto não vazio de um objeto JSON; ausente/nulo/vazio vira `None`.
fn json_str<'a>(obj: &'a serde_json::Map<String, serde_json::Value>, key: &str) -> Option<&'a str> {
    obj.get(key)
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty())
}

/// `nrv pipeline queue`: consulta `GET /pipeline-queue` e imprime pipelines/runs/locks.
async fn pipeline_queue(
    base: &str,
    token: Option<&str>,
    compact: bool,
) -> Result<(), CliError> {
    let value = request_json(base, "/pipeline-queue", None, token).await?;
    if compact {
        print_json(&value, true);
        return Ok(());
    }
    println!("{}", queue_report(&value)?);
    Ok(())
}

/// Relatório legível da fila: pipelines com service/stack/locks/depends_on, runs não
/// terminais com status/bloqueador/commit e locks com holder/expiração. Fila limpa vira
/// apenas as três linhas de contagem zero (negativa: nenhum detalhe de bloqueio).
fn queue_report(value: &serde_json::Value) -> Result<String, CliError> {
    let obj = value
        .as_object()
        .ok_or_else(|| protocol_error("protocolo inválido: /pipeline-queue sem objeto"))?;
    let pipelines = obj
        .get("pipelines")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| protocol_error("protocolo inválido: /pipeline-queue sem pipelines"))?;
    let runs = obj
        .get("runs")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| protocol_error("protocolo inválido: /pipeline-queue sem runs"))?;
    let locks = obj
        .get("locks")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| protocol_error("protocolo inválido: /pipeline-queue sem locks"))?;

    let mut lines = vec![format!("pipelines: {}", pipelines.len())];
    for pipeline in pipelines {
        let pipeline = pipeline.as_object().ok_or_else(|| {
            protocol_error("protocolo inválido: pipeline não é objeto")
        })?;
        let slug = json_str(pipeline, "slug").unwrap_or("-");
        let service = json_str(pipeline, "service").unwrap_or("-");
        let stack = json_str(pipeline, "stack").unwrap_or("-");
        let locks = pipeline
            .get("locks")
            .and_then(serde_json::Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(serde_json::Value::as_str)
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .filter(|joined| !joined.is_empty())
            .unwrap_or_else(|| "-".to_string());
        let depends_on = pipeline
            .get("depends_on")
            .and_then(serde_json::Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| {
                        item.get("pipeline")
                            .and_then(serde_json::Value::as_str)
                            .map(str::trim)
                            .filter(|text| !text.is_empty())
                    })
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .filter(|joined| !joined.is_empty())
            .unwrap_or_else(|| "-".to_string());
        lines.push(format!(
            "- {slug} service={service} stack={stack} locks={locks} depends_on={depends_on}"
        ));
    }

    lines.push(format!("runs: {}", runs.len()));
    for run in runs {
        let run =
            run.as_object()
                .ok_or_else(|| protocol_error("protocolo inválido: run não é objeto"))?;
        let id = run
            .get("id")
            .and_then(serde_json::Value::as_i64)
            .map(|id| format!("#{id}"))
            .unwrap_or_else(|| "#?".to_string());
        let pipeline = json_str(run, "pipeline").unwrap_or("-");
        let status = json_str(run, "status").unwrap_or("-");
        let commit = json_str(run, "commit").unwrap_or("-");
        let environment = json_str(run, "environment").unwrap_or("-");
        let blocked = json_str(run, "waiting_reason").unwrap_or("-");
        lines.push(format!(
            "- {id} {pipeline} {status} commit={commit} environment={environment} blocked={blocked}"
        ));
    }

    lines.push(format!("locks: {}", locks.len()));
    for lock in locks {
        let lock =
            lock.as_object()
                .ok_or_else(|| protocol_error("protocolo inválido: lock não é objeto"))?;
        let resource = json_str(lock, "resource").unwrap_or("-");
        let pipeline = json_str(lock, "pipeline").unwrap_or("-");
        let expires_at = json_str(lock, "expires_at").unwrap_or("-");
        let renewed_at = json_str(lock, "renewed_at").unwrap_or("-");
        match lock.get("run_id").and_then(serde_json::Value::as_i64) {
            Some(run_id) => lines.push(format!(
                "- {resource} holder=run {run_id} ({pipeline}) expires_at={expires_at} renewed_at={renewed_at}"
            )),
            None => lines.push(format!("- {resource} expires_at={expires_at}")),
        }
    }

    Ok(lines.join("\n"))
}

/// `nrv pipeline cancel <run_id>`: `POST /pipeline-runs/{id}/cancel`. 404/409 seguem o
/// padrão de erro HTTP do CLI (código 4, mensagem com status + código do hub, sem segredo).
async fn pipeline_cancel(
    base: &str,
    token: Option<&str>,
    run_id: u64,
    compact: bool,
) -> Result<(), CliError> {
    let secret = require_token(token)?;
    if run_id == 0 {
        return Err(config_error("run_id must be >= 1".to_string()));
    }
    let path = format!("/pipeline-runs/{run_id}/cancel");
    let (status, text) = request_raw(base, &path, Some(serde_json::json!({})), Some(secret)).await?;
    if !status.is_success() {
        return Err(CliError {
            code: 4,
            message: http_error_message(status, &text, Some(secret)),
        });
    }
    let value: serde_json::Value = serde_json::from_str(&text).map_err(|err| CliError {
        code: 1,
        message: format!("invalid JSON response: {err}"),
    })?;
    if compact {
        print_json(&value, true);
    } else {
        println!("{}", cancel_report(&value)?);
    }
    Ok(())
}

fn cancel_report(value: &serde_json::Value) -> Result<String, CliError> {
    let obj = value
        .as_object()
        .ok_or_else(|| protocol_error("protocolo inválido: resposta sem objeto"))?;
    let run_id = obj
        .get("run_id")
        .and_then(serde_json::Value::as_i64)
        .map(|run_id| run_id.to_string())
        .unwrap_or_else(|| "?".to_string());
    let status = json_str(obj, "status").unwrap_or("-");
    let cancel_requested = obj
        .get("cancel_requested")
        .and_then(serde_json::Value::as_bool)
        .map(|flag| flag.to_string())
        .unwrap_or_else(|| "-".to_string());
    Ok(format!(
        "run {run_id} status={status} cancel_requested={cancel_requested}"
    ))
}

/// Argumentos de `nrv pipeline events` (um struct para manter a assinatura curta).
struct PipelineEventsArgs {
    since: Option<i64>,
    limit: Option<i64>,
    pipeline: Option<String>,
    service: Option<String>,
    stack: Option<String>,
    environment: Option<String>,
    run_id: Option<i64>,
    status: Option<String>,
    r#type: Option<String>,
    stage: Option<String>,
}

/// `nrv pipeline events`: consulta `GET /pipeline-events` com `--since`/filtros e imprime
/// um evento por linha + a paginação (`next_since`/`has_more`).
async fn pipeline_events(
    base: &str,
    token: Option<&str>,
    args: &PipelineEventsArgs,
    compact: bool,
) -> Result<(), CliError> {
    let path = pipeline_events_path(args)?;
    let value = request_json(base, &path, None, token).await?;
    if compact {
        print_json(&value, true);
        return Ok(());
    }
    println!("{}", events_report(&value)?);
    Ok(())
}

/// Caminho com query de `GET /pipeline-events`: ordem fixa dos parâmetros (determinística),
/// apenas flags presentes; valores percent-encoded. Ranges inválidos falham localmente
/// (código 3) sem tocar o hub.
fn pipeline_events_path(args: &PipelineEventsArgs) -> Result<String, CliError> {
    if let Some(since) = args.since {
        if since < 0 {
            return Err(config_error(format!("--since must be >= 0 (got {since})")));
        }
    }
    if let Some(limit) = args.limit {
        if limit < 1 {
            return Err(config_error(format!("--limit must be >= 1 (got {limit})")));
        }
    }
    if let Some(run_id) = args.run_id {
        if run_id < 1 {
            return Err(config_error(format!("--run-id must be >= 1 (got {run_id})")));
        }
    }
    let mut params: Vec<String> = Vec::new();
    if let Some(since) = args.since {
        params.push(format!("since={since}"));
    }
    if let Some(limit) = args.limit {
        params.push(format!("limit={limit}"));
    }
    for (name, value) in [
        ("pipeline", args.pipeline.as_deref()),
        ("service", args.service.as_deref()),
        ("stack", args.stack.as_deref()),
        ("environment", args.environment.as_deref()),
    ] {
        if let Some(value) = value {
            params.push(format!("{name}={}", url_encode(value)));
        }
    }
    if let Some(run_id) = args.run_id {
        params.push(format!("run_id={run_id}"));
    }
    for (name, value) in [
        ("status", args.status.as_deref()),
        ("type", args.r#type.as_deref()),
        ("stage", args.stage.as_deref()),
    ] {
        if let Some(value) = value {
            params.push(format!("{name}={}", url_encode(value)));
        }
    }
    if params.is_empty() {
        Ok("/pipeline-events".to_string())
    } else {
        Ok(format!("/pipeline-events?{}", params.join("&")))
    }
}

/// Relatório legível: uma linha por evento (campos presentes como `chave=valor`) e a
/// paginação visível na última linha.
fn events_report(value: &serde_json::Value) -> Result<String, CliError> {
    let obj = value
        .as_object()
        .ok_or_else(|| protocol_error("protocolo inválido: /pipeline-events sem objeto"))?;
    let events = obj
        .get("events")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| protocol_error("protocolo inválido: /pipeline-events sem events"))?;
    let next_since = obj
        .get("next_since")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| {
            protocol_error("protocolo inválido: /pipeline-events sem next_since")
        })?;
    let has_more = obj
        .get("has_more")
        .and_then(serde_json::Value::as_bool)
        .ok_or_else(|| protocol_error("protocolo inválido: /pipeline-events sem has_more"))?;

    let mut lines = vec![format!("events: {}", events.len())];
    for event in events {
        let event = event
            .as_object()
            .ok_or_else(|| protocol_error("protocolo inválido: evento não é objeto"))?;
        let id = event
            .get("id")
            .and_then(serde_json::Value::as_i64)
            .map(|id| id.to_string())
            .unwrap_or_else(|| "?".to_string());
        let event_type = json_str(event, "type").unwrap_or("-");
        let mut line = format!("#{id} {event_type}");
        if let Some(run_id) = event.get("run_id").and_then(serde_json::Value::as_i64) {
            line.push_str(&format!(" run={run_id}"));
        }
        for field in [
            "pipeline",
            "service",
            "stack",
            "environment",
            "stage",
            "status",
            "code",
            "error",
        ] {
            if let Some(value) = json_str(event, field) {
                line.push_str(&format!(" {field}={value}"));
            }
        }
        lines.push(line);
    }
    lines.push(format!("next_since={next_since} has_more={has_more}"));
    Ok(lines.join("\n"))
}

/// `nrv pipeline subscriptions`: lista inscrições sem segredo.
async fn pipeline_subscriptions(
    base: &str,
    token: Option<&str>,
    compact: bool,
) -> Result<(), CliError> {
    let value = request_json(base, "/pipeline-events/subscriptions", None, token).await?;
    if compact {
        print_json(&value, true);
        return Ok(());
    }
    println!("{}", subscriptions_report(&value)?);
    Ok(())
}

/// Lista de inscrições: aceita array puro ou `{"subscriptions": [...]}`; o resto é
/// erro de protocolo (código 1).
fn subscription_list(
    value: &serde_json::Value,
) -> Result<&Vec<serde_json::Value>, CliError> {
    if let Some(array) = value.as_array() {
        return Ok(array);
    }
    if let Some(array) = value.get("subscriptions").and_then(serde_json::Value::as_array) {
        return Ok(array);
    }
    Err(protocol_error(
        "protocolo inválido: /pipeline-events/subscriptions sem lista",
    ))
}

/// Relatório legível de inscrições: campos conhecidos, nunca o segredo (o servidor
/// nem deve devolvê-lo; a redação de `--json` é a segunda camada).
fn subscriptions_report(value: &serde_json::Value) -> Result<String, CliError> {
    let subscriptions = subscription_list(value)?;
    let mut lines = vec![format!("subscriptions: {}", subscriptions.len())];
    for subscription in subscriptions {
        let subscription = subscription.as_object().ok_or_else(|| {
            protocol_error("protocolo inválido: inscrição não é objeto")
        })?;
        let id = subscription
            .get("id")
            .and_then(serde_json::Value::as_i64)
            .map(|id| id.to_string())
            .unwrap_or_else(|| "?".to_string());
        let kind = json_str(subscription, "channel_kind").unwrap_or("-");
        let channel = json_str(subscription, "channel").unwrap_or("-");
        let enabled = subscription
            .get("enabled")
            .and_then(serde_json::Value::as_bool)
            .map(|flag| flag.to_string())
            .unwrap_or_else(|| "-".to_string());
        let name = json_str(subscription, "name").unwrap_or("-");
        let filters = subscription_filters(subscription.get("filters"));
        lines.push(format!(
            "- id={id} kind={kind} channel={channel} enabled={enabled} name={name} filters={filters}"
        ));
    }
    Ok(lines.join("\n"))
}

/// Filtros da inscrição em `chave=valor` estável; vazio vira `-`.
fn subscription_filters(filters: Option<&serde_json::Value>) -> String {
    let Some(filters) = filters.and_then(serde_json::Value::as_object) else {
        return "-".to_string();
    };
    let mut parts: Vec<String> = Vec::new();
    for key in ["pipeline", "service", "stack", "environment", "run_id", "status"] {
        if let Some(value) = filters.get(key) {
            if value.is_null() {
                continue;
            }
            let text = match value {
                serde_json::Value::String(text) => text.clone(),
                other => other.to_string(),
            };
            parts.push(format!("{key}={text}"));
        }
    }
    if let Some(types) = filters.get("types").and_then(serde_json::Value::as_array) {
        let joined: Vec<&str> = types.iter().filter_map(serde_json::Value::as_str).collect();
        if !joined.is_empty() {
            parts.push(format!("types={}", joined.join(",")));
        }
    }
    if parts.is_empty() {
        "-".to_string()
    } else {
        parts.join(",")
    }
}

/// Argumentos de `nrv pipeline subscribe`.
struct PipelineSubscribeArgs {
    channel_kind: ChannelKind,
    channel: String,
    pipeline: Option<String>,
    service: Option<String>,
    stack: Option<String>,
    environment: Option<String>,
    run_id: Option<i64>,
    status: Option<String>,
    types: Option<String>,
    secret_file: Option<String>,
    name: Option<String>,
    idempotency_key: Option<String>,
}

/// `nrv pipeline subscribe`: monta o corpo do POST (segredo só lido do arquivo) e chama
/// `POST /pipeline-events/subscriptions`. A resposta nunca traz o segredo; erros HTTP
/// passam por redação de token e do próprio segredo.
async fn pipeline_subscribe(
    base: &str,
    token: Option<&str>,
    args: &PipelineSubscribeArgs,
    compact: bool,
) -> Result<(), CliError> {
    let secret = require_token(token)?;
    let (body, secret_value) = subscribe_body(args)?;
    let value = match request_json(
        base,
        "/pipeline-events/subscriptions",
        Some(body),
        Some(secret),
    )
    .await
    {
        Ok(value) => value,
        Err(err) => {
            // Defesa em profundidade: se o hub devolver o segredo em algum lugar do erro
            // (contra contrato), ele nunca chega à saída.
            let message = match &secret_value {
                Some(secret) => err.message.replace(secret.as_str(), REDACTED),
                None => err.message,
            };
            return Err(CliError {
                code: err.code,
                message,
            });
        }
    };
    if compact {
        print_json(&value, true);
        return Ok(());
    }
    println!("{}", subscribe_report(&value)?);
    Ok(())
}

/// Corpo do POST de inscrição. O segredo é lido somente do `--secret-file` (trim; vazio/
/// ausente são erro de config) e devolvido ao chamador apenas para redação defensiva.
fn subscribe_body(
    args: &PipelineSubscribeArgs,
) -> Result<(serde_json::Value, Option<String>), CliError> {
    if args.channel.trim().is_empty() {
        return Err(config_error("--channel is required".to_string()));
    }
    let secret = match args.secret_file.as_deref() {
        Some(path) => {
            let raw = std::fs::read_to_string(path).map_err(|err| CliError {
                code: 3,
                message: format!("cannot read --secret-file {path}: {err}"),
            })?;
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(CliError {
                    code: 3,
                    message: format!("--secret-file {path} is empty"),
                });
            }
            Some(trimmed.to_string())
        }
        None => None,
    };

    let mut filters = serde_json::Map::new();
    for (key, value) in [
        ("pipeline", args.pipeline.as_deref()),
        ("service", args.service.as_deref()),
        ("stack", args.stack.as_deref()),
        ("environment", args.environment.as_deref()),
        ("status", args.status.as_deref()),
    ] {
        if let Some(value) = value {
            filters.insert(key.to_string(), serde_json::json!(value));
        }
    }
    if let Some(run_id) = args.run_id {
        if run_id < 1 {
            return Err(config_error(format!("--run-id must be >= 1 (got {run_id})")));
        }
        filters.insert("run_id".to_string(), serde_json::json!(run_id));
    }
    if let Some(types) = args.types.as_deref() {
        let types: Vec<&str> = types
            .split(',')
            .map(str::trim)
            .filter(|item| !item.is_empty())
            .collect();
        if types.is_empty() {
            return Err(config_error(
                "--types needs at least one type (got an empty list)".to_string(),
            ));
        }
        filters.insert("types".to_string(), serde_json::json!(types));
    }

    let mut body = serde_json::json!({
        "channel_kind": args.channel_kind.as_str(),
        "channel": args.channel,
    });
    if !filters.is_empty() {
        body["filters"] = serde_json::Value::Object(filters);
    }
    if let Some(secret) = &secret {
        body["secret"] = serde_json::json!(secret);
    }
    if let Some(name) = args.name.as_deref() {
        body["name"] = serde_json::json!(name);
    }
    if let Some(key) = args.idempotency_key.as_deref() {
        body["idempotency_key"] = serde_json::json!(key);
    }
    Ok((body, secret))
}

/// Confirmação legível da inscrição criada: id/tipo/canal (sem segredo).
fn subscribe_report(value: &serde_json::Value) -> Result<String, CliError> {
    let obj = value
        .as_object()
        .ok_or_else(|| protocol_error("protocolo inválido: resposta sem objeto"))?;
    let id = obj
        .get("id")
        .and_then(serde_json::Value::as_i64)
        .map(|id| id.to_string())
        .unwrap_or_else(|| "?".to_string());
    let kind = json_str(obj, "channel_kind").unwrap_or("-");
    let channel = json_str(obj, "channel").unwrap_or("-");
    let mut line = format!("id={id} kind={kind} channel={channel}");
    if let Some(name) = json_str(obj, "name") {
        line.push_str(&format!(" name={name}"));
    }
    Ok(line)
}

/// `nrv pipeline unsubscribe <id>`: `DELETE /pipeline-events/subscriptions/{id}`. 204 vira
/// confirmação; 404/erro seguem o padrão HTTP do CLI (código 4).
async fn pipeline_unsubscribe(
    base: &str,
    token: Option<&str>,
    id: u64,
    compact: bool,
) -> Result<(), CliError> {
    let secret = require_token(token)?;
    if id == 0 {
        return Err(config_error("id must be >= 1".to_string()));
    }
    let path = format!("/pipeline-events/subscriptions/{id}");
    let (status, text) = request_delete(base, &path, Some(secret)).await?;
    if !status.is_success() {
        return Err(CliError {
            code: 4,
            message: http_error_message(status, &text, Some(secret)),
        });
    }
    if compact {
        print_json(&serde_json::json!({"deleted": true, "id": id}), true);
    } else {
        println!("inscrição {id} removida");
    }
    Ok(())
}

/// DELETE sem corpo; espelha `request_raw` (token só no header, nunca na URL).
async fn request_delete(
    base_url: &str,
    path: &str,
    token: Option<&str>,
) -> Result<(reqwest::StatusCode, String), CliError> {
    let url = format!("{}{path}", base_url.trim_end_matches('/'));
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(|err| CliError {
            code: 4,
            message: format!("network error: {err}"),
        })?;
    let mut request = client.delete(&url);
    if let Some(secret) = token {
        request = request.header("x-mesh-token", secret);
    }
    let response = request.send().await.map_err(|err| CliError {
        code: 4,
        message: format!("network error: {err}"),
    })?;
    let status = response.status();
    let text = response.text().await.unwrap_or_default();
    Ok((status, text))
}

/// Redação única de texto de stage: token e valores de input primeiro, depois
/// as chaves sensíveis tratadas por `redact_text`. Toda superfície do follow
/// usa este ponto de decisão (cauda final e linhas ao vivo).
fn redact_stage_text(text: &str, token: &str, redactions: &[String]) -> String {
    let mut out = text.to_string();
    for value in redactions {
        if !value.is_empty() {
            out = out.replace(value.as_str(), REDACTED);
        }
    }
    if !token.is_empty() {
        out = out.replace(token, REDACTED);
    }
    redact_text(&out)
}

/// Last lines of a finished step's output, redacted like every other user-facing text.
fn stage_output_tail(
    step: &serde_json::Value,
    token: &str,
    redactions: &[String],
) -> Option<String> {
    let output = step.get("output").and_then(|o| o.as_str())?;
    if output.trim().is_empty() {
        return None;
    }
    let lines: Vec<&str> = output.lines().collect();
    let tail = &lines[lines.len().saturating_sub(5)..];
    let redacted = redact_stage_text(&tail.join("\n"), token, redactions);
    if redacted.trim().is_empty() {
        None
    } else {
        Some(redacted)
    }
}

/// Last `PROGRESS <n>/<total> <label>` marker of a step output (already
/// redacted server-side), if any. Malformed lines are skipped, never fatal:
/// progress is decoration over the step status machine, not a protocol gate.
fn parse_progress(output: &str) -> Option<(u64, u64, String)> {
    for line in output.lines().rev() {
        let Some(rest) = line.strip_prefix("PROGRESS ") else {
            continue;
        };
        let mut split = rest.splitn(2, ' ');
        let (Some(spec), Some(label)) = (split.next(), split.next()) else {
            continue;
        };
        let label = label.trim();
        if label.is_empty() {
            continue;
        }
        let mut nums = spec.split('/');
        let (Some(n), Some(total), None) = (nums.next(), nums.next(), nums.next()) else {
            continue;
        };
        let (Ok(n), Ok(total)) = (n.parse::<u64>(), total.parse::<u64>()) else {
            continue;
        };
        if total == 0 {
            continue;
        }
        return Some((n, total, label.to_string()));
    }
    None
}

fn progress_percent(n: u64, total: u64) -> u64 {
    if total == 0 {
        0
    } else {
        (n.saturating_mul(100) / total).min(100)
    }
}

/// FB-1 structured progress (`step.progress` from `GET /pipeline-runs/{id}`).
/// Preferred over the legacy textual `PROGRESS n/total` marker when present.
#[derive(Debug, Clone, PartialEq, Eq)]
struct StepCurrentProgress {
    name: String,
    waiting: bool,
    timeout_secs: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StepFailureProgress {
    substep: String,
    cause: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StepProgress {
    total: u64,
    completed: u64,
    percent: Option<u64>,
    current: Option<StepCurrentProgress>,
    last_completed: Option<String>,
    failed: Option<StepFailureProgress>,
    done: bool,
}

impl StepProgress {
    fn phase_label(&self) -> String {
        if let Some(current) = &self.current {
            if current.waiting {
                match current.timeout_secs {
                    Some(secs) => format!("{} (aguardando, teto {secs}s)", current.name),
                    None => format!("{} (aguardando)", current.name),
                }
            } else {
                current.name.clone()
            }
        } else if self.done {
            match &self.last_completed {
                Some(last) => format!("concluido ({last})"),
                None => "concluido".to_string(),
            }
        } else if let Some(last) = &self.last_completed {
            format!("ultimo: {last}")
        } else {
            "aguardando".to_string()
        }
    }

    /// Fingerprint of what the line/spinner actually renders: a failure that
    /// leaves the visible phase unchanged does not re-emit the same line (the
    /// failure report carries `failed` separately).
    fn signature(&self) -> String {
        format!(
            "{}|{}|{:?}|{:?}|{:?}|{:?}|{}",
            self.total,
            self.completed,
            self.percent,
            self.current,
            self.last_completed,
            self.done,
            self.current.as_ref().map(|c| c.waiting).unwrap_or(false)
        )
    }
}

fn parse_step_progress(step: &serde_json::Value) -> Option<StepProgress> {
    let progress = step.get("progress")?;
    if !progress.is_object() {
        return None;
    }
    let total = progress.get("total")?.as_u64()?;
    let completed = progress.get("completed")?.as_u64()?;
    let percent = progress
        .get("percent")
        .and_then(|p| p.as_u64())
        .or_else(|| (total > 0).then(|| progress_percent(completed, total)));
    let current = match progress.get("current") {
        Some(value) if value.is_object() => {
            let name = value.get("name")?.as_str()?.to_string();
            let waiting = value
                .get("waiting")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let timeout_secs = value.get("timeout_secs").and_then(|v| v.as_u64());
            Some(StepCurrentProgress {
                name,
                waiting,
                timeout_secs,
            })
        }
        _ => None,
    };
    let last_completed = progress
        .get("last_completed")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let failed = match progress.get("failed") {
        Some(value) if value.is_object() => Some(StepFailureProgress {
            substep: value
                .get("substep")
                .and_then(|v| v.as_str())
                .unwrap_or("?")
                .to_string(),
            cause: value
                .get("cause")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
        }),
        _ => None,
    };
    let done = progress
        .get("done")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    Some(StepProgress {
        total,
        completed,
        percent,
        current,
        last_completed,
        failed,
        done,
    })
}

fn format_structured_progress_line(run_id: i64, step: &str, progress: &StepProgress) -> String {
    let phase = progress.phase_label();
    match progress.percent {
        Some(percent) => format!(
            "[run {run_id}] {step} {}/{} {percent}% · {phase}",
            progress.completed, progress.total
        ),
        None => format!(
            "[run {run_id}] {step} {}/{} · {phase}",
            progress.completed, progress.total
        ),
    }
}

fn format_structured_progress_message(progress: &StepProgress, elapsed_secs: u64) -> String {
    let phase = progress.phase_label();
    match progress.percent {
        Some(percent) => format!(
            "{phase} · {percent}% ({}/{}) · {elapsed_secs}s",
            progress.completed, progress.total
        ),
        None => format!(
            "{phase} · {}/{} · {elapsed_secs}s",
            progress.completed, progress.total
        ),
    }
}

fn format_structured_stop_summary(progress: &StepProgress) -> Option<String> {
    let percent = progress.percent?;
    let phase = progress
        .current
        .as_ref()
        .map(|current| current.name.clone())
        .or_else(|| progress.last_completed.clone())?;
    Some(format!(
        "{}/{} {percent}% · {phase}",
        progress.completed, progress.total
    ))
}

/// Fallback de progresso quando o stage nao emite marcadores `PROGRESS`.
/// Retorna `(done, total, current_idx, current_name)`: `done` conta
/// `succeeded|failed|skipped`, `current_idx` e `idx+1` do primeiro `running`,
/// e `current_name` o nome desse stage. Sem stages, tudo e zero/vazio.
fn stage_progress(steps: &[serde_json::Value]) -> (u64, u64, u64, String) {
    let total = steps.len() as u64;
    if total == 0 {
        return (0, 0, 0, String::new());
    }
    let mut done = 0u64;
    let mut current_idx = total;
    let mut current_name = String::new();
    let mut found_running = false;
    for step in steps {
        let status = step.get("status").and_then(|s| s.as_str()).unwrap_or("");
        if matches!(status, "succeeded" | "failed" | "skipped") {
            done += 1;
        }
        if !found_running && status == "running" {
            found_running = true;
            let idx = step.get("idx").and_then(|v| v.as_u64()).unwrap_or(0);
            current_idx = idx + 1;
            current_name = step
                .get("name")
                .and_then(|n| n.as_str())
                .unwrap_or("?")
                .to_string();
        }
    }
    (done, total, current_idx, current_name)
}

/// Plano da barra determinada do follow: total/posicao/mensagem derivados da
/// mesma hierarquia do observer (estruturado > marcador legado > stages x/y).
/// Puro: nao toca terminal nem cliclack, e nunca devolve barra de total zero.
#[derive(Debug, Clone, PartialEq)]
struct BarPlan {
    total: u64,
    position: u64,
    message: String,
}

fn progress_bar_plan(steps: &[serde_json::Value]) -> Option<BarPlan> {
    // 1+2: so o primeiro step running alimenta a barra; step terminal nao
    // reabre progresso ja concluido.
    let running = steps
        .iter()
        .find(|step| step.get("status").and_then(|status| status.as_str()) == Some("running"));
    if let Some(step) = running {
        let name = step
            .get("name")
            .and_then(|name| name.as_str())
            .unwrap_or("?");
        if let Some(progress) = parse_step_progress(step) {
            // Global Constraint: total 0 nunca vira barra, nem via max(1).
            if progress.total == 0 {
                return None;
            }
            let total = progress.total;
            let completed = progress.completed.min(total);
            let percent = progress
                .percent
                .map(|percent| percent.min(100))
                .unwrap_or_else(|| progress_percent(completed, total));
            let mut message = format!("{name} · {completed}/{total} · {percent}%");
            // A fase/subpasso atual só entra quando o payload a declara: um
            // progresso mínimo (só completed/total) mantém o formato anterior.
            if progress.current.is_some() || progress.last_completed.is_some() {
                message.push_str(&format!(" · {}", progress.phase_label()));
            }
            return Some(BarPlan {
                total,
                position: completed,
                message,
            });
        }
        if let Some((n, total, label)) = step
            .get("output")
            .and_then(|output| output.as_str())
            .and_then(parse_progress)
        {
            if total == 0 {
                return None;
            }
            let position = n.min(total);
            return Some(BarPlan {
                total,
                position,
                message: format!(
                    "{label} · {position}/{total} · {}%",
                    progress_percent(position, total)
                ),
            });
        }
    }
    // 3: fallback por status; total zero ou stage atual sem nome nunca viram
    // barra (o spinner assume).
    let (done, total, current_idx, current_name) = stage_progress(steps);
    if total > 0 && !current_name.is_empty() {
        return Some(BarPlan {
            total,
            position: done.min(total),
            message: format!("[{current_idx}/{total}] {current_name}"),
        });
    }
    // 4
    None
}

/// So linhas completas e ainda nao emitidas de `output` (a ultima linha sem
/// `\n` final e parcial e ignorada). Atualiza `emitted` com o total de linhas
/// completas; se `output` encolheu, reseta o contador e devolve tudo de novo.
fn fresh_output_lines<'a>(output: &'a str, emitted: &mut usize) -> Vec<&'a str> {
    let complete_end = output.rfind('\n').map_or(0, |pos| pos + 1);
    let lines: Vec<&'a str> = output[..complete_end].lines().collect();
    if lines.len() < *emitted {
        *emitted = 0;
    }
    let fresh = lines[*emitted..].to_vec();
    *emitted = lines.len();
    fresh
}

fn format_progress_message(label: &str, n: u64, total: u64, elapsed_secs: u64) -> String {
    format!(
        "{label} · {}% ({n}/{total}) · {elapsed_secs}s",
        progress_percent(n, total)
    )
}

struct PipelineProgress {
    step: String,
    n: u64,
    total: u64,
    label: String,
}

enum ProgressEvent {
    Marker(PipelineProgress),
    Structured {
        step: String,
        progress: StepProgress,
    },
}

struct StructuredSeen {
    attempt: String,
    completed: u64,
    signature: String,
}

/// Identidade do attempt do step no payload do hub: um retry (ou reopen)
/// muda `attempt_count`/`started_at` e o progresso pode recomeçar em 0%.
fn step_attempt_key(step: &serde_json::Value) -> String {
    format!(
        "{}|{}",
        step.get("attempt_count")
            .and_then(|value| value.as_u64())
            .unwrap_or(0),
        step.get("started_at")
            .and_then(|value| value.as_str())
            .unwrap_or("")
    )
}

/// Per-step high-water mark of emitted progress: the follow renderers only
/// act when a running step's structured snapshot changes or a legacy marker
/// advances past what was already shown.
struct ProgressTracker {
    seen: BTreeMap<String, u64>,
    seen_structured: BTreeMap<String, StructuredSeen>,
}

impl ProgressTracker {
    fn new() -> Self {
        Self {
            seen: BTreeMap::new(),
            seen_structured: BTreeMap::new(),
        }
    }

    fn observe(&mut self, step: &str, output: &str) -> Option<PipelineProgress> {
        let (n, total, label) = parse_progress(output)?;
        if self.seen.get(step).is_some_and(|&last| n <= last) {
            return None;
        }
        self.seen.insert(step.to_string(), n);
        Some(PipelineProgress {
            step: step.to_string(),
            n,
            total,
            label,
        })
    }

    fn observe_structured(&mut self, step: &str, attempt: &str, progress: &StepProgress) -> bool {
        let signature = progress.signature();
        if let Some(seen) = self.seen_structured.get(step) {
            if seen.attempt == attempt {
                // Out-of-order/stale polls never regress completed or re-emit.
                if progress.completed < seen.completed || seen.signature == signature {
                    return false;
                }
            }
        }
        self.seen_structured.insert(
            step.to_string(),
            StructuredSeen {
                attempt: attempt.to_string(),
                completed: progress.completed,
                signature,
            },
        );
        true
    }
}

/// Único ponto de decisão entre progresso estruturado, marcador legado e
/// fallback por status: observa os stages e devolve (eventos do poll,
/// existe_marcador, existe_progresso_estruturado). Com qualquer fonte
/// primária presente, o fallback por status não entra.
fn observe_progress(
    tracker: &mut ProgressTracker,
    steps: &[serde_json::Value],
) -> (Vec<ProgressEvent>, bool, bool) {
    let mut events = Vec::new();
    let mut has_marker = false;
    let mut has_structured = false;
    for step in steps {
        let Some(name) = step.get("name").and_then(|n| n.as_str()) else {
            continue;
        };
        let status = step.get("status").and_then(|s| s.as_str()).unwrap_or("");
        if matches!(status, "succeeded" | "failed") {
            if let Some(progress) = parse_step_progress(step) {
                has_structured = true;
                let attempt = step_attempt_key(step);
                if tracker.observe_structured(name, &attempt, &progress) {
                    events.push(ProgressEvent::Structured {
                        step: name.to_string(),
                        progress,
                    });
                }
            }
            continue;
        }
        if status != "running" {
            continue;
        }
        if let Some(progress) = parse_step_progress(step) {
            has_structured = true;
            let attempt = step_attempt_key(step);
            if tracker.observe_structured(name, &attempt, &progress) {
                events.push(ProgressEvent::Structured {
                    step: name.to_string(),
                    progress,
                });
            }
            continue;
        }
        let Some(output) = step.get("output").and_then(|o| o.as_str()) else {
            continue;
        };
        if parse_progress(output).is_some() {
            has_marker = true;
        }
        if let Some(progress) = tracker.observe(name, output) {
            events.push(ProgressEvent::Marker(progress));
        }
    }
    (events, has_marker, has_structured)
}

/// Sink mínimo do follow: o único ponto que fala com o widget real é
/// `CliclackBar`; os testes usam um fake que registra as operações.
trait BarSink {
    fn start(&mut self, total: u64, msg: &str);
    fn set(&mut self, pos: u64, msg: &str);
    fn stop(&mut self, msg: &str);
    fn error(&mut self, msg: &str);
}

/// Fiação real do sink no `cliclack::ProgressBar` (barra determinada).
#[derive(Default)]
struct CliclackBar {
    bar: Option<cliclack::ProgressBar>,
}

impl BarSink for CliclackBar {
    fn start(&mut self, total: u64, msg: &str) {
        let bar = cliclack::ProgressBar::new(total.max(1));
        bar.start(msg.to_string());
        self.bar = Some(bar);
    }

    fn set(&mut self, pos: u64, msg: &str) {
        if let Some(bar) = &self.bar {
            bar.set_position(pos);
            bar.set_message(msg.to_string());
        }
    }

    fn stop(&mut self, msg: &str) {
        if let Some(bar) = self.bar.take() {
            bar.stop(msg.to_string());
        }
    }

    fn error(&mut self, msg: &str) {
        if let Some(bar) = self.bar.take() {
            bar.error(msg.to_string());
        }
    }
}

/// Aplica um plano na única barra determinada ativa. `current` é
/// `(total, posição, mensagem)` da barra viva: na mesma barra a posição nunca
/// regride; total diferente encerra a anterior com a última mensagem e abre
/// outra; sem plano nada é tocado (o spinner atual assume).
fn drive_bar(
    sink: &mut dyn BarSink,
    current: &mut Option<(u64, u64, String)>,
    plan: Option<BarPlan>,
) {
    let Some(plan) = plan else { return };
    match current.take() {
        Some((total, position, message)) if total == plan.total => {
            let next = position.max(plan.position).min(plan.total);
            if next != position || message != plan.message {
                sink.set(next, &plan.message);
            }
            *current = Some((plan.total, next, plan.message));
        }
        Some((_, _, message)) => {
            sink.stop(&message);
            sink.start(plan.total, &plan.message);
            *current = Some((plan.total, plan.position, plan.message));
        }
        None => {
            sink.start(plan.total, &plan.message);
            *current = Some((plan.total, plan.position, plan.message));
        }
    }
}

/// Metade terminal do `drive_bar` (a assinatura do plano não carrega o
/// desfecho do run): fecha a barra viva uma única vez, com erro ou sucesso.
fn finish_bar(
    sink: &mut dyn BarSink,
    current: &mut Option<(u64, u64, String)>,
    message: &str,
    error: bool,
) {
    if current.take().is_none() {
        return;
    }
    if error {
        sink.error(message);
    } else {
        sink.stop(message);
    }
}

/// Redação da mensagem da barra pelo mesmo ponto de decisão do texto do follow.
fn redact_bar_plan(plan: BarPlan, token: &str, redactions: &[String]) -> BarPlan {
    BarPlan {
        message: redact_stage_text(&plan.message, token, redactions),
        ..plan
    }
}

/// Polls `GET /pipeline-runs/{run_id}` until the run reaches a terminal status.
///
/// Progress goes to stderr (suppressed under `--json`, where stdout carries a single final
/// object). Success prints the dispatched body plus `status`/`error`; failure is a detailed
/// PT-BR `CliError` (exit 1); Ctrl-C detaches with the run_id instruction and exit 0.
async fn follow_run(
    base: &str,
    token: &str,
    dispatched: &serde_json::Value,
    redactions: &[String],
    compact: bool,
) -> Result<(), CliError> {
    let run_id = dispatched
        .get("run_id")
        .and_then(|v| v.as_i64())
        .unwrap_or_default();
    let poll_ms: u64 = std::env::var("NERV_PIPELINE_POLL_MS")
        .ok()
        .and_then(|raw| raw.trim().parse().ok())
        .filter(|ms| *ms >= 10)
        .unwrap_or(1000);
    let mut last_progress = String::new();
    // Live progress (spec 11 option i): a cliclack spinner per running stage on a TTY,
    // plain-text signature lines otherwise — never ANSI on a pipe, never under --json.
    let use_spinner = !compact && std::io::IsTerminal::is_terminal(&std::io::stderr());
    let mut bar: Option<cliclack::ProgressBar> = None;
    let mut bar_step = String::new();
    // Barra determinada (no máximo uma viva) e o estado da que está na tela.
    let mut det_bar = CliclackBar::default();
    let mut det_state: Option<(u64, u64, String)> = None;
    let mut progress_tracker = ProgressTracker::new();
    let mut prev_status: BTreeMap<String, String> = BTreeMap::new();
    let mut stage_started: BTreeMap<String, std::time::Instant> = BTreeMap::new();
    // Linhas completas já emitidas por stage (tail ao vivo, dedup entre polls).
    let mut emitted_lines: BTreeMap<String, usize> = BTreeMap::new();
    loop {
        let path = format!("/pipeline-runs/{run_id}");
        let (status, text) = request_raw(base, &path, None, Some(token)).await?;
        if !status.is_success() {
            if let Some(active) = bar.take() {
                active.error("falha ao consultar o run");
            }
            finish_bar(
                &mut det_bar,
                &mut det_state,
                "falha ao consultar o run",
                true,
            );
            return Err(CliError {
                code: 1,
                message: http_error_message(status, &text, Some(token)),
            });
        }
        let detail: serde_json::Value = serde_json::from_str(&text).map_err(|err| CliError {
            code: 1,
            message: format!("invalid JSON response: {err}"),
        })?;
        let run_status = detail
            .get("run")
            .and_then(|run| run.get("status"))
            .and_then(|s| s.as_str())
            .unwrap_or_default()
            .to_string();
        let steps = detail.get("steps").and_then(|s| s.as_array());
        let empty_steps: Vec<serde_json::Value> = Vec::new();
        let steps = steps.unwrap_or(&empty_steps);
        // Barra determinada só em TTY: o mesmo plano puro alimenta o sink; sem
        // plano (nenhum total conhecido) o spinner atual continua no comando.
        let bar_plan = if use_spinner {
            progress_bar_plan(steps).map(|plan| redact_bar_plan(plan, token, redactions))
        } else {
            None
        };
        let det_owns = det_state.is_some() || bar_plan.is_some();
        if use_spinner && bar_plan.is_some() && det_state.is_none() {
            if let Some(old) = bar.take() {
                old.stop("progresso detalhado");
            }
            bar_step.clear();
        }
        // Decisão única: o retorno do observer diz se há marcador válido e
        // quais avanços emitir; o fallback só roda quando não há marcador.
        let (progress_events, has_marker, has_structured) =
            observe_progress(&mut progress_tracker, steps);
        if !compact && !use_spinner && !has_marker && !has_structured {
            let (done, total, current_idx, current_name) = stage_progress(steps);
            if total > 0 && !current_name.is_empty() {
                let elapsed = stage_started
                    .get(&current_name)
                    .map(|t| t.elapsed().as_secs())
                    .unwrap_or(0);
                let signature = format!(
                    "[{current_idx}/{total}] {current_name} · {}% · {elapsed}s",
                    progress_percent(done, total)
                );
                if signature != last_progress {
                    eprintln!("[run {run_id}] {signature}");
                    last_progress = signature;
                }
            }
        }
        if !compact {
            if let Some(steps) = detail.get("steps").and_then(|s| s.as_array()) {
                for step in steps {
                    let name = step
                        .get("name")
                        .and_then(|n| n.as_str())
                        .unwrap_or("?")
                        .to_string();
                    let step_status = step
                        .get("status")
                        .and_then(|s| s.as_str())
                        .unwrap_or("?")
                        .to_string();
                    if prev_status.get(&name).map(|s| s.as_str()) == Some(step_status.as_str()) {
                        continue;
                    }
                    if step_status == "running" {
                        stage_started
                            .entry(name.clone())
                            .or_insert_with(std::time::Instant::now);
                        if use_spinner && !det_owns && bar_step != name {
                            if let Some(old) = bar.take() {
                                let elapsed = stage_started
                                    .get(&bar_step)
                                    .map(|t| t.elapsed().as_secs())
                                    .unwrap_or(0);
                                old.stop(format!("{bar_step} em {elapsed}s"));
                            }
                            let next = cliclack::ProgressBar::new(0).with_spinner_template();
                            next.start(name.clone());
                            bar = Some(next);
                            bar_step = name.clone();
                        }
                    }
                    if matches!(step_status.as_str(), "succeeded" | "failed") {
                        let elapsed = stage_started
                            .remove(&name)
                            .map(|t| t.elapsed().as_secs())
                            .unwrap_or(0);
                        if use_spinner && bar_step == name {
                            let final_progress = parse_step_progress(step);
                            if let Some(active) = bar.take() {
                                if step_status == "succeeded" {
                                    let mut text = format!("{name} concluido em {elapsed}s");
                                    if let Some(summary) = final_progress
                                        .as_ref()
                                        .and_then(format_structured_stop_summary)
                                    {
                                        text.push_str(&format!(" · {summary}"));
                                    }
                                    active.stop(redact_stage_text(&text, token, redactions));
                                } else {
                                    active.error(format!("{name} falhou apos {elapsed}s"));
                                }
                            }
                            bar_step.clear();
                        }
                        if let Some(tail) = stage_output_tail(step, token, redactions) {
                            eprintln!("{tail}");
                        }
                    }
                    prev_status.insert(name, step_status);
                }
            }
            // Tail ao vivo: só linhas completas novas, deduplicadas entre polls e
            // redigidas. O orçamento de 10 é do POLL inteiro — compartilhado por
            // todos os stages running — e o excedente gera um único aviso.
            // Marcadores já têm sua própria linha de progresso e não viram detalhe.
            const LIVE_LINES_PER_POLL: usize = 10;
            let mut line_budget = LIVE_LINES_PER_POLL;
            let mut omitted = 0usize;
            for step in steps {
                if step.get("status").and_then(|s| s.as_str()) != Some("running") {
                    continue;
                }
                let Some(name) = step.get("name").and_then(|n| n.as_str()) else {
                    continue;
                };
                let Some(output) = step.get("output").and_then(|o| o.as_str()) else {
                    continue;
                };
                let counter = emitted_lines.entry(name.to_string()).or_insert(0);
                for line in fresh_output_lines(output, counter) {
                    if line.trim_start().starts_with("PROGRESS ") {
                        continue;
                    }
                    let clean = redact_stage_text(line, token, redactions);
                    if clean.trim().is_empty() {
                        continue;
                    }
                    if line_budget > 0 {
                        eprintln!("{name} │ {clean}");
                        line_budget -= 1;
                    } else {
                        omitted += 1;
                    }
                }
            }
            if omitted > 0 {
                eprintln!("[run {run_id}] … (+{omitted} linhas neste poll)");
            }
            let mut progress_message_set = false;
            for event in progress_events {
                match event {
                    ProgressEvent::Marker(progress) => {
                        let label = redact_text(&progress.label);
                        let elapsed = stage_started
                            .get(&progress.step)
                            .map(|t| t.elapsed().as_secs())
                            .unwrap_or(0);
                        if use_spinner {
                            if bar_step == progress.step {
                                if let Some(active) = &bar {
                                    if active.length() != Some(progress.total) {
                                        active.set_length(progress.total);
                                    }
                                    active.set_position(progress.n.min(progress.total));
                                    active.set_message(format_progress_message(
                                        &label,
                                        progress.n,
                                        progress.total,
                                        elapsed,
                                    ));
                                    progress_message_set = true;
                                }
                            }
                        } else {
                            eprintln!(
                                "[run {run_id}] PROGRESS {}/{} {}% {}",
                                progress.n,
                                progress.total,
                                progress_percent(progress.n, progress.total),
                                label
                            );
                        }
                    }
                    ProgressEvent::Structured { step, progress } => {
                        let elapsed = stage_started
                            .get(&step)
                            .map(|t| t.elapsed().as_secs())
                            .unwrap_or(0);
                        if use_spinner {
                            if bar_step == step {
                                if let Some(active) = &bar {
                                    if progress.total > 0 && active.length() != Some(progress.total)
                                    {
                                        active.set_length(progress.total);
                                    }
                                    let position = if progress.total > 0 {
                                        progress.completed.min(progress.total)
                                    } else {
                                        0
                                    };
                                    active.set_position(position);
                                    active.set_message(redact_stage_text(
                                        &format_structured_progress_message(&progress, elapsed),
                                        token,
                                        redactions,
                                    ));
                                    progress_message_set = true;
                                }
                            }
                        } else {
                            eprintln!(
                                "{}",
                                redact_stage_text(
                                    &format_structured_progress_line(run_id, &step, &progress),
                                    token,
                                    redactions,
                                )
                            );
                        }
                    }
                }
            }
            if use_spinner && !progress_message_set && !has_marker && !has_structured {
                if let Some(active) = &bar {
                    let (done, total, current_idx, current_name) = stage_progress(steps);
                    if total > 0 {
                        if active.length() != Some(total) {
                            active.set_length(total);
                        }
                        active.set_position(done.min(total));
                    }
                    let stage = if current_name.is_empty() {
                        bar_step.as_str()
                    } else {
                        current_name.as_str()
                    };
                    let idx = if current_idx == 0 { done } else { current_idx };
                    let elapsed = stage_started
                        .get(stage)
                        .map(|t| t.elapsed().as_secs())
                        .unwrap_or(0);
                    active.set_message(format!(
                        "[{idx}/{total}] {stage} · {}% · {elapsed}s",
                        progress_percent(done, total)
                    ));
                }
            }
            if use_spinner {
                drive_bar(&mut det_bar, &mut det_state, bar_plan);
            }
        }
        match run_status.as_str() {
            "succeeded" => {
                if let Some(active) = bar.take() {
                    active.stop("concluido");
                }
                finish_bar(&mut det_bar, &mut det_state, "concluido", false);
                let mut final_value = dispatched.clone();
                final_value["status"] = serde_json::json!("succeeded");
                final_value["error"] = serde_json::Value::Null;
                if !compact && !use_spinner {
                    eprintln!("[run {run_id}] concluido com sucesso");
                }
                print_json(&final_value, compact);
                return Ok(());
            }
            "failed" => {
                if let Some(active) = bar.take() {
                    active.error("falhou");
                }
                finish_bar(&mut det_bar, &mut det_state, "falhou", true);
                return Err(CliError {
                    code: 1,
                    message: follow_failure_message(run_id, &detail, token, redactions),
                });
            }
            // Unknown or missing status is a protocol error, never an endless poll: a hub
            // (or stub) answering without `run.status` would otherwise hang the follow.
            "queued" | "running" | "waiting" => {
                tokio::select! {
                    _ = tokio::time::sleep(std::time::Duration::from_millis(poll_ms)) => {}
                    _ = tokio::signal::ctrl_c() => {
                        if let Some(active) = bar.take() {
                            active.cancel("acompanhamento interrompido");
                        }
                        finish_bar(
                            &mut det_bar,
                            &mut det_state,
                            "acompanhamento interrompido",
                            false,
                        );
                        eprintln!(
                            "[run {run_id}] acompanhamento interrompido; o run continua no hub. \
                             Consulte o estado com GET /pipeline-runs/{run_id}."
                        );
                        let mut final_value = dispatched.clone();
                        final_value["status"] = serde_json::json!("detached");
                        final_value["error"] = serde_json::Value::Null;
                        print_json(&final_value, compact);
                        return Ok(());
                    }
                }
            }
            other => {
                if let Some(active) = bar.take() {
                    active.error("status desconhecido");
                }
                finish_bar(&mut det_bar, &mut det_state, "status desconhecido", true);
                return Err(CliError {
                    code: 1,
                    message: format!(
                        "protocol error: run {run_id} reported unknown status {other:?}"
                    ),
                });
            }
        }
    }
}

/// PT-BR failure report from a `GET /pipeline-runs/{id}` body: what happened, where, last
/// lines of the failed step output, and what to do. Token/secret values are redacted.
fn follow_failure_message(
    run_id: i64,
    detail: &serde_json::Value,
    token: &str,
    redactions: &[String],
) -> String {
    let run_error = detail
        .get("run")
        .and_then(|run| run.get("error"))
        .and_then(|e| e.as_str())
        .unwrap_or("sem detalhe");
    let steps = detail
        .get("steps")
        .and_then(|s| s.as_array())
        .cloned()
        .unwrap_or_default();
    let failed_step = steps
        .iter()
        .find(|step| step.get("status").and_then(|s| s.as_str()) == Some("failed"))
        .or_else(|| steps.last());
    let mut message = format!("o que houve: o run {run_id} falhou (erro do run: {run_error})");
    if let Some(step) = failed_step {
        let name = step.get("name").and_then(|n| n.as_str()).unwrap_or("?");
        let exit_code = step
            .get("exit_code")
            .and_then(|c| c.as_i64())
            .map(|c| c.to_string())
            .unwrap_or_else(|| "?".to_string());
        let step_error = step.get("error").and_then(|e| e.as_str()).unwrap_or("");
        message.push_str(&format!(
            "\n onde: etapa {name:?} falhou (exit_code {exit_code}; erro: {})",
            if step_error.is_empty() {
                "sem detalhe"
            } else {
                step_error
            }
        ));
        if let Some(progress) = parse_step_progress(step) {
            if let Some(failed) = &progress.failed {
                let cause = if failed.cause.trim().is_empty() {
                    "sem detalhe"
                } else {
                    failed.cause.as_str()
                };
                let last = progress.last_completed.as_deref().unwrap_or("nenhum");
                message.push_str(&format!(
                    "\n progresso: substep {:?} falhou (ultimo concluido: {last:?})",
                    failed.substep
                ));
                message.push_str(&format!("\n causa: {cause}"));
            }
        }
        let output = step.get("output").and_then(|o| o.as_str()).unwrap_or("");
        if !output.trim().is_empty() {
            let lines: Vec<&str> = output.lines().collect();
            let tail = &lines[lines.len().saturating_sub(10)..];
            message.push_str(&format!(
                "\n saida da etapa (ultimas linhas):\n{}",
                tail.join("\n")
            ));
        }
    }
    message.push_str("\n o que fazer: corrija a causa indicada acima e rode o comando de novo");
    let mut redacted = message;
    for value in redactions {
        if !value.is_empty() {
            redacted = redacted.replace(value.as_str(), REDACTED);
        }
    }
    if !token.is_empty() {
        redacted = redacted.replace(token, REDACTED);
    }
    redact_text(&redacted)
}

/// GET ou POST JSON com timeout; falha de rede/HTTP vira código 4. Token nunca entra na mensagem.
/// Sends one request and returns `(status, body_text)` even for non-2xx, so callers can special
/// case a status (e.g. 409 `hash_mismatch`). Network failures are exit 4.
async fn request_raw(
    base_url: &str,
    path: &str,
    body: Option<serde_json::Value>,
    token: Option<&str>,
) -> Result<(reqwest::StatusCode, String), CliError> {
    let url = format!("{}{path}", base_url.trim_end_matches('/'));
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(|err| CliError {
            code: 4,
            message: format!("network error: {err}"),
        })?;
    let mut request = match body {
        Some(value) => client.post(&url).json(&value),
        None => client.get(&url),
    };
    if let Some(secret) = token {
        request = request.header("x-mesh-token", secret);
    }
    let response = request.send().await.map_err(|err| CliError {
        code: 4,
        message: format!("network error: {err}"),
    })?;
    let status = response.status();
    let text = response.text().await.unwrap_or_default();
    Ok((status, text))
}

async fn request_json(
    base_url: &str,
    path: &str,
    body: Option<serde_json::Value>,
    token: Option<&str>,
) -> Result<serde_json::Value, CliError> {
    let (status, text) = request_raw(base_url, path, body, token).await?;
    if !status.is_success() {
        return Err(CliError {
            code: 4,
            message: http_error_message(status, &text, token),
        });
    }
    serde_json::from_str(&text).map_err(|err| CliError {
        code: 1,
        message: format!("invalid JSON response: {err}"),
    })
}

/// `nrv update`: re-fetches the stored source and applies it only when the hub's hash pin allows.
async fn update_source(
    base: &str,
    token: Option<&str>,
    name: String,
    force: bool,
    compact: bool,
) -> Result<(), CliError> {
    let Some(secret) = token.map(str::trim).filter(|token| !token.is_empty()) else {
        return Err(CliError {
            code: 3,
            message: "mesh token required (--token or NERVATURE_TOKEN); nothing was sent"
                .to_string(),
        });
    };
    let body = serde_json::json!({ "name": name, "force": force });
    let (status, text) = request_raw(base, "/nerv/update", Some(body), Some(secret)).await?;
    if status == reqwest::StatusCode::CONFLICT {
        return Err(CliError {
            code: 4,
            message: format!(
                "hash_mismatch: source {name:?} changed since it was pinned; re-run with --force to apply"
            ),
        });
    }
    if !status.is_success() {
        return Err(CliError {
            code: 4,
            message: http_error_message(status, &text, Some(secret)),
        });
    }
    let value: serde_json::Value = serde_json::from_str(&text).map_err(|err| CliError {
        code: 1,
        message: format!("invalid JSON response: {err}"),
    })?;
    print_json(&value, compact);
    Ok(())
}

const REDACTED: &str = "***REDACTED***";

const SENSITIVE_KEYS: &[&str] = &[
    "secret",
    "token",
    "password",
    "api_key",
    "apikey",
    "secret_value",
];

/// Mesma regra de `repo_config`: campos sensíveis nunca saem em texto/JSON.
fn is_sensitive(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    SENSITIVE_KEYS
        .iter()
        .any(|sensitive| *sensitive == key.as_str())
}

/// Lista explícita: sufixos genéricos (`*_at`, `*_time`, `*_date`) também
/// descartariam campos estáveis como `format`; só chaves voláteis medidas em
/// `/status` e `/config/status` entram aqui.
const VOLATILE_KEYS: &[&str] = &[
    "checked_at",
    "started_at",
    "last_run_at",
    "next_run_at",
    "last_event_at",
    "created_at",
    "updated_at",
    "timestamp",
    "uptime_s",
];

fn is_volatile(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    VOLATILE_KEYS
        .iter()
        .any(|volatile| *volatile == key.as_str())
}

fn redact_json(value: &serde_json::Value) -> serde_json::Value {
    use serde_json::Value;
    match value {
        Value::Object(map) => {
            let mut out = serde_json::Map::new();
            for (key, item) in map {
                // M6: qualquer tipo de valor sensível é substituído, não só strings.
                let redacted = if is_sensitive(key) {
                    Value::String(REDACTED.to_string())
                } else {
                    redact_json(item)
                };
                out.insert(key.clone(), redacted);
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(redact_json).collect()),
        _ => value.clone(),
    }
}

/// Ordena chaves e remove timestamps para que a mesma entrada produza bytes idênticos.
fn canonical_json(value: &serde_json::Value) -> serde_json::Value {
    use serde_json::Value;
    match value {
        Value::Object(map) => {
            let mut keys: Vec<_> = map.keys().collect();
            keys.sort();
            let mut out = serde_json::Map::new();
            for key in keys {
                if is_volatile(key) {
                    continue;
                }
                out.insert(key.clone(), canonical_json(&map[key]));
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonical_json).collect()),
        _ => value.clone(),
    }
}

/// M5: redação também quando a chave sensível está embutida no nome
/// (`topic:foo.secret=Bearer abc`) ou após sinais de diff.
fn redact_line(line: &str) -> String {
    let lower = line.to_ascii_lowercase();
    let bytes = line.as_bytes();
    for key in SENSITIVE_KEYS {
        let mut from = 0;
        while let Some(relative) = lower[from..].find(key) {
            let index = from + relative;
            let before_ok = index == 0
                || !(bytes[index - 1].is_ascii_alphanumeric() || bytes[index - 1] == b'_');
            let after_index = index + key.len();
            let after_ok = after_index >= bytes.len()
                || matches!(
                    bytes[after_index],
                    b':' | b'=' | b' ' | b'\t' | b'/' | b'.' | b','
                );
            if before_ok && after_ok {
                let tail = &line[after_index..];
                let value = tail
                    .trim_start_matches(|c: char| c == ':' || c == '=' || c == ' ' || c == '\t');
                if !value.is_empty() {
                    let lead = &tail[..tail.len() - value.len()];
                    return format!("{}{}{}", &line[..after_index], lead, REDACTED);
                }
            }
            from = index + 1;
        }
    }
    line.to_string()
}

/// Redação em linhas, usada no diff textual e em mensagens de erro HTTP.
fn redact_text(text: &str) -> String {
    let mut out = text.lines().map(redact_line).collect::<Vec<_>>().join("\n");
    if text.ends_with('\n') {
        out.push('\n');
    }
    out
}

/// Versão estruturada e determinística do diff.
fn json_diff(namespace: &str, before: &str, after: &str) -> Result<serde_json::Value> {
    let old = lines(before)?;
    let new = lines(after)?;
    let mut out = serde_json::Map::new();
    out.insert(
        "namespace".to_string(),
        serde_json::Value::String(namespace.to_string()),
    );
    for (section, prefix) in [
        ("topics", "topic:"),
        ("activities", "activity:"),
        ("pipelines", "pipeline:"),
    ] {
        let added: Vec<_> = new
            .iter()
            .filter(|line| line.starts_with(prefix) && !old.contains(*line))
            .cloned()
            .collect();
        let removed: Vec<_> = old
            .iter()
            .filter(|line| line.starts_with(prefix) && !new.contains(*line))
            .cloned()
            .collect();
        out.insert(
            section.to_string(),
            serde_json::json!({ "added": added, "removed": removed }),
        );
    }
    Ok(serde_json::Value::Object(out))
}

/// Formatação única usada por toda a saída: redige e canonicaliza `--json`.
fn format_json(value: &serde_json::Value, compact: bool) -> String {
    let value = redact_json(value);
    if compact {
        serde_json::to_string(&canonical_json(&value)).unwrap_or_default()
    } else {
        serde_json::to_string_pretty(&value).unwrap_or_default()
    }
}

/// Call site real de produção: `config plan` sempre emite diff + relatório.
fn plan_output(
    namespace: &str,
    before: &str,
    after: &str,
    report: &serde_json::Value,
    compact: bool,
) -> Result<String> {
    let diff_text = render_diff(namespace, before, after)?;
    if compact {
        let output = serde_json::json!({
            "namespace": namespace,
            "diff": json_diff(namespace, before, after)?,
            "report": report,
        });
        Ok(format_json(&output, true))
    } else {
        Ok(format!("{diff_text}\n{}", format_json(report, false)))
    }
}

/// HTTP error text: status + hub `error` code + `detail` when the hub sends one, sanitized,
/// plus a PT-BR corrective action for codes the user can act on (spec 3 / id 15).
fn http_error_message(status: reqwest::StatusCode, text: &str, token: Option<&str>) -> String {
    let (error, detail) = match serde_json::from_str::<serde_json::Value>(text) {
        Ok(value) => (
            value
                .get("error")
                .and_then(|error| error.as_str())
                .unwrap_or("request failed")
                .to_string(),
            value
                .get("detail")
                .and_then(|d| d.as_str())
                .unwrap_or_default()
                .to_string(),
        ),
        Err(_) => ("non-JSON response".to_string(), String::new()),
    };
    let mut reason = format!("HTTP {status}: {error}");
    if !detail.is_empty() && detail != error {
        reason.push_str(&format!(" — {detail}"));
    }
    if error == "source_not_allowed" {
        reason.push_str(
            " | o que fazer: libere a fonte na allowlist nerv_sources do hub — adicione o \
             repositorio dela em `nerv_sources.allowed` no config do hub e reaplique; ou rode \
             num hub sem a secao nerv_sources, que aceita fontes de operadores autenticados",
        );
    }
    let mut reason = redact_text(&reason);
    if let Some(secret) = token {
        if !secret.is_empty() {
            reason = reason.replace(secret, REDACTED);
        }
    }
    reason
}

fn print_json(value: &serde_json::Value, compact: bool) {
    println!("{}", format_json(value, compact));
}

/// Caminho do endpoint de resolução; o token nunca entra na query.
fn mdns_address_path(name: &str) -> String {
    format!("/mdns/address?name={}", url_encode(name))
}

/// Linha padrão `<fqdn> <address>`; resposta fora do contrato é protocolo inválido (1).
fn mdns_address_line(value: &serde_json::Value) -> Result<String, CliError> {
    let field = |key: &str| {
        value
            .get(key)
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .unwrap_or_default()
    };
    let (fqdn, address) = (field("fqdn"), field("address"));
    if fqdn.is_empty() || address.is_empty() {
        return Err(CliError {
            code: 1,
            message: "protocolo inválido: resposta sem fqdn/address".to_string(),
        });
    }
    Ok(format!("{fqdn} {address}"))
}

/// `mdns address` exige token: sem ele o hub responderia 401, que pareceria erro de rede.
fn require_token(token: Option<&str>) -> Result<&str, CliError> {
    token
        .filter(|token| !token.trim().is_empty())
        .ok_or_else(|| CliError {
            code: 3,
            message: "config inválida: token ausente (defina NERVATURE_TOKEN ou --token)"
                .to_string(),
        })
}

fn protocol_error(message: impl Into<String>) -> CliError {
    CliError {
        code: 1,
        message: message.into(),
    }
}

/// `--peer` no modo remoto: o CLI sempre fala com o nerv local, que repassa.
/// No status o peer vai na query (o token nunca); nas ações vai no corpo.
fn nginx_status_path(peer: Option<&str>) -> String {
    match peer {
        Some(peer) => format!("/nginx/status?peer={}", url_encode(peer)),
        None => "/nginx/status".to_string(),
    }
}

fn nginx_action_body(peer: Option<&str>) -> serde_json::Value {
    match peer {
        Some(peer) => serde_json::json!({ "peer": peer }),
        None => serde_json::json!({}),
    }
}

fn nginx_str<'a>(value: &'a serde_json::Value, key: &str) -> Option<&'a str> {
    value
        .get(key)
        .and_then(serde_json::Value::as_str)
        .filter(|text| !text.trim().is_empty())
}

/// `status` no formato texto: modo, gate e uma linha por instância.
fn nginx_status_text(value: &serde_json::Value) -> Result<String, CliError> {
    let mode = nginx_str(value, "mode")
        .ok_or_else(|| protocol_error("protocolo inválido: /nginx/status sem mode"))?;
    let host_mode = value
        .get("host_mode")
        .and_then(serde_json::Value::as_bool)
        .ok_or_else(|| protocol_error("protocolo inválido: /nginx/status sem host_mode"))?;
    let instances = value
        .get("instances")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| protocol_error("protocolo inválido: /nginx/status sem instances"))?;

    let mut out = format!("mode: {mode}\nhost_mode: {host_mode}");
    for instance in instances {
        let name = nginx_str(instance, "name")
            .ok_or_else(|| protocol_error("protocolo inválido: instance sem name"))?;
        let health = nginx_str(instance, "health")
            .ok_or_else(|| protocol_error("protocolo inválido: instance sem health"))?;
        let hash = nginx_str(instance, "hash").unwrap_or("never");
        out.push_str(&format!("\ninstance: {name} hash={hash} health={health}"));
    }

    let last_apply = value
        .get("last_apply")
        .ok_or_else(|| protocol_error("protocolo inválido: /nginx/status sem last_apply"))?;
    let rendered = match last_apply {
        serde_json::Value::Null => "never".to_string(),
        serde_json::Value::String(text) => text.clone(),
        other => format_json(other, true),
    };
    out.push_str(&format!("\nlast_apply: {rendered}"));
    Ok(out)
}

/// `plan` no formato texto: diff quando há mudança, `no changes` quando não.
fn nginx_plan_text(value: &serde_json::Value) -> Result<String, CliError> {
    let changed = value
        .get("changed")
        .and_then(serde_json::Value::as_bool)
        .ok_or_else(|| protocol_error("protocolo inválido: /nginx/plan sem changed"))?;
    if !changed {
        return Ok("no changes".to_string());
    }
    let diff = value
        .get("diff")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    if diff.trim().is_empty() {
        return Err(protocol_error(
            "protocolo inválido: /nginx/plan changed sem diff",
        ));
    }
    Ok(diff.to_string())
}

/// `apply` no formato texto: resultado, hash aplicado e health medido.
fn nginx_apply_text(value: &serde_json::Value) -> Result<String, CliError> {
    let applied = value
        .get("applied")
        .and_then(serde_json::Value::as_bool)
        .ok_or_else(|| protocol_error("protocolo inválido: /nginx/apply sem applied"))?;
    let hash = nginx_str(value, "hash")
        .ok_or_else(|| protocol_error("protocolo inválido: /nginx/apply sem hash"))?;
    let health = value
        .get("health")
        .ok_or_else(|| protocol_error("protocolo inválido: /nginx/apply sem health"))?;
    Ok(format!(
        "applied: {applied}\nhash: {hash}\nhealth: {}",
        format_json(health, true)
    ))
}

#[derive(Debug)]
struct ReloadReportView {
    applied: Vec<String>,
    unchanged: Vec<String>,
    failed: Vec<String>,
    requires_restart: Vec<String>,
}

/// `POST /config/reload` contract: four string arrays, all present (empty is a valid value).
fn reload_report(value: &serde_json::Value) -> Result<ReloadReportView, CliError> {
    fn field(value: &serde_json::Value, key: &str) -> Result<Vec<String>, CliError> {
        let items = value
            .get(key)
            .and_then(serde_json::Value::as_array)
            .ok_or_else(|| {
                protocol_error(format!("protocolo inválido: /config/reload sem {key}"))
            })?;
        items
            .iter()
            .map(|item| {
                item.as_str().map(str::to_string).ok_or_else(|| {
                    protocol_error(format!(
                        "protocolo inválido: /config/reload {key} com item não textual"
                    ))
                })
            })
            .collect()
    }
    Ok(ReloadReportView {
        applied: field(value, "applied")?,
        unchanged: field(value, "unchanged")?,
        failed: field(value, "failed")?,
        requires_restart: field(value, "requires_restart")?,
    })
}

/// Relatório em texto: uma linha por grupo, `-` quando o grupo está vazio.
fn reload_report_text(report: &ReloadReportView) -> String {
    fn list(items: &[String]) -> String {
        if items.is_empty() {
            "-".to_string()
        } else {
            items.join(", ")
        }
    }
    format!(
        "applied: {}\nunchanged: {}\nfailed: {}\nrequires_restart: {}",
        list(&report.applied),
        list(&report.unchanged),
        list(&report.failed),
        list(&report.requires_restart)
    )
}

#[derive(Parser)]
#[command(name = env!("CARGO_BIN_NAME"), version, about = "CLI fino sobre a API do Nervature")]
struct Cli {
    /// Base URL do hub (padrão: http://127.0.0.1:8097)
    #[arg(long, global = true)]
    base_url: Option<String>,
    /// Token de mesh (--token > NERVATURE_TOKEN > arquivo local em loopback)
    #[arg(long, global = true)]
    token: Option<String>,
    /// Saída JSON compacta
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Command,
}

/// Debug manual: `token` nunca entra em saída de diagnóstico.
impl std::fmt::Debug for Cli {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cli")
            .field("base_url", &self.base_url)
            .field("json", &self.json)
            .field("command", &self.command)
            .finish()
    }
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Operações do hub
    #[command(visible_alias = "h")]
    Hub {
        #[command(subcommand)]
        command: HubCommand,
    },
    /// Operações de config versionada
    #[command(visible_alias = "cfg")]
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
    },
    /// Conversa no canal WS nativo
    Chat {
        #[command(subcommand)]
        command: ChatCommand,
    },
    /// Nomes mDNS gerenciados pelo hub
    Mdns {
        #[command(subcommand)]
        command: MdnsCommand,
    },
    /// Plugin Nginx (plan, apply e status)
    Nginx {
        /// Peer da mesh para o nerv local repassar (nome lógico ou base URL)
        #[arg(long)]
        peer: Option<String>,
        #[command(subcommand)]
        command: NginxCommand,
    },
    /// Pipelines: manifesto externo (`nerv.json`), fila, cancelamento, eventos e inscrições
    Pipeline {
        #[command(subcommand)]
        command: PipelineCommand,
    },
    /// Atualiza hub/CLI (ou fonte salva com `source`)
    Update {
        #[command(subcommand)]
        command: Option<UpdateCommand>,
        /// Confirma execução (para update padrão hub+cli)
        #[arg(long)]
        yes: bool,
        /// Pipeline de self-deploy do hub (default: nervature-release)
        #[arg(long, default_value = "nervature-release")]
        pipeline: String,
        /// Config/manifest JSON (events.json) para atualizar hub via /nerv/run
        #[arg(long)]
        config: Option<std::path::PathBuf>,
        /// Environment da pipeline do hub
        #[arg(long, default_value = "release")]
        environment: String,
        /// Namespace do manifest
        #[arg(long, default_value = "anime2")]
        namespace: String,
    },
}

#[derive(Debug, Subcommand)]
enum PipelineCommand {
    /// Lê ./nerv.json (ou --from), aplica o manifesto no hub e dispara a pipeline
    Run {
        /// Slug da pipeline; omitido usa a única declarada no manifesto
        slug: Option<String>,
        /// Fonte: https://github.com/<owner>/<repo>@<ref>[:<path>] ou URL raw pinada
        #[arg(long)]
        from: Option<String>,
        /// Nome lógico da fonte para `nrv update` (default: slug)
        #[arg(long)]
        name: Option<String>,
        /// Valor de um campo declarado (`NOME=valor`); repita para cada campo
        #[arg(long = "input", value_name = "NAME=VALUE")]
        input: Vec<String>,
        /// Arquivo JSON plano `{NOME: valor}` com os campos declarados
        #[arg(long, value_name = "FILE")]
        values: Option<String>,
        /// Environment declarado no manifesto (`environments`) a selecionar; sem flag e com TTY, prompt select
        #[arg(long, value_name = "NAME")]
        environment: Option<String>,
        /// Retorna apos disparar o run, sem acompanhar ate o fim (comportamento antigo)
        #[arg(long, alias = "no-wait")]
        detach: bool,
    },
    /// GET /pipeline-queue — fila, bloqueios e locks do hub
    Queue,
    /// POST /pipeline-runs/{run_id}/cancel — cancela run enfileirado, bloqueado ou em execução
    Cancel {
        /// Id da run a cancelar
        run_id: u64,
    },
    /// GET /pipeline-events — log durável de eventos da pipeline (cursor + filtros)
    Events {
        /// Cursor: traz apenas eventos com id maior que este
        #[arg(long)]
        since: Option<i64>,
        /// Máximo de eventos por página
        #[arg(long)]
        limit: Option<i64>,
        /// Filtra por pipeline
        #[arg(long)]
        pipeline: Option<String>,
        /// Filtra por service
        #[arg(long)]
        service: Option<String>,
        /// Filtra por stack
        #[arg(long)]
        stack: Option<String>,
        /// Filtra por environment
        #[arg(long)]
        environment: Option<String>,
        /// Filtra por id de run
        #[arg(long = "run-id")]
        run_id: Option<i64>,
        /// Filtra por status do run no evento
        #[arg(long)]
        status: Option<String>,
        /// Filtra por tipo de evento (ex.: pipeline.blocked)
        #[arg(long = "type")]
        r#type: Option<String>,
        /// Filtra por stage
        #[arg(long)]
        stage: Option<String>,
    },
    /// GET /pipeline-events/subscriptions — inscrições ativas (nunca com segredo)
    Subscriptions,
    /// POST /pipeline-events/subscriptions — cria inscrição chat/http de eventos
    Subscribe {
        /// Tipo de canal: chat (agent chat) ou http (webhook)
        #[arg(long = "channel-kind", value_enum)]
        channel_kind: ChannelKind,
        /// Valor do canal: nome do canal de chat ou URL http/https
        #[arg(long)]
        channel: String,
        /// Filtro por pipeline
        #[arg(long)]
        pipeline: Option<String>,
        /// Filtro por service
        #[arg(long)]
        service: Option<String>,
        /// Filtro por stack
        #[arg(long)]
        stack: Option<String>,
        /// Filtro por environment
        #[arg(long)]
        environment: Option<String>,
        /// Filtro por id de run
        #[arg(long = "run-id")]
        run_id: Option<i64>,
        /// Filtro por status
        #[arg(long)]
        status: Option<String>,
        /// Tipos separados por vírgula (ex.: pipeline.queued,pipeline.finished)
        #[arg(long)]
        types: Option<String>,
        /// Arquivo com o segredo do webhook; lido só do arquivo, nunca de argv
        #[arg(long = "secret-file", value_name = "FILE")]
        secret_file: Option<String>,
        /// Nome opcional da inscrição
        #[arg(long)]
        name: Option<String>,
        /// Chave de idempotência: repetição devolve a inscrição existente
        #[arg(long = "idempotency-key")]
        idempotency_key: Option<String>,
    },
    /// DELETE /pipeline-events/subscriptions/{id} — remove uma inscrição
    Unsubscribe {
        /// Id da inscrição
        id: u64,
    },
}

/// Tipo de canal de inscrição (contrato do `POST /pipeline-events/subscriptions`, spec/49).
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum ChannelKind {
    /// Canal de agent chat existente
    Chat,
    /// Webhook http/https
    Http,
}

impl ChannelKind {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Chat => "chat",
            Self::Http => "http",
        }
    }
}

#[derive(Debug, Subcommand)]
enum ChatCommand {
    /// Escuta e imprime somente mensagens com type:msg
    Join {
        channel: String,
        #[arg(long)]
        name: String,
        #[arg(long)]
        timeout: Option<u64>,
    },
    /// Publica e espera o eco do próprio id
    Send {
        channel: String,
        #[arg(long)]
        name: String,
        #[arg(long)]
        text: String,
        /// Anotação opcional `to` (não é roteamento; o hub entrega a todos)
        #[arg(long)]
        to: Option<String>,
    },
    /// Escuta proto2 e imprime cada frame server→client como linha NDJSON
    Stream {
        channel: String,
        #[arg(long)]
        name: String,
        /// Cursor explícito; ausente retoma do ack gravado para (canal, nome)
        #[arg(long)]
        since: Option<i64>,
        /// Lê linhas {"type":"ack","id":N} do stdin e as repassa ao hub
        #[arg(long)]
        ack: bool,
    },
    /// Publica [presenca] (sem lease/TTL)
    Announce {
        channel: String,
        #[arg(long)]
        name: String,
    },
    /// Envia ping e imprime a latência do pong
    Ping {
        channel: String,
        #[arg(long)]
        name: String,
    },
    /// Espera mensagens novas com cursor por id e sai
    Wait {
        channel: String,
        #[arg(long)]
        name: String,
        #[arg(long)]
        since: i64,
        #[arg(long, default_value_t = 10)]
        timeout: u64,
        #[arg(long)]
        allow_empty: bool,
    },
}

#[derive(Debug, Subcommand)]
enum UpdateCommand {
    /// Atualiza o hub conectado (canal suportado pelo hub)
    Hub {
        /// Pipeline do hub que executa o update (canal suportado)
        #[arg(long)]
        pipeline: String,
        /// Versão alvo esperada após update
        #[arg(long = "target-version")]
        target_version: String,
        /// Commit do release (repassado ao pipeline)
        #[arg(long)]
        commit: Option<String>,
        /// Ref do release (repassado ao pipeline)
        #[arg(long)]
        r#ref: Option<String>,
        /// Environment da pipeline
        #[arg(long)]
        environment: Option<String>,
        /// Namespace para POST /nerv/run (default: anime2)
        #[arg(long, default_value = "anime2")]
        namespace: String,
        /// Config/manifest JSON (events.json) para POST /nerv/run (canal com inputs declarados)
        #[arg(long)]
        config: Option<std::path::PathBuf>,
        /// Confirmação explícita para disparar o update
        #[arg(long)]
        yes: bool,
    },
    /// Mostra versão da CLI e como atualizar o binário local
    Cli,
    /// Re-busca a fonte salva de um manifesto e reaplica se o hash permitir (compat)
    Source {
        /// Nome lógico salvo por `nrv pipeline run --from`
        name: String,
        /// Aceita um hash diferente do salvo (re-aplica o manifesto)
        #[arg(long)]
        force: bool,
    },
}

#[derive(Debug, Subcommand)]
enum HubCommand {
    /// GET /status (dashboard do hub)
    #[command(visible_alias = "st")]
    Status,
    /// Versão do hub conectado e comparação com alvo
    #[command(visible_alias = "v")]
    Version {
        /// Versão alvo para comparar (ex.: 1.17.1 ou v1.17.1)
        #[arg(long)]
        target: Option<String>,
    },
    /// Atualiza o hub via canal suportado (pipeline), sem tocar no runtime do host
    Update {
        /// Pipeline do hub que executa o update (canal suportado)
        #[arg(long)]
        pipeline: String,
        /// Versão alvo esperada após update
        #[arg(long = "target-version")]
        target_version: String,
        /// Commit do release (repassado ao pipeline)
        #[arg(long)]
        commit: Option<String>,
        /// Ref do release (repassado ao pipeline)
        #[arg(long)]
        r#ref: Option<String>,
        /// Environment da pipeline
        #[arg(long)]
        environment: Option<String>,
        /// Namespace para POST /nerv/run (default: anime2)
        #[arg(long, default_value = "anime2")]
        namespace: String,
        /// Config/manifest JSON (events.json) para POST /nerv/run (canal com inputs declarados)
        #[arg(long)]
        config: Option<std::path::PathBuf>,
        /// Confirmação explícita para disparar o update
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Debug, Subcommand)]
enum MdnsCommand {
    /// GET /mdns/address — FQDN e IP do nome no domínio da máquina
    Address { name: String },
}

#[derive(Debug, Subcommand)]
enum NginxCommand {
    /// POST /nginx/plan — diff entre config versionada e conf gerado
    #[command(visible_alias = "p")]
    Plan,
    /// POST /nginx/apply — render + write + recreate
    #[command(visible_alias = "a")]
    Apply,
    /// GET /nginx/status — hash, health e último apply
    #[command(visible_alias = "st")]
    Status,
}

#[derive(Debug, Subcommand)]
enum ConfigCommand {
    /// POST /config/plan — sempre dry-run, nunca prune
    #[command(visible_alias = "p")]
    Plan {
        file: std::path::PathBuf,
        #[arg(long)]
        namespace: String,
        /// Config atual para calcular o diff (se ausente, diff parte do vazio)
        #[arg(long)]
        baseline: Option<std::path::PathBuf>,
    },
    /// POST /config/apply
    #[command(visible_alias = "a")]
    Apply {
        file: std::path::PathBuf,
        #[arg(long)]
        namespace: String,
    },
    /// POST /config/rollback
    #[command(visible_alias = "rb")]
    Rollback {
        #[arg(long)]
        namespace: String,
    },
    /// GET /config/status
    #[command(visible_alias = "st")]
    Status,
    /// POST /config/reload — relê o arquivo `--config` do hub e aplica sem restart
    #[command(visible_alias = "r")]
    Reload,
    /// Validação local (sem endpoint no hub)
    #[command(visible_alias = "v")]
    Validate {
        file: std::path::PathBuf,
        #[arg(long)]
        namespace: String,
    },
}


fn normalize_version(v: &str) -> &str {
    v.trim().trim_start_matches('v').trim_start_matches('V')
}

fn parse_semver(v: &str) -> Option<(u64, u64, u64)> {
    let n = normalize_version(v);
    let mut parts = n.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch_raw = parts.next().unwrap_or("0");
    let patch = patch_raw.split(['-', '+']).next()?.parse().ok()?;
    Some((major, minor, patch))
}

fn compare_versions(hub_version: &str, target: &str) -> (&'static str, bool, Option<String>) {
    let h = normalize_version(hub_version);
    let t = normalize_version(target);
    if h.is_empty() || t.is_empty() {
        return ("not_comparable", false, Some("empty version".to_string()));
    }
    if h == t {
        return ("up_to_date", false, None);
    }
    match (parse_semver(h), parse_semver(t)) {
        (Some(hv), Some(tv)) => {
            if hv >= tv {
                ("up_to_date", false, None)
            } else {
                ("outdated", true, None)
            }
        }
        _ => ("outdated", true, None),
    }
}

async fn fetch_hub_health_version(base_url: &str) -> Result<String, CliError> {
    let value = request_json(base_url, "/health", None, None).await?;
    let version = value
        .get("version")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .ok_or_else(|| CliError {
            code: 4,
            message: "hub health response missing version".to_string(),
        })?;
    Ok(version.to_string())
}

async fn hub_version(base: &str, target: Option<&str>, compact: bool) -> Result<(), CliError> {
    let hub_version = fetch_hub_health_version(base).await?;
    let (comparison, update_available, reason) = match target {
        Some(t) if !t.trim().is_empty() => {
            let (cmp, avail, reason) = compare_versions(&hub_version, t);
            (cmp.to_string(), Some(avail), reason)
        }
        _ => (
            "not_comparable".to_string(),
            None,
            Some("target version not provided".to_string()),
        ),
    };
    let mut out = serde_json::json!({
        "hub_url": base,
        "hub_version": hub_version,
        "target_version": target.map(str::trim).filter(|s| !s.is_empty()),
        "comparison": comparison,
        "update_available": update_available,
    });
    if let Some(reason) = reason {
        out["reason"] = serde_json::Value::String(reason);
    }
    if compact {
        print_json(&out, true);
    } else {
        println!("hub_url: {}", base);
        println!("hub_version: {}", out["hub_version"].as_str().unwrap_or(""));
        println!("target_version: {}", out["target_version"].as_str().unwrap_or(""));
        println!("comparison: {}", out["comparison"].as_str().unwrap_or(""));
        if let Some(r) = out.get("reason").and_then(|v| v.as_str()) {
            println!("reason: {r}");
        }
    }
    Ok(())
}

fn build_hub_update_inputs(
    target_version: &str,
    commit: Option<&str>,
    git_ref: Option<&str>,
) -> serde_json::Map<String, serde_json::Value> {
    let mut inputs = serde_json::Map::new();
    inputs.insert(
        "PIPELINE_RELEASE_VERSION".to_string(),
        serde_json::Value::String(target_version.trim().to_string()),
    );
    inputs.insert(
        "PIPELINE_RELEASE_CHANNEL".to_string(),
        serde_json::Value::String("stable".to_string()),
    );
    if let Some(c) = commit.map(str::trim).filter(|s| !s.is_empty()) {
        inputs.insert(
            "PIPELINE_RELEASE_COMMIT".to_string(),
            serde_json::Value::String(c.to_string()),
        );
    }
    if let Some(r) = git_ref.map(str::trim).filter(|s| !s.is_empty()) {
        inputs.insert(
            "PIPELINE_RELEASE_REF".to_string(),
            serde_json::Value::String(r.to_string()),
        );
    }
    inputs
}

fn build_hub_update_body(
    target_version: &str,
    commit: Option<&str>,
    git_ref: Option<&str>,
    environment: Option<&str>,
) -> serde_json::Value {
    let inputs = build_hub_update_inputs(target_version, commit, git_ref);
    let mut body = serde_json::Map::new();
    body.insert("inputs".to_string(), serde_json::Value::Object(inputs));
    if let Some(env) = environment.map(str::trim).filter(|s| !s.is_empty()) {
        body.insert(
            "environment".to_string(),
            serde_json::Value::String(env.to_string()),
        );
    }
    serde_json::Value::Object(body)
}

fn build_hub_update_nerv_run_body(
    namespace: &str,
    config: &str,
    pipeline: &str,
    target_version: &str,
    commit: Option<&str>,
    git_ref: Option<&str>,
    environment: Option<&str>,
) -> serde_json::Value {
    let inputs = build_hub_update_inputs(target_version, commit, git_ref);
    let mut input = serde_json::Map::new();
    input.insert("inputs".to_string(), serde_json::Value::Object(inputs));
    if let Some(env) = environment.map(str::trim).filter(|s| !s.is_empty()) {
        input.insert(
            "environment".to_string(),
            serde_json::Value::String(env.to_string()),
        );
    }
    serde_json::json!({
        "namespace": namespace,
        "config": config,
        "pipeline": pipeline,
        "input": serde_json::Value::Object(input),
    })
}

async fn fetch_latest_nervature_version() -> Result<String, CliError> {
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .user_agent("nrv")
        .build()
        .map_err(|e| CliError { code: 4, message: format!("network error: {e}") })?;
    let mut best: Option<((u64,u64,u64), String)> = None;
    // Check releases
    let resp = client
        .get("https://api.github.com/repos/ravileal/nervature/releases?per_page=20")
        .send()
        .await
        .map_err(|e| CliError { code: 4, message: format!("network error: {e}") })?;
    if resp.status().is_success() {
        let text = resp.text().await.unwrap_or_default();
        if let Ok(value) = serde_json::from_str::<serde_json::Value>(&text) {
            if let Some(arr) = value.as_array() {
                for item in arr {
                    if item.get("draft").and_then(|v| v.as_bool()).unwrap_or(false) { continue; }
                    if item.get("prerelease").and_then(|v| v.as_bool()).unwrap_or(false) { continue; }
                    let tag = item.get("tag_name").and_then(|v| v.as_str()).unwrap_or("").trim();
                    if tag.is_empty() { continue; }
                    let norm = normalize_version(tag).to_string();
                    if let Some(sv) = parse_semver(&norm) {
                        let take = match &best { Some((b,_)) => sv > *b, None => true };
                        if take { best = Some((sv, norm)); }
                    }
                }
            }
        }
    }
    // Also check tags (repo publishes tags via pipeline; releases may lag).
    let resp = client
        .get("https://api.github.com/repos/ravileal/nervature/tags?per_page=30")
        .send()
        .await
        .map_err(|e| CliError { code: 4, message: format!("network error: {e}") })?;
    if resp.status().is_success() {
        let text = resp.text().await.unwrap_or_default();
        if let Ok(value) = serde_json::from_str::<serde_json::Value>(&text) {
            if let Some(arr) = value.as_array() {
                for item in arr {
                    let tag = item.get("name").and_then(|v| v.as_str()).unwrap_or("").trim();
                    if tag.is_empty() || tag == "latest" { continue; }
                    let norm = normalize_version(tag).to_string();
                    if let Some(sv) = parse_semver(&norm) {
                        let take = match &best { Some((b,_)) => sv > *b, None => true };
                        if take { best = Some((sv, norm)); }
                    }
                }
            }
        }
    }
    best.map(|(_,v)| v).ok_or_else(|| CliError { code: 1, message: "no stable release/tag found".to_string() })
}

fn update_cli_status(compact: bool) -> Result<(), CliError> {
    let version = env!("CARGO_PKG_VERSION");
    
    // Try to auto-update the CLI
    let update_result = try_auto_update_cli();
    
    let (update_status, update_method, update_error) = match update_result {
        Ok(method) => ("completed", Some(method), None),
        Err(err) => ("manual_required", None, Some(err)),
    };
    
    let mut out = serde_json::json!({
        "cli_version": version,
        "update_status": update_status
    });
    
    if let Some(ref method) = update_method {
        out["update_method"] = serde_json::Value::String(method.clone());
    }
    
    if let Some(ref err) = update_error {
        out["update_error"] = serde_json::Value::String(err.clone());
        out["update_hint"] = serde_json::Value::String("update the local nrv/nervature package (e.g. pacman/apt/dnf/cargo install) then restart terminals if needed".to_string());
    }
    
    if compact {
        print_json(&out, true);
    } else {
        println!("cli_version: {version}");
        println!("update_status: {update_status}");
        if let Some(ref method) = update_method {
            println!("update_method: {method}");
        }
        if let Some(ref err) = update_error {
            println!("update_error: {err}");
            println!("update_hint: update the local nrv/nervature package (e.g. pacman/apt/dnf/cargo install) then restart terminals if needed");
        }
    }
    Ok(())
}

fn try_auto_update_cli() -> Result<String, String> {
    use std::process::Command;
    
    // Detect installation method by checking binary location
    let exe_path = std::env::current_exe()
        .map_err(|e| format!("cannot determine binary path: {e}"))?;
    
    // Check if installed via cargo
    if let Ok(cargo_home) = std::env::var("CARGO_HOME") {
        let cargo_bin = std::path::Path::new(&cargo_home).join("bin");
        if exe_path.starts_with(&cargo_bin) {
            // Try cargo install
            let output = Command::new("cargo")
                .args(["install", "nervature", "--force"])
                .output()
                .map_err(|e| format!("cargo install failed to start: {e}"))?;
            
            if output.status.success() {
                return Ok("cargo".to_string());
            } else {
                let stderr = String::from_utf8_lossy(&output.stderr);
                return Err(format!("cargo install failed: {stderr}"));
            }
        }
    }
    
    // Check for system package managers
    let system_managers = vec![
        ("pacman", vec!["-Syu", "--needed", "nervature"]),
        ("apt-get", vec!["install", "--only-upgrade", "nervature"]),
        ("dnf", vec!["upgrade", "nervature"]),
    ];
    
    for (manager, args) in system_managers {
        // Check if command exists
        if Command::new(manager).arg("--version").output().is_ok() {
            // Try to update using this package manager
            let output = Command::new(manager)
                .args(&args)
                .output()
                .map_err(|e| format!("{manager} failed to start: {e}"))?;
            
            if output.status.success() {
                return Ok(manager.to_string());
            } else {
                // Don't fail immediately, try next manager
                continue;
            }
        }
    }
    
    Err("no supported package manager detected or update requires sudo".to_string())
}

async fn fetch_hub_update_info(base: &str) -> Option<serde_json::Value> {
    request_json(base, "/update", None, None).await.ok()
}

async fn update_all(
    base: &str,
    token: Option<&str>,
    pipeline: &str,
    config_path: Option<&std::path::Path>,
    environment: &str,
    namespace: &str,
    yes: bool,
    compact: bool,
) -> Result<(), CliError> {
    let cli_version = env!("CARGO_PKG_VERSION").to_string();
    let latest = fetch_latest_nervature_version().await?;
    let hub_version = fetch_hub_health_version(base).await?;
    let hub_info = fetch_hub_update_info(base).await;

    let (hub_cmp, hub_needs, _) = compare_versions(&hub_version, &latest);
    let (cli_cmp, cli_needs, _) = compare_versions(&cli_version, &latest);

    let mut result = serde_json::json!({
        "cli_version": cli_version,
        "hub_version": hub_version,
        "latest_version": latest,
        "cli_comparison": cli_cmp,
        "hub_comparison": hub_cmp,
        "cli_update_available": cli_needs,
        "hub_update_available": hub_needs,
    });

    if !hub_needs && !cli_needs {
        result["status"] = serde_json::json!("up_to_date");
        print_json(&result, compact);
        return Ok(());
    }

    if cli_needs {
        // Try to auto-update the CLI
        match try_auto_update_cli() {
            Ok(method) => {
                result["cli_action"] = serde_json::json!("auto_updated");
                result["cli_update_method"] = serde_json::Value::String(method);
            }
            Err(err) => {
                result["cli_action"] = serde_json::json!("manual");
                result["cli_update_error"] = serde_json::Value::String(err);
                result["cli_hint"] = serde_json::json!("update local package: pacman -S nervature (or apt/dnf/cargo install nervature) and restart terminal");
            }
        }
    } else {
        result["cli_action"] = serde_json::json!("none");
    }

    if hub_needs {
        let info = hub_info.as_ref().and_then(|v| v.get("hub_update"));
        let cfg_str = config_path.map(|p| p.to_string_lossy().to_string())
            .or_else(|| {
                // prefer candidate that exists on this host
                info.and_then(|v| v.get("config_candidates")).and_then(|v| v.as_array())
                    .and_then(|arr| arr.iter().filter_map(|v| v.as_str()).find(|p| std::path::Path::new(p).is_file()).map(str::to_string))
            })
            .or_else(|| info.and_then(|v| v.get("config")).and_then(|v| v.as_str()).map(str::to_string));
        let pipeline = info.and_then(|v| v.get("pipeline")).and_then(|v| v.as_str()).unwrap_or(pipeline).to_string();
        let environment = info.and_then(|v| v.get("environment")).and_then(|v| v.as_str()).unwrap_or(environment).to_string();
        let namespace = info.and_then(|v| v.get("namespace")).and_then(|v| v.as_str()).unwrap_or(namespace).to_string();
        let cfg_path_buf = cfg_str.as_ref().map(std::path::PathBuf::from);

        // Automatically proceed with update (no confirmation required)
        let cfg = cfg_path_buf.ok_or_else(|| CliError { code: 2, message: "hub update needs config; set --config or configure HUB_UPDATE_CONFIG on the hub".to_string() })?;
        hub_update(base, token, &pipeline, &latest, None, Some("main"), Some(&environment), &namespace, Some(cfg.as_path()), true, compact).await?;
        return Ok(());
    }

    result["status"] = serde_json::json!("checked");
    print_json(&result, compact);
    Ok(())
}

fn hub_update_confirmation_error() -> CliError {
    CliError {
        code: 2,
        message: "confirmation required: rerun with --yes to dispatch hub update".to_string(),
    }
}

async fn hub_update(
    base: &str,
    token: Option<&str>,
    pipeline: &str,
    target_version: &str,
    commit: Option<&str>,
    git_ref: Option<&str>,
    environment: Option<&str>,
    namespace: &str,
    config_path: Option<&std::path::Path>,
    yes: bool,
    compact: bool,
) -> Result<(), CliError> {
    if !yes {
        return Err(hub_update_confirmation_error());
    }
    let target = target_version.trim();
    if target.is_empty() {
        return Err(CliError {
            code: 2,
            message: "target version must not be empty".to_string(),
        });
    }
    let secret = require_token(token)?;
    let hub_version = fetch_hub_health_version(base).await?;
    let (cmp, _, _) = compare_versions(&hub_version, target);
    if cmp == "up_to_date" {
        let out = serde_json::json!({
            "hub_url": base,
            "hub_version_before": hub_version,
            "target_version": target,
            "pipeline": pipeline,
            "status": "already_up_to_date"
        });
        print_json(&out, compact);
        return Ok(());
    }

    let (path, body, channel) = if let Some(cfg_path) = config_path {
        let config = std::fs::read_to_string(cfg_path).map_err(|err| CliError {
            code: 2,
            message: format!("failed to read config {}: {err}", cfg_path.display()),
        })?;
        (
            "/nerv/run".to_string(),
            build_hub_update_nerv_run_body(namespace, &config, pipeline, target, commit, git_ref, environment),
            "nerv_run",
        )
    } else {
        (
            format!("/pipelines/{}/run", pipeline),
            build_hub_update_body(target, commit, git_ref, environment),
            "pipelines_run",
        )
    };

    let value = request_json(base, &path, Some(body), Some(secret)).await?;
    let run_id = value.get("run_id").cloned().unwrap_or(serde_json::Value::Null);
    let out = serde_json::json!({
        "hub_url": base,
        "hub_version_before": hub_version,
        "target_version": target,
        "pipeline": pipeline,
        "run_id": run_id,
        "status": "dispatched",
        "channel": channel
    });
    print_json(&out, compact);
    Ok(())
}
fn resolve_base_url(cli: &Cli) -> String {
    cli.base_url
        .clone()
        .or_else(|| std::env::var("NERVATURE_URL").ok())
        .unwrap_or_else(default_base_url)
}

/// Whether a base URL points at this machine (the only case where a local token file may
/// be read): loopback hosts only — `127.0.0.1`, `localhost`, `::1`. Unparsable URLs fail
/// closed (no file read).
fn is_loopback_base_url(base_url: &str) -> bool {
    reqwest::Url::parse(base_url)
        .ok()
        .and_then(|url| url.host_str().map(|host| host.to_string()))
        .map(|host| matches!(host.as_str(), "127.0.0.1" | "localhost" | "::1" | "[::1]"))
        .unwrap_or(false)
}

fn read_token_file(path: &std::path::Path) -> Option<String> {
    let raw = std::fs::read_to_string(path).ok()?;
    let trimmed = raw.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

/// Canonical token resolution (single owner): `--token` flag > `NERVATURE_TOKEN` env >
/// local token file — the file only when `base_url` is loopback (or the loopback
/// default), trying `MESH_TOKEN_FILE`, then `$HOME/.config/event-hub/mesh-token`, then
/// `mesh-token` beside the state directory (`NERVATURE_STATE_DIR`, the run.sh STATE
/// anchor). The value is never logged or printed.
fn resolve_token_from(
    flag: Option<&str>,
    env_token: Option<&str>,
    base_url: &str,
    token_file: Option<&std::path::Path>,
    home: Option<&std::path::Path>,
    state_dir: Option<&std::path::Path>,
) -> Option<String> {
    if let Some(flag) = flag.map(str::trim).filter(|value| !value.is_empty()) {
        return Some(flag.to_string());
    }
    if let Some(env) = env_token.map(str::trim).filter(|value| !value.is_empty()) {
        return Some(env.to_string());
    }
    if !is_loopback_base_url(base_url) {
        return None;
    }
    let mut candidates: Vec<std::path::PathBuf> = Vec::new();
    if let Some(path) = token_file {
        candidates.push(path.to_path_buf());
    }
    if let Some(home) = home {
        candidates.push(home.join(".config").join("event-hub").join("mesh-token"));
    }
    if let Some(state_dir) = state_dir {
        candidates.push(state_dir.join("mesh-token"));
    } else if let Some(home) = home {
        // Default local state dir: matches the hub's default (~/.local/state/nervature)
        // so a fresh loopback install works without NERVATURE_STATE_DIR/mesh config.
        candidates.push(
            home.join(".local")
                .join("state")
                .join("nervature")
                .join("mesh-token"),
        );
    }
    candidates
        .into_iter()
        .find_map(|path| read_token_file(&path))
}

fn resolve_token(cli: &Cli, base_url: &str) -> Option<String> {
    let env_token = std::env::var("NERVATURE_TOKEN").ok();
    let path_var = |name: &str| {
        std::env::var_os(name)
            .map(std::path::PathBuf::from)
            .filter(|path| !path.as_os_str().is_empty())
    };
    resolve_token_from(
        cli.token.as_deref(),
        env_token.as_deref(),
        base_url,
        path_var("MESH_TOKEN_FILE").as_deref(),
        path_var("HOME").as_deref(),
        path_var("NERVATURE_STATE_DIR").as_deref(),
    )
}

fn read_config(file: &std::path::Path) -> Result<String, CliError> {
    std::fs::read_to_string(file).map_err(|err| CliError {
        code: 1,
        message: format!("cannot read {}: {err}", file.display()),
    })
}

type ChatSocket = WebSocketStream<MaybeTlsStream<TcpStream>>;

fn chat_error(code: i32, message: impl Into<String>) -> CliError {
    CliError {
        code,
        message: message.into(),
    }
}

/// Token apenas por header — nunca em query, stdout ou logs.
async fn connect_socket(
    url: &str,
    token: Option<&str>,
    config_status_as_three: bool,
) -> Result<ChatSocket, CliError> {
    let mut request = url
        .into_client_request()
        .map_err(|err| chat_error(1, format!("invalid ws url: {err}")))?;
    if let Some(secret) = token {
        let header = HeaderValue::from_str(secret)
            .map_err(|err| chat_error(1, format!("invalid token header: {err}")))?;
        request.headers_mut().insert("x-mesh-token", header);
    }
    let (socket, _) = connect_async(request).await.map_err(|err| {
        // Recusa de handshake HTTP (nome/canal/token inválidos) é config, não rede.
        if config_status_as_three {
            if let tokio_tungstenite::tungstenite::Error::Http(response) = &err {
                if matches!(
                    response.status(),
                    axum::http::StatusCode::BAD_REQUEST | axum::http::StatusCode::UNAUTHORIZED
                ) {
                    return chat_error(
                        3,
                        format!(
                            "config inválida: hub recusou a conexão (HTTP {})",
                            response.status()
                        ),
                    );
                }
            }
        }
        chat_error(4, format!("websocket error: {err}"))
    })?;
    Ok(socket)
}

async fn connect_chat(
    base: &str,
    token: Option<&str>,
    channel: &str,
    name: &str,
) -> Result<ChatSocket, CliError> {
    let url = format!(
        "{}?name={}",
        channel_endpoint(base, channel),
        url_encode(name)
    );
    connect_socket(&url, token, false).await
}

/// Conexão proto2: `proto=2` opt-in e `since` só quando informado (ausente
/// resolve para o ack gravado no hub).
async fn connect_chat_proto2(
    base: &str,
    token: Option<&str>,
    channel: &str,
    name: &str,
    since: Option<i64>,
) -> Result<ChatSocket, CliError> {
    let mut url = format!(
        "{}?name={}&proto=2",
        channel_endpoint(base, channel),
        url_encode(name)
    );
    if let Some(since) = since {
        url.push_str(&format!("&since={since}"));
    }
    connect_socket(&url, token, true).await
}

async fn next_ws_value_opt<S>(
    reader: &mut S,
    wait: StdDuration,
) -> Result<Option<serde_json::Value>, CliError>
where
    S: Stream<Item = Result<WsMessage, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    let frame = match timeout(wait, reader.next()).await {
        Ok(Some(frame)) => frame.map_err(|err| chat_error(4, format!("erro no WS: {err}")))?,
        Ok(None) => return Err(chat_error(4, "canal WS fechado")),
        Err(_) => return Ok(None),
    };
    match frame {
        WsMessage::Text(text) => serde_json::from_str(&text)
            .map(Some)
            .map_err(|err| chat_error(1, format!("JSON inválido no WS: {err}"))),
        WsMessage::Close(_) => Err(chat_error(4, "canal WS fechado")),
        _ => Err(chat_error(1, "frame WS não é texto")),
    }
}

async fn next_ws_value<S>(reader: &mut S, wait: StdDuration) -> Result<serde_json::Value, CliError>
where
    S: Stream<Item = Result<WsMessage, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    next_ws_value_opt(reader, wait)
        .await?
        .ok_or_else(|| chat_error(4, "timeout esperando mensagem WS"))
}

/// N1: `hello`/`pong`/`error` não têm payload.text; são lidos via `first_object`.
async fn read_ingress<S>(reader: &mut S) -> Result<Vec<serde_json::Value>, CliError>
where
    S: Stream<Item = Result<WsMessage, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    let hello = next_ws_value(reader, StdDuration::from_secs(5)).await?;
    let hello = first_object(&hello).ok_or_else(|| chat_error(1, "hello não é objeto com type"))?;
    if hello.get("type").and_then(serde_json::Value::as_str) != Some("hello") {
        return Err(chat_error(1, "primeiro frame não é hello"));
    }
    let history = next_ws_value(reader, StdDuration::from_secs(5)).await?;
    if !history.is_array() {
        return Err(chat_error(1, "history não é array puro"));
    }
    Ok(history.as_array().expect("array").clone())
}

/// Ingresso do `wait`: devolve `last_id` do hello e o history (array puro).
async fn read_wait_ingress<S>(reader: &mut S) -> Result<(i64, Vec<serde_json::Value>), CliError>
where
    S: Stream<Item = Result<WsMessage, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    let hello = next_ws_value(reader, StdDuration::from_secs(5)).await?;
    let hello = first_object(&hello).ok_or_else(|| chat_error(1, "hello não é objeto com type"))?;
    if hello.get("type").and_then(serde_json::Value::as_str) != Some("hello") {
        return Err(chat_error(1, "primeiro frame não é hello"));
    }
    let last_id = hello
        .get("payload")
        .and_then(|payload| payload.get("last_id"))
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(0);
    let history = next_ws_value(reader, StdDuration::from_secs(5)).await?;
    if !history.is_array() {
        return Err(chat_error(1, "history não é array puro"));
    }
    Ok((last_id, history.as_array().expect("array").clone()))
}

fn print_chat_message(message: &nervature::nrv_chat::ChatMessage, compact: bool) {
    if compact {
        let value = serde_json::json!({
            "id": message.id,
            "channel": message.channel,
            "from": message.from,
            "ts": message.ts,
            "type": message.kind,
            "payload": { "text": message.text },
        });
        print_json(&value, true);
    } else {
        println!(
            "id {} from {} text {}",
            message.id, message.from, message.text
        );
    }
}

/// Evento do `stream`: frame de texto (cru + parseado) ou close do socket.
enum StreamEvent {
    Frame {
        raw: String,
        value: serde_json::Value,
    },
    Closed,
}

/// Lê o próximo frame sem timeout de ociosidade: `stream` fica aberto até
/// close limpo, erro de rede ou sinal.
async fn next_stream_event<S>(reader: &mut S) -> Result<StreamEvent, CliError>
where
    S: Stream<Item = Result<WsMessage, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    loop {
        match reader.next().await {
            None => return Ok(StreamEvent::Closed),
            Some(Err(err)) => return Err(chat_error(4, format!("erro no WS: {err}"))),
            Some(Ok(WsMessage::Text(text))) => {
                let value = serde_json::from_str(&text)
                    .map_err(|err| chat_error(1, format!("JSON inválido no WS: {err}")))?;
                return Ok(StreamEvent::Frame {
                    raw: text.to_string(),
                    value,
                });
            }
            Some(Ok(WsMessage::Close(_))) => return Ok(StreamEvent::Closed),
            Some(Ok(WsMessage::Binary(_))) => return Err(chat_error(1, "frame WS não é texto")),
            Some(Ok(_)) => continue,
        }
    }
}

fn frame_type(value: &serde_json::Value) -> &str {
    value
        .get("type")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
}

fn server_error_code(value: &serde_json::Value) -> Option<&str> {
    if frame_type(value) != "error" {
        return None;
    }
    value
        .get("payload")
        .and_then(|payload| payload.get("error"))
        .and_then(serde_json::Value::as_str)
}

/// Só `gap`/`invalid_ack` são erros de retomada com exit 4; os demais frames
/// `error` são impressos e o stream continua (o servidor decide se fecha).
fn is_retry_error(code: &str) -> bool {
    matches!(code, "gap" | "invalid_ack")
}

fn stream_error(code: &str) -> CliError {
    chat_error(4, format!("erro do servidor: {code}"))
}

/// `stream`: handshake proto2 (hello/replay/synced) e live, cada frame em uma
/// linha NDJSON crua. `--ack` liga o thread stdin→WS e o EOF do stdin vira
/// close limpo (exit 0); sem `--ack` roda até sinal/close do servidor.
async fn stream_channel(
    base: &str,
    token: Option<&str>,
    channel: &str,
    name: &str,
    since: Option<i64>,
    ack_mode: bool,
) -> Result<(), CliError> {
    if let Err(err) = nervature::agent_chat::validate_channel(channel) {
        return Err(chat_error(3, format!("config inválida: {}", err.message)));
    }
    let socket = connect_chat_proto2(base, token, channel, name, since).await?;
    let (mut writer, mut reader) = socket.split();

    let mut saw_hello = false;
    loop {
        // Sem `synced` o stream não começa; um hub v1 (que manda o array
        // `history`) ou mudo vira protocolo inválido, nunca espera infinita.
        let event = match timeout(StdDuration::from_secs(5), next_stream_event(&mut reader)).await {
            Ok(event) => event?,
            // Silêncio antes do `synced` é falta de rede do handshake, não
            // frame inválido: exit 4 (o mesmo de gap/invalid_ack).
            Err(_) => {
                return Err(chat_error(
                    4,
                    "handshake proto2 incompleto: timeout esperando synced",
                ));
            }
        };
        match event {
            // Close limpo só existe DEPOIS do handshake completo. Aqui ele
            // ainda é uma conexão que morreu antes de `synced`: exit 4.
            StreamEvent::Closed => {
                return Err(chat_error(4, "canal WS fechado antes do handshake proto2"));
            }
            StreamEvent::Frame { raw, value } => {
                println!("{raw}");
                if !value.is_object() {
                    return Err(chat_error(1, "frame proto2 não é objeto"));
                }
                if let Some(code) = server_error_code(&value) {
                    // Handshake que não chega ao `synced` não é close limpo.
                    return Err(stream_error(code));
                }
                let kind = frame_type(&value);
                if !saw_hello {
                    if kind != "hello" {
                        return Err(chat_error(1, "primeiro frame não é hello"));
                    }
                    saw_hello = true;
                }
                if kind == "synced" {
                    break;
                }
            }
        }
    }

    let (ack_tx, mut ack_rx) = tokio::sync::mpsc::channel::<String>(16);
    if ack_mode {
        std::thread::spawn(move || {
            use std::io::BufRead;
            for line in std::io::stdin().lock().lines() {
                let Ok(line) = line else { return };
                if ack_tx.blocking_send(line).is_err() {
                    return;
                }
            }
        });
    }

    let mut closing = false;
    loop {
        if closing {
            // Close já enviado: drena o que estiver em voo e sai 0 mesmo se o
            // servidor só derrubar o TCP (sem close reply), com teto de 5s.
            match timeout(StdDuration::from_secs(5), next_stream_event(&mut reader)).await {
                Ok(Ok(StreamEvent::Frame { raw, value })) => {
                    println!("{raw}");
                    if let Some(code) = server_error_code(&value) {
                        if is_retry_error(code) {
                            return Err(stream_error(code));
                        }
                    }
                }
                Ok(Ok(StreamEvent::Closed)) | Ok(Err(_)) | Err(_) => return Ok(()),
            }
            continue;
        }
        tokio::select! {
            event = next_stream_event(&mut reader) => match event? {
                StreamEvent::Closed => return Ok(()),
                StreamEvent::Frame { raw, value } => {
                    println!("{raw}");
                    if let Some(code) = server_error_code(&value) {
                        if is_retry_error(code) {
                            return Err(stream_error(code));
                        }
                    }
                }
            },
            line = ack_rx.recv(), if ack_mode => match line {
                Some(line) => {
                    let id = parse_ack_line(&line).map_err(|err| {
                        chat_error(1, format!("linha de ack inválida: {err}"))
                    })?;
                    writer
                        .send(WsMessage::Text(ack_frame(id).to_string().into()))
                        .await
                        .map_err(|err| chat_error(4, format!("falha ao enviar ack: {err}")))?;
                }
                None => {
                    closing = true;
                    // Falha ao enviar o close (servidor já caiu) não é erro:
                    // a drenagem abaixo fecha com exit 0.
                    let _ = writer.send(WsMessage::Close(None)).await;
                }
            },
        }
    }
}

async fn publish_and_wait(
    base: &str,
    token: Option<&str>,
    channel: &str,
    name: &str,
    text: &str,
    to: Option<&str>,
    compact: bool,
) -> Result<(), CliError> {
    let socket = connect_chat(base, token, channel, name).await?;
    let (mut writer, mut reader) = socket.split();
    let _history = read_ingress(&mut reader).await?;
    writer
        .send(WsMessage::Text(message_frame(text, to).to_string().into()))
        .await
        .map_err(|err| chat_error(4, format!("falha ao enviar: {err}")))?;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(chat_error(4, "timeout esperando o eco do próprio id"));
        }
        let value = next_ws_value(&mut reader, remaining.into()).await?;
        if let Some(object) = first_object(&value) {
            if object.get("type").and_then(serde_json::Value::as_str) == Some("msg") {
                if let Ok(message) = parse_chat_message(object) {
                    if message.from == name && message.text == text {
                        print_chat_message(&message, compact);
                        return Ok(());
                    }
                }
            }
        }
    }
}

/// `wait`: cursor exclusivo por id, seen-set entre history e frames ao vivo.
async fn wait_messages(
    base: &str,
    token: Option<&str>,
    channel: &str,
    name: &str,
    since: i64,
    timeout_secs: u64,
    allow_empty: bool,
    compact: bool,
) -> Result<(), CliError> {
    let socket = connect_chat(base, token, channel, name).await?;
    let (_writer, mut reader) = socket.split();
    let (last_id, history) = read_wait_ingress(&mut reader).await?;
    if last_id < since {
        return Err(chat_error(
            4,
            format!("gap: last_id {last_id} < since {since} (hub reiniciou?)"),
        ));
    }

    let mut seen: HashSet<i64> = HashSet::new();
    let mut printed = 0usize;
    let mut emit = |value: &serde_json::Value| -> bool {
        if let Some(object) = first_object(value) {
            if object.get("type").and_then(serde_json::Value::as_str) == Some("msg") {
                if let Ok(message) = parse_chat_message(object) {
                    if should_emit(message.id, since, &mut seen) {
                        print_chat_message(&message, compact);
                        return true;
                    }
                }
            }
        }
        false
    };

    for row in &history {
        if emit(row) {
            printed += 1;
        }
    }

    let deadline = Instant::now() + Duration::from_secs(timeout_secs);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        let Some(value) = next_ws_value_opt(&mut reader, remaining.into()).await? else {
            break;
        };
        if emit(&value) {
            printed += 1;
        }
    }

    if printed == 0 && !allow_empty {
        return Err(chat_error(5, "nenhuma mensagem"));
    }
    Ok(())
}

async fn run(cli: Cli) -> Result<(), CliError> {
    let base = resolve_base_url(&cli);
    let is_pipeline_run = matches!(
        &cli.command,
        Command::Pipeline {
            command: PipelineCommand::Run { .. }
        }
    );
    let mut token = resolve_token(&cli, &base);
    if is_pipeline_run {
        token = resolve_token_after_hub_ready(
            token,
            &base,
            HUB_HEALTH_BUDGET,
            HUB_HEALTH_INTERVAL,
            || resolve_token(&cli, &base),
        )
        .await?;
    }
    let compact = cli.json;
    match cli.command {
        Command::Hub { command } => match command {
            HubCommand::Status => {
                let value = request_json(&base, "/status", None, token.as_deref()).await?;
                print_json(&value, compact);
                Ok(())
            }
            HubCommand::Version { target } => {
                hub_version(&base, target.as_deref(), compact).await
            }
            HubCommand::Update {
                pipeline,
                target_version,
                commit,
                r#ref,
                environment,
                namespace,
                config,
                yes,
            } => {
                hub_update(
                    &base,
                    token.as_deref(),
                    &pipeline,
                    &target_version,
                    commit.as_deref(),
                    r#ref.as_deref(),
                    environment.as_deref(),
                    &namespace,
                    config.as_deref(),
                    yes,
                    compact,
                )
                .await
            }
        },
        Command::Config { command } => match command {
            ConfigCommand::Validate { file, namespace } => {
                validate_text(&read_config(&file)?, &namespace)
            }
            ConfigCommand::Plan {
                file,
                namespace,
                baseline,
            } => {
                let text = read_config(&file)?;
                validate_text(&text, &namespace)?;
                let before = match baseline {
                    Some(path) => read_config(&path)?,
                    None => String::new(),
                };
                let body = config_body(&namespace, &text, true);
                let value =
                    request_json(&base, "/config/plan", Some(body), token.as_deref()).await?;
                let output =
                    plan_output(&namespace, &before, &text, &value, compact).map_err(|err| {
                        CliError {
                            code: 1,
                            message: format!("diff error: {err}"),
                        }
                    })?;
                println!("{output}");
                Ok(())
            }
            ConfigCommand::Apply { file, namespace } => {
                let text = read_config(&file)?;
                validate_text(&text, &namespace)?;
                let body = config_body(&namespace, &text, false);
                let value =
                    request_json(&base, "/config/apply", Some(body), token.as_deref()).await?;
                print_json(&value, compact);
                Ok(())
            }
            ConfigCommand::Rollback { namespace } => {
                let body = serde_json::json!({ "namespace": namespace });
                let value =
                    request_json(&base, "/config/rollback", Some(body), token.as_deref()).await?;
                print_json(&value, compact);
                Ok(())
            }
            ConfigCommand::Status => {
                let value = request_json(&base, "/config/status", None, token.as_deref()).await?;
                print_json(&value, compact);
                Ok(())
            }
            ConfigCommand::Reload => {
                let secret = require_token(token.as_deref())?;
                // The route takes no body; an empty object keeps the request a plain POST.
                let (status, text) = request_raw(
                    &base,
                    "/config/reload",
                    Some(serde_json::json!({})),
                    Some(secret),
                )
                .await?;
                if !status.is_success() {
                    return Err(CliError {
                        code: 4,
                        message: http_error_message(status, &text, Some(secret)),
                    });
                }
                let value: serde_json::Value =
                    serde_json::from_str(&text).map_err(|err| CliError {
                        code: 1,
                        message: format!("invalid JSON response: {err}"),
                    })?;
                let report = reload_report(&value)?;
                if compact {
                    print_json(&value, true);
                } else {
                    println!("{}", reload_report_text(&report));
                }
                if report.failed.is_empty() {
                    Ok(())
                } else {
                    Err(CliError {
                        code: 5,
                        message: format!("reload parcial: falha em {}", report.failed.join(", ")),
                    })
                }
            }
        },
        Command::Pipeline { command } => match command {
            PipelineCommand::Run {
                slug,
                from,
                name,
                input,
                values,
                environment,
                detach,
            } => {
                pipeline_run(
                    &base,
                    token.as_deref(),
                    slug,
                    from,
                    name,
                    input,
                    values,
                    environment,
                    detach,
                    compact,
                )
                .await
            }
            PipelineCommand::Queue => pipeline_queue(&base, token.as_deref(), compact).await,
            PipelineCommand::Cancel { run_id } => {
                pipeline_cancel(&base, token.as_deref(), run_id, compact).await
            }
            PipelineCommand::Events {
                since,
                limit,
                pipeline,
                service,
                stack,
                environment,
                run_id,
                status,
                r#type,
                stage,
            } => {
                pipeline_events(
                    &base,
                    token.as_deref(),
                    &PipelineEventsArgs {
                        since,
                        limit,
                        pipeline,
                        service,
                        stack,
                        environment,
                        run_id,
                        status,
                        r#type,
                        stage,
                    },
                    compact,
                )
                .await
            }
            PipelineCommand::Subscriptions => {
                pipeline_subscriptions(&base, token.as_deref(), compact).await
            }
            PipelineCommand::Subscribe {
                channel_kind,
                channel,
                pipeline,
                service,
                stack,
                environment,
                run_id,
                status,
                types,
                secret_file,
                name,
                idempotency_key,
            } => {
                pipeline_subscribe(
                    &base,
                    token.as_deref(),
                    &PipelineSubscribeArgs {
                        channel_kind,
                        channel,
                        pipeline,
                        service,
                        stack,
                        environment,
                        run_id,
                        status,
                        types,
                        secret_file,
                        name,
                        idempotency_key,
                    },
                    compact,
                )
                .await
            }
            PipelineCommand::Unsubscribe { id } => {
                pipeline_unsubscribe(&base, token.as_deref(), id, compact).await
            }
        },
        Command::Update { command, yes, pipeline, config, environment, namespace } => match command {
            Some(UpdateCommand::Hub {
                pipeline,
                target_version,
                commit,
                r#ref,
                environment,
                namespace,
                config,
                yes,
            }) => {
                hub_update(
                    &base,
                    token.as_deref(),
                    &pipeline,
                    &target_version,
                    commit.as_deref(),
                    r#ref.as_deref(),
                    environment.as_deref(),
                    &namespace,
                    config.as_deref(),
                    yes,
                    compact,
                )
                .await
            }
            Some(UpdateCommand::Cli) => update_cli_status(compact),
            Some(UpdateCommand::Source { name, force }) => {
                update_source(&base, token.as_deref(), name, force, compact).await
            }
            None => {
                update_all(&base, token.as_deref(), &pipeline, config.as_deref(), &environment, &namespace, yes, compact).await
            }
        },
        Command::Chat { command } => match command {
            ChatCommand::Send {
                channel,
                name,
                text,
                to,
            } => {
                publish_and_wait(
                    &base,
                    token.as_deref(),
                    &channel,
                    &name,
                    &text,
                    to.as_deref(),
                    compact,
                )
                .await
            }
            ChatCommand::Stream {
                channel,
                name,
                since,
                ack,
            } => stream_channel(&base, token.as_deref(), &channel, &name, since, ack).await,
            ChatCommand::Announce { channel, name } => {
                let text = format!("[presenca] {name} conectado");
                publish_and_wait(
                    &base,
                    token.as_deref(),
                    &channel,
                    &name,
                    &text,
                    None,
                    compact,
                )
                .await
            }
            ChatCommand::Ping { channel, name } => {
                let socket = connect_chat(&base, token.as_deref(), &channel, &name).await?;
                let (mut writer, mut reader) = socket.split();
                let _history = read_ingress(&mut reader).await?;
                let started = Instant::now();
                writer
                    .send(WsMessage::Text(r#"{"type":"ping"}"#.into()))
                    .await
                    .map_err(|err| chat_error(4, format!("falha ao enviar ping: {err}")))?;
                loop {
                    let value = next_ws_value(&mut reader, StdDuration::from_secs(5)).await?;
                    if let Some(object) = first_object(&value) {
                        if object.get("type").and_then(serde_json::Value::as_str) == Some("pong") {
                            let latency = started.elapsed().as_millis();
                            if compact {
                                print_json(
                                    &serde_json::json!({"type": "pong", "latency_ms": latency}),
                                    true,
                                );
                            } else {
                                println!("pong {latency} ms");
                            }
                            return Ok(());
                        }
                    }
                }
            }
            ChatCommand::Wait {
                channel,
                name,
                since,
                timeout,
                allow_empty,
            } => {
                wait_messages(
                    &base,
                    token.as_deref(),
                    &channel,
                    &name,
                    since,
                    timeout,
                    allow_empty,
                    compact,
                )
                .await
            }
            ChatCommand::Join {
                channel,
                name,
                timeout: wait,
            } => {
                let socket = connect_chat(&base, token.as_deref(), &channel, &name).await?;
                let (_writer, mut reader) = socket.split();
                let history = read_ingress(&mut reader).await?;
                for row in &history {
                    if let Some(object) = first_object(row) {
                        if object.get("type").and_then(serde_json::Value::as_str) == Some("msg") {
                            if let Ok(message) = parse_chat_message(object) {
                                print_chat_message(&message, compact);
                            }
                        }
                    }
                }
                let deadline = wait.map(|seconds| Instant::now() + Duration::from_secs(seconds));
                loop {
                    let wait_for = match deadline {
                        Some(deadline) => {
                            let remaining = deadline.saturating_duration_since(Instant::now());
                            if remaining.is_zero() {
                                return Ok(());
                            }
                            remaining.into()
                        }
                        None => StdDuration::from_secs(3600),
                    };
                    let value = next_ws_value(&mut reader, wait_for).await?;
                    if let Some(object) = first_object(&value) {
                        if object.get("type").and_then(serde_json::Value::as_str) == Some("msg") {
                            if let Ok(message) = parse_chat_message(object) {
                                print_chat_message(&message, compact);
                            }
                        }
                    }
                }
            }
        },
        Command::Mdns { command } => match command {
            MdnsCommand::Address { name } => {
                let secret = require_token(token.as_deref())?;
                let value =
                    request_json(&base, &mdns_address_path(&name), None, Some(secret)).await?;
                if compact {
                    print_json(&value, true);
                } else {
                    println!("{}", mdns_address_line(&value)?);
                }
                Ok(())
            }
        },
        Command::Nginx { peer, command } => {
            let secret = require_token(token.as_deref())?;
            match command {
                NginxCommand::Status => {
                    let value = request_json(
                        &base,
                        &nginx_status_path(peer.as_deref()),
                        None,
                        Some(secret),
                    )
                    .await?;
                    if compact {
                        print_json(&value, true);
                    } else {
                        println!("{}", nginx_status_text(&value)?);
                    }
                    Ok(())
                }
                NginxCommand::Plan => {
                    let body = nginx_action_body(peer.as_deref());
                    let value =
                        request_json(&base, "/nginx/plan", Some(body), Some(secret)).await?;
                    if compact {
                        print_json(&value, true);
                    } else {
                        println!("{}", nginx_plan_text(&value)?);
                    }
                    Ok(())
                }
                NginxCommand::Apply => {
                    let body = nginx_action_body(peer.as_deref());
                    let value =
                        request_json(&base, "/nginx/apply", Some(body), Some(secret)).await?;
                    if compact {
                        print_json(&value, true);
                    } else {
                        println!("{}", nginx_apply_text(&value)?);
                    }
                    Ok(())
                }
            }
        }
    }
}

#[tokio::main]
async fn main() {
    if let Err(err) = run(Cli::parse()).await {
        eprintln!("{}", err.message);
        std::process::exit(err.code);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_version_strips_v_prefix() {
        assert_eq!(normalize_version("v1.2.3"), "1.2.3");
        assert_eq!(normalize_version("V1.2.3"), "1.2.3");
        assert_eq!(normalize_version("1.2.3"), "1.2.3");
        assert_eq!(normalize_version("  v1.2.3  "), "1.2.3");
    }

    #[test]
    fn compare_versions_equal() {
        let (cmp, avail, reason) = compare_versions("1.17.1", "v1.17.1");
        assert_eq!(cmp, "up_to_date");
        assert!(!avail);
        assert!(reason.is_none());
    }

    #[test]
    fn compare_versions_outdated() {
        let (cmp, avail, reason) = compare_versions("1.17.0", "1.17.1");
        assert_eq!(cmp, "outdated");
        assert!(avail);
        assert!(reason.is_none());
    }

    #[test]
    fn compare_versions_empty_is_not_comparable() {
        let (cmp, avail, reason) = compare_versions("", "1.0.0");
        assert_eq!(cmp, "not_comparable");
        assert!(!avail);
        assert_eq!(reason.as_deref(), Some("empty version"));
    }

    #[test]
    fn hub_update_requires_yes_confirmation() {
        let err = hub_update_confirmation_error();
        assert_eq!(err.code, 2);
        assert!(err.message.contains("--yes"));
    }

    #[test]
    fn build_hub_update_body_maps_release_inputs() {
        let body = build_hub_update_body(
            "1.17.1",
            Some("eb7ae792bcb752ee6a3c87dc4fbba19c8192affd"),
            Some("main"),
            Some("release"),
        );
        assert_eq!(body["environment"], "release");
        assert_eq!(body["inputs"]["PIPELINE_RELEASE_VERSION"], "1.17.1");
        assert_eq!(body["inputs"]["PIPELINE_RELEASE_CHANNEL"], "stable");
        assert_eq!(
            body["inputs"]["PIPELINE_RELEASE_COMMIT"],
            "eb7ae792bcb752ee6a3c87dc4fbba19c8192affd"
        );
        assert_eq!(body["inputs"]["PIPELINE_RELEASE_REF"], "main");
    }

    #[test]
    fn build_hub_update_body_omits_optional_fields() {
        let body = build_hub_update_body("1.17.1", None, None, None);
        assert_eq!(body["inputs"]["PIPELINE_RELEASE_VERSION"], "1.17.1");
        assert_eq!(body["inputs"]["PIPELINE_RELEASE_CHANNEL"], "stable");
        assert!(body.get("environment").is_none());
        assert!(body["inputs"].get("PIPELINE_RELEASE_COMMIT").is_none());
        assert!(body["inputs"].get("PIPELINE_RELEASE_REF").is_none());
    }

    #[test]
    fn build_hub_update_nerv_run_body_targets_pipeline_with_config() {
        let body = build_hub_update_nerv_run_body(
            "anime2",
            "{\"version\":1}",
            "nervature-release",
            "1.17.2",
            Some("abc123"),
            Some("main"),
            Some("release"),
        );
        assert_eq!(body["namespace"], "anime2");
        assert_eq!(body["config"], "{\"version\":1}");
        assert_eq!(body["pipeline"], "nervature-release");
        assert_eq!(body["input"]["environment"], "release");
        assert_eq!(body["input"]["inputs"]["PIPELINE_RELEASE_VERSION"], "1.17.2");
        assert_eq!(body["input"]["inputs"]["PIPELINE_RELEASE_COMMIT"], "abc123");
        assert_eq!(body["input"]["inputs"]["PIPELINE_RELEASE_REF"], "main");
    }


    const BEFORE: &str =
        "version: 1\nnamespace: anime2\ntopics:\n  anime.downloaded: {}\n  anime.legacy: {}\n";
    const AFTER: &str =
        "version: 1\nnamespace: anime2\ntopics:\n  anime.downloaded: {}\n  anime.registry: {}\n";

    const PIPELINE_MANIFEST: &str = r#"{
  "version": 1,
  "namespace": "anime2",
  "pipelines": [{"slug": "anime-tracker", "name": "Anime tracker", "stages": [{"name": "capture", "command": "pipeline-capture"}]}]
}"#;

    fn serve_once(body: &'static [u8], with_length: bool) -> String {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf);
                let headers = if with_length {
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                        body.len()
                    )
                } else {
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\nconnection: close\r\n\r\n"
                        .to_string()
                };
                let _ = stream.write_all(headers.as_bytes());
                let _ = stream.write_all(body);
                let _ = stream.flush();
            }
        });
        format!("http://{addr}/nerv.json")
    }

    /// Fake `/health` server in the `serve_once` pattern: with a delay the port
    /// stays closed until the delay elapses (probes get connection refused);
    /// without one the listener is already bound when the URL is returned.
    /// Serves `statuses` in order (the last one repeats) and records hits and
    /// the last request so tests can pin retry behaviour and token absence.
    fn serve_health_plan(
        delay: StdDuration,
        statuses: &[u16],
    ) -> (
        String,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
        std::sync::Arc<std::sync::Mutex<String>>,
    ) {
        use std::io::{Read, Write};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex};
        let requests = Arc::new(Mutex::new(String::new()));
        let hits = Arc::new(AtomicUsize::new(0));
        let (port, ready_listener) = if delay.is_zero() {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind health fake");
            let port = listener.local_addr().expect("addr").port();
            (port, Some(listener))
        } else {
            let port = {
                let listener =
                    std::net::TcpListener::bind("127.0.0.1:0").expect("reserve health port");
                listener.local_addr().expect("addr").port()
            };
            (port, None)
        };
        let statuses: Vec<u16> = statuses.to_vec();
        let thread_requests = Arc::clone(&requests);
        let thread_hits = Arc::clone(&hits);
        std::thread::spawn(move || {
            let listener = match ready_listener {
                Some(listener) => listener,
                None => {
                    std::thread::sleep(delay);
                    match std::net::TcpListener::bind(("127.0.0.1", port)) {
                        Ok(listener) => listener,
                        Err(_) => return,
                    }
                }
            };
            let _ = listener.set_nonblocking(true);
            let deadline = std::time::Instant::now() + StdDuration::from_secs(10);
            let mut index = 0usize;
            while std::time::Instant::now() < deadline {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let mut buf = [0u8; 2048];
                        let read = stream.read(&mut buf).unwrap_or(0);
                        if let Ok(mut captured) = thread_requests.lock() {
                            *captured = String::from_utf8_lossy(&buf[..read]).into_owned();
                        }
                        thread_hits.fetch_add(1, Ordering::SeqCst);
                        let status = if statuses.is_empty() {
                            200
                        } else {
                            statuses[index.min(statuses.len() - 1)]
                        };
                        index += 1;
                        let reason = match status {
                            200 => "OK",
                            503 => "Service Unavailable",
                            _ => "Other",
                        };
                        let body: &[u8] = if (200..300).contains(&status) {
                            br#"{"status":"ok"}"#
                        } else {
                            b"{}"
                        };
                        let headers = format!(
                            "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(headers.as_bytes());
                        let _ = stream.write_all(body);
                        let _ = stream.flush();
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(StdDuration::from_millis(5));
                    }
                    Err(_) => {
                        std::thread::sleep(StdDuration::from_millis(5));
                    }
                }
            }
        });
        (format!("http://127.0.0.1:{port}"), hits, requests)
    }

    fn closed_port_base() -> String {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve closed port");
        let addr = listener.local_addr().expect("addr");
        drop(listener);
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn wait_for_hub_health_retries_until_delayed_hub_answers_health() {
        // Antes/durante: port closed for >=600ms (connection refused); depois: 200.
        let (base, _hits, request) = serve_health_plan(StdDuration::from_millis(650), &[200]);
        let started = std::time::Instant::now();
        wait_for_hub_health(&base, Duration::from_secs(5), Duration::from_millis(50))
            .await
            .expect("delayed hub must become healthy within the budget");
        assert!(
            started.elapsed() >= StdDuration::from_millis(600),
            "respondeu antes do atraso do fake: {:?}",
            started.elapsed()
        );
        let captured = request.lock().expect("captured request").clone();
        assert!(
            captured.starts_with("GET /health "),
            "sonda deve ser GET /health: {captured}"
        );
        assert!(
            !captured.to_ascii_lowercase().contains("x-mesh-token"),
            "sonda nao pode enviar token: {captured}"
        );
    }

    #[tokio::test]
    async fn wait_for_hub_health_times_out_naming_budget_against_closed_port() {
        let base = closed_port_base();
        let started = std::time::Instant::now();
        let err = wait_for_hub_health(&base, Duration::from_millis(300), Duration::from_millis(50))
            .await
            .expect_err("closed port must exhaust the budget");
        assert_eq!(err.code, 4, "codigo de rede: {}", err.message);
        assert!(
            err.message.contains(&base),
            "erro deve nomear a base {base}: {}",
            err.message
        );
        assert!(
            err.message.contains("300ms"),
            "erro deve nomear o orcamento: {}",
            err.message
        );
        assert!(
            err.message.to_ascii_lowercase().contains("refused"),
            "erro deve nomear o ultimo erro (connection refused): {}",
            err.message
        );
        assert!(
            started.elapsed() < StdDuration::from_secs(2),
            "orcamento curto nao pode estourar para o timeout por tentativa: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn wait_for_hub_health_retries_non_2xx_until_ready() {
        // Durante: 503; depois: 200 (exactly two probes reach the fake).
        let (base, hits, _request) = serve_health_plan(StdDuration::ZERO, &[503, 200]);
        wait_for_hub_health(&base, Duration::from_secs(5), Duration::from_millis(50))
            .await
            .expect("503 then 200 must become healthy");
        assert_eq!(
            hits.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "deve sondar de novo apos o 503 e parar no 200"
        );
    }

    #[tokio::test]
    async fn wait_for_hub_health_ready_hub_needs_single_probe_without_sleep() {
        // Hub ja pronto: uma sonda so, sem sleep artificial de um intervalo.
        let (base, hits, _request) = serve_health_plan(StdDuration::ZERO, &[200]);
        let started = std::time::Instant::now();
        wait_for_hub_health(&base, Duration::from_secs(5), Duration::from_millis(500))
            .await
            .expect("ready hub must pass on the first probe");
        assert!(
            started.elapsed() < StdDuration::from_millis(500),
            "hub pronto nao pode esperar um intervalo: {:?}",
            started.elapsed()
        );
        assert_eq!(
            hits.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "hub pronto deve receber exatamente uma sonda"
        );
    }

    #[tokio::test]
    async fn resolve_token_after_hub_ready_reresolves_when_initial_token_absent() {
        // ANTES (instante zero): o hub ainda nao subiu e nao ha arquivo de token
        // no HOME temporario — a resolucao inicial vem vazia.
        let dir = tempfile::tempdir().expect("tempdir");
        let home = dir.path();
        let token_file = home.join(".local/state/nervature/mesh-token");
        let (base, hits, request) = serve_health_plan(StdDuration::from_millis(650), &[200]);
        let initial = resolve_token_from(None, None, &base, None, Some(home), None);
        assert_eq!(initial, None, "ANTES: token ausente no instante zero");

        // DURANTE a espera: a porta segue fechada ate 650ms, mas o hub
        // provisiona o arquivo de token aos 300ms.
        let writer_file = token_file.clone();
        std::thread::spawn(move || {
            std::thread::sleep(StdDuration::from_millis(300));
            if let Some(parent) = writer_file.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            let _ = std::fs::write(&writer_file, "token-provisionado-durante-a-espera\n");
        });

        let started = std::time::Instant::now();
        let resolved = resolve_token_after_hub_ready(
            initial,
            &base,
            Duration::from_secs(5),
            Duration::from_millis(50),
            || resolve_token_from(None, None, &base, None, Some(home), None),
        )
        .await
        .expect("hub atrasado deve ficar pronto dentro do orcamento");

        // DEPOIS: o token so existe porque foi re-resolvido apos a espera.
        assert_eq!(
            resolved.as_deref(),
            Some("token-provisionado-durante-a-espera"),
            "token provisionado durante a espera deve resolver depois dela"
        );
        assert!(
            started.elapsed() >= StdDuration::from_millis(600),
            "resolucao nao pode preceder o health atrasado do fake: {:?}",
            started.elapsed()
        );
        assert!(
            hits.load(std::sync::atomic::Ordering::SeqCst) >= 1,
            "a espera deve ter sondado GET /health"
        );
        let captured = request.lock().expect("captured request").clone();
        assert!(
            captured.starts_with("GET /health "),
            "sonda deve ser GET /health: {captured}"
        );
        assert!(
            !captured.to_ascii_lowercase().contains("x-mesh-token"),
            "sonda nao pode enviar token: {captured}"
        );
    }

    #[tokio::test]
    async fn resolve_token_after_hub_ready_keeps_present_token_without_waiting() {
        // Token presente (flag/env ja venceram na resolucao inicial): nenhuma
        // sonda — a base e uma porta fechada, qualquer espera estouraria o
        // orcamento curto e o resolvedor nao pode ser chamado de novo.
        let base = closed_port_base();
        let resolve_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = std::sync::Arc::clone(&resolve_calls);
        let started = std::time::Instant::now();
        let resolved = resolve_token_after_hub_ready(
            Some("flag-val".to_string()),
            &base,
            Duration::from_millis(300),
            Duration::from_millis(50),
            move || {
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                None
            },
        )
        .await
        .expect("token presente nao pode esperar o hub");

        assert_eq!(resolved.as_deref(), Some("flag-val"));
        assert_eq!(
            resolve_calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "re-resolucao nao pode rodar com token presente"
        );
        assert!(
            started.elapsed() < StdDuration::from_millis(300),
            "token presente nao pode esperar um orcamento de health: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn fetch_manifest_streams_with_the_512k_cap() {
        // Chunked/closed response (no content-length): the cap must hold while streaming.
        static BIG: &[u8] = &[b'a'; 600 * 1024];
        let url = serve_once(BIG, false);
        let err = fetch_manifest(&url).await.expect_err("oversized source");
        assert_eq!(err.code, 4);
        assert!(err.message.contains("too large"), "{}", err.message);

        // Positive control: a small body without content-length still parses.
        static SMALL: &[u8] = br#"{"version":1,"namespace":"anime2"}"#;
        let url = serve_once(SMALL, false);
        let text = fetch_manifest(&url).await.expect("small source");
        assert!(text.contains("anime2"), "{text}");
    }

    #[test]
    fn pipeline_body_local_mode_omits_source_and_name() {
        let cfg = nervature::repo_config::parse(PIPELINE_MANIFEST).expect("manifest");
        let body = nerv_run_body(
            &cfg,
            PIPELINE_MANIFEST,
            "anime-tracker",
            None,
            None,
            &BTreeMap::new(),
            None,
        )
        .expect("local body");
        assert_eq!(body["namespace"], "anime2");
        assert_eq!(body["config"], PIPELINE_MANIFEST);
        assert_eq!(body["pipeline"], "anime-tracker");
        assert!(body.get("source").is_none(), "body: {body}");
        assert!(body.get("name").is_none(), "body: {body}");
        assert!(body.get("input").is_none(), "body sem inputs mudou: {body}");
    }

    #[test]
    fn pipeline_body_remote_mode_sends_canonical_source_and_name() {
        let cfg = nervature::repo_config::parse(PIPELINE_MANIFEST).expect("manifest");
        let spec = nervature::routes::parse_nerv_source(
            "https://github.com/ravileal/nervature@v1:stacks/nerv.json",
        )
        .expect("spec");

        let body = nerv_run_body(
            &cfg,
            PIPELINE_MANIFEST,
            "anime-tracker",
            Some(&spec),
            None,
            &BTreeMap::new(),
            None,
        )
        .expect("remote body");
        assert_eq!(
            body["source"],
            "https://raw.githubusercontent.com/ravileal/nervature/v1/stacks/nerv.json"
        );
        assert_eq!(body["name"], "anime-tracker", "default name = slug");

        let body = nerv_run_body(
            &cfg,
            PIPELINE_MANIFEST,
            "anime-tracker",
            Some(&spec),
            Some("anime2-prod".to_string()),
            &BTreeMap::new(),
            None,
        )
        .expect("remote body with name");
        assert_eq!(body["name"], "anime2-prod");

        // Negative: name without a source is a local config error, not a body field.
        let err = nerv_run_body(
            &cfg,
            PIPELINE_MANIFEST,
            "anime-tracker",
            None,
            Some("anime2-prod".to_string()),
            &BTreeMap::new(),
            None,
        )
        .expect_err("name without source must fail");
        assert_eq!(err.code, 3);
    }

    #[test]
    fn pipeline_slug_resolution_requires_exactly_one_declared() {
        let single = nervature::repo_config::parse(PIPELINE_MANIFEST).expect("manifest");
        assert_eq!(
            resolve_pipeline_slug(&single, None).expect("single"),
            "anime-tracker"
        );
        assert_eq!(
            resolve_pipeline_slug(&single, Some("explicit".to_string())).expect("explicit"),
            "explicit"
        );

        let two = nervature::repo_config::parse(
            r#"{"version":1,"namespace":"anime2","pipelines":[
                {"slug":"a","name":"A","stages":[{"name":"s","command":"pipeline-capture"}]},
                {"slug":"b","name":"B","stages":[{"name":"s","command":"pipeline-capture"}]}
            ]}"#,
        )
        .expect("manifest");
        let err = resolve_pipeline_slug(&two, None).expect_err("ambiguous");
        assert_eq!(err.code, 3);
        assert!(err.message.contains("a, b"), "{}", err.message);

        let none = nervature::repo_config::parse(r#"{"version":1,"namespace":"anime2"}"#)
            .expect("manifest");
        let err = resolve_pipeline_slug(&none, None).expect_err("no pipeline");
        assert_eq!(err.code, 3);
        assert!(err.message.contains("no pipeline"), "{}", err.message);
    }

    #[test]
    fn diff_renderer_shows_namespace_sections_and_signals() {
        let out = render_diff("anime2", BEFORE, AFTER).expect("diff");
        assert!(
            out.contains("# namespace: anime2"),
            "falta o namespace: {out}"
        );
        assert!(out.contains("## topics"), "falta a seção topics: {out}");
        assert!(
            out.contains("+ topic:anime.registry"),
            "falta o sinal +: {out}"
        );
        // M1: caminho de remoção afirmado com um topic que existe no BEFORE e não no AFTER.
        assert!(
            out.contains("- topic:anime.legacy"),
            "falta o sinal -: {out}"
        );
        // M2: negativa real — anime.legacy existe no BEFORE, some no AFTER e não pode ser adicionado.
        assert!(
            !out.contains("+ topic:anime.legacy"),
            "tópico removido não pode aparecer como adicionado: {out}"
        );
        // Inalterado não entra no diff em nenhum sinal.
        assert!(
            !out.contains("topic:anime.downloaded"),
            "tópico inalterado não pode aparecer: {out}"
        );
        // Determinismo: remoções vêm antes das adições dentro da seção.
        let removed_at = out.find("- topic:anime.legacy").expect("linha -");
        let added_at = out.find("+ topic:anime.registry").expect("linha +");
        assert!(removed_at < added_at, "ordem não determinística: {out}");
    }

    const VALID: &str = "version: 1\nnamespace: anime2\ntopics:\n  anime.downloaded: {}\n";

    #[test]
    fn validate_accepts_matching_namespace() {
        assert!(validate_text(VALID, "anime2").is_ok());
    }

    #[test]
    fn validate_rejects_namespace_mismatch_with_exit_code_3() {
        let err = validate_text(VALID, "outro").expect_err("namespace divergente deve falhar");
        assert_eq!(err.code, 3, "código de config inválida: {}", err.message);
        assert!(
            err.message.contains("namespace mismatch"),
            "erro claro: {}",
            err.message
        );
    }

    #[test]
    fn validate_rejects_invalid_config_with_exit_code_3() {
        let err = validate_text("version: 2\nnamespace: anime2\n", "anime2")
            .expect_err("config com versão inválida deve falhar");
        assert_eq!(err.code, 3, "código de config inválida: {}", err.message);
    }

    #[test]
    fn usage_error_is_rejected_with_clap_code_2() {
        let err = Cli::try_parse_from(["nervature-cli", "config", "bogus"])
            .expect_err("subcomando inexistente deve falhar");
        assert_eq!(err.kind(), clap::error::ErrorKind::InvalidSubcommand);
        assert!(err.use_stderr(), "erro de uso deve ir para stderr");
    }

    #[test]
    fn help_describes_every_command() {
        let help = Cli::command().render_help().to_string();
        let mut root = Cli::command();
        let config_help = root
            .find_subcommand_mut("config")
            .expect("config é subcomando")
            .render_help()
            .to_string();
        let both = format!("{help}\n{config_help}");
        for token in [
            "hub", "config", "plan", "apply", "rollback", "validate", "status", "chat", "mdns",
        ] {
            assert!(both.contains(token), "--help não documenta {token}");
        }
    }

    #[test]
    fn plan_body_is_always_dry_run_and_never_prunes() {
        let body = config_body("anime2", "version: 1\n", true);
        assert_eq!(body["namespace"], "anime2");
        assert_eq!(body["config"], "version: 1\n");
        assert_eq!(body["dry_run"], true, "/config/plan é sempre dry-run");
        assert_eq!(body["prune"], false, "/config/plan nunca prune");
    }

    #[tokio::test]
    async fn invalid_base_url_maps_to_network_code_4_without_leaking_token() {
        let err = request_json("not a url", "/status", None, Some("TOKEN_SEGREDO"))
            .await
            .expect_err("base URL inválida deve falhar");
        assert_eq!(err.code, 4, "código de rede/HTTP: {}", err.message);
        assert!(
            !err.message.contains("TOKEN_SEGREDO"),
            "token vazou na mensagem: {}",
            err.message
        );
    }

    #[test]
    fn validate_does_not_double_prefix_parse_errors() {
        // M3: repo_config::parse já prefixa; o CLI não pode repetir "invalid config:".
        let err = validate_text("{", "anime2").expect_err("JSON inválido deve falhar");
        assert_eq!(err.code, 3, "código de config inválida: {}", err.message);
        assert!(
            err.message.starts_with("invalid config:"),
            "{}",
            err.message
        );
        assert!(
            !err.message.contains("invalid config: invalid config:"),
            "prefixo duplicado: {}",
            err.message
        );
    }

    #[test]
    fn json_output_is_deterministic_and_drops_volatile_keys() {
        let raw = serde_json::json!({
            "hub": {"checked_at": "2026-12-08T18:00:00Z", "name": "host"},
            "stats": {"attempts_total": 7, "last_event_at": "2026-12-08T18:01:00Z"},
            "z": 1,
            "a": 2
        });
        let first = serde_json::to_string(&canonical_json(&redact_json(&raw))).unwrap();
        let second = serde_json::to_string(&canonical_json(&redact_json(&raw))).unwrap();
        assert_eq!(first, second, "mesma entrada deve gerar bytes idênticos");
        assert!(!first.contains("checked_at"), "timestamp vazou: {first}");
        assert!(!first.contains("last_event_at"), "timestamp vazou: {first}");
        assert!(
            first.contains("attempts_total"),
            "campo estável removido: {first}"
        );
        assert!(
            first.find("\"a\"") < first.find("\"z\""),
            "chaves não ordenadas: {first}"
        );
    }

    #[test]
    fn secret_is_redacted_in_json() {
        let raw = serde_json::json!({
            "secret": "Bearer abc",
            "nested": {"token": "abc123", "safe": "ok"}
        });
        let out = redact_json(&raw).to_string();
        assert!(!out.contains("Bearer abc"), "secret vazou: {out}");
        assert!(!out.contains("abc123"), "token vazou: {out}");
        assert!(out.contains("REDACTED"), "sem marcação de redação: {out}");
    }

    #[test]
    fn secret_is_redacted_in_diff_text() {
        let out = redact_text("secret: Bearer abc\ntoken: abc123\n");
        assert!(!out.contains("Bearer abc"), "secret vazou: {out}");
        assert!(!out.contains("abc123"), "token vazou: {out}");
        assert!(out.contains("REDACTED"), "sem marcação de redação: {out}");
    }

    #[test]
    fn json_diff_has_stable_keys_and_is_repeatable() {
        let first = json_diff("anime2", BEFORE, AFTER).expect("json diff");
        let second = json_diff("anime2", BEFORE, AFTER).expect("json diff");
        assert_eq!(first.to_string(), second.to_string());
        assert_eq!(first["namespace"], "anime2");
        for key in ["topics", "activities", "pipelines"] {
            assert!(first.get(key).is_some(), "falta a chave {key}");
        }
    }

    #[test]
    fn plan_and_apply_bodies_are_not_interchangeable() {
        let plan = config_body("anime2", "version: 1\n", true);
        let apply = config_body("anime2", "version: 1\n", false);
        assert_ne!(plan, apply, "plan e apply não podem ser o mesmo pedido");
        assert_eq!(plan["dry_run"], true);
        assert_eq!(apply["dry_run"], false);
        assert_eq!(plan["prune"], false);
        assert_eq!(apply["prune"], false);
    }

    #[test]
    fn cli_debug_never_exposes_token() {
        let cli =
            Cli::try_parse_from(["nervature-cli", "--token", "TOKEN_SEGREDO", "hub", "status"])
                .expect("cli válida");
        let debug = format!("{cli:?}");
        assert!(
            !debug.contains("TOKEN_SEGREDO"),
            "Debug vazou token: {debug}"
        );
    }

    #[test]
    fn plan_output_emits_diff_in_production_path() {
        let report = serde_json::json!({"namespace": "anime2", "dry_run": true, "changed": false});
        let out = plan_output("anime2", BEFORE, AFTER, &report, false).expect("saída do plan");
        assert!(out.contains("# namespace: anime2"), "diff ausente: {out}");
        assert!(
            out.contains("+ topic:anime.registry"),
            "adição ausente: {out}"
        );
        assert!(
            out.contains("- topic:anime.legacy"),
            "remoção ausente: {out}"
        );
        assert!(
            out.contains("\"dry_run\": true"),
            "relatório ausente: {out}"
        );
    }

    #[test]
    fn plan_output_json_emits_structured_diff() {
        let report = serde_json::json!({"changed": false});
        let out = plan_output("anime2", BEFORE, AFTER, &report, true).expect("saída json");
        assert!(
            out.contains("\"topics\""),
            "diff estruturado ausente: {out}"
        );
        assert!(out.contains("\"added\""), "lista added ausente: {out}");
        assert!(out.contains("\"removed\""), "lista removed ausente: {out}");
    }

    #[test]
    fn redact_text_covers_secrets_embedded_in_names() {
        let out = redact_text("+ topic:foo.secret=Bearer abc\n- activity:token:abc123\n");
        assert!(!out.contains("Bearer abc"), "secret embutido vazou: {out}");
        assert!(!out.contains("abc123"), "token embutido vazou: {out}");
        assert!(out.contains("REDACTED"), "sem redação: {out}");
    }

    #[test]
    fn redact_json_redacts_non_string_values() {
        let raw = serde_json::json!({"token": 12345, "secret": {"k": "v"}, "safe": 1});
        let out = redact_json(&raw).to_string();
        assert!(!out.contains("12345"), "número sensível vazou: {out}");
        assert!(!out.contains("\"v\""), "objeto sensível vazou: {out}");
        assert!(out.contains("\"safe\":1"), "campo seguro alterado: {out}");
    }

    #[test]
    fn json_output_bytes_match_for_same_stable_keys() {
        let first = serde_json::json!({"hub": {"checked_at": "1", "name": "host"}, "n": 1});
        let second = serde_json::json!({"hub": {"checked_at": "2", "name": "host"}, "n": 1});
        assert_eq!(
            format_json(&first, true),
            format_json(&second, true),
            "--json real não foi determinístico"
        );
    }

    #[test]
    fn volatile_allowlist_preserves_stable_keys() {
        let raw = serde_json::json!({"format": "yaml", "checked_at": "1", "uptime_s": 9});
        let out = format_json(&raw, true);
        assert!(
            out.contains("\"format\":\"yaml\""),
            "chave estável removida: {out}"
        );
        assert!(!out.contains("checked_at"), "timestamp vazou: {out}");
        assert!(
            !out.contains("uptime_s"),
            "uptime muda entre execuções: {out}"
        );
    }

    #[test]
    fn http_error_sanitizes_token_in_body() {
        let err = http_error_message(
            reqwest::StatusCode::UNAUTHORIZED,
            "{\"error\":\"bad TOKEN_SEGREDO\"}",
            Some("TOKEN_SEGREDO"),
        );
        assert!(!err.contains("TOKEN_SEGREDO"), "token vazou: {err}");
        assert!(err.contains("***REDACTED***"), "sem redação: {err}");
    }

    #[test]
    fn root_help_lists_short_hub_alias() {
        let help = Cli::command().render_help().to_string();
        assert!(help.contains("[alias: h]"), "alias h->hub ausente: {help}");
    }

    #[test]
    fn config_help_lists_all_short_aliases() {
        let mut root = Cli::command();
        let help = root
            .find_subcommand_mut("config")
            .expect("config é subcomando")
            .render_help()
            .to_string();
        for alias in ["st", "p", "a", "rb", "v"] {
            let expected = format!("[alias: {alias}]");
            assert!(help.contains(&expected), "alias {alias} ausente: {help}");
        }
    }

    #[test]
    fn mdns_path_encodes_name_and_never_carries_the_token() {
        assert_eq!(
            mdns_address_path("plex"),
            "/mdns/address?name=plex",
            "nome simples não muda"
        );
        assert_eq!(
            mdns_address_path("a b/c?d"),
            "/mdns/address?name=a%20b%2Fc%3Fd",
            "nome precisa ir codificado"
        );
        assert!(
            !mdns_address_path("plex").contains("token"),
            "token não pode entrar na query"
        );
    }

    #[test]
    fn mdns_line_requires_fqdn_and_address() {
        let ok = serde_json::json!({
            "name": "plex",
            "fqdn": "plex.ravipc-cachy.local",
            "address": "192.168.1.12",
            "domain": "ravipc-cachy.local"
        });
        assert_eq!(
            mdns_address_line(&ok).expect("contrato completo"),
            "plex.ravipc-cachy.local 192.168.1.12"
        );

        for broken in [
            serde_json::json!({"name": "plex", "address": "192.168.1.12"}),
            serde_json::json!({"fqdn": "plex.ravipc-cachy.local"}),
            serde_json::json!({"fqdn": "  ", "address": "192.168.1.12"}),
            serde_json::json!({"fqdn": 1, "address": "192.168.1.12"}),
        ] {
            let err = mdns_address_line(&broken).expect_err("contrato incompleto falha");
            assert_eq!(err.code, 1, "protocolo inválido: {}", err.message);
            assert!(
                err.message.contains("fqdn") && err.message.contains("address"),
                "{}",
                err.message
            );
        }
    }

    #[test]
    fn mdns_requires_a_non_empty_token() {
        for missing in [None, Some(""), Some("   ")] {
            let err = require_token(missing).expect_err("token ausente é config inválida");
            assert_eq!(err.code, 3, "{}", err.message);
        }
        assert_eq!(
            require_token(Some("segredo")).expect("token válido"),
            "segredo"
        );
    }

    #[test]
    fn short_aliases_parse_to_the_same_commands_as_long_names() {
        for args in [
            vec!["nervature-cli", "h", "st"],
            vec!["nervature-cli", "cfg", "st"],
            vec![
                "nervature-cli",
                "cfg",
                "p",
                "f.yml",
                "--namespace",
                "couple-finance",
            ],
            vec![
                "nervature-cli",
                "cfg",
                "a",
                "f.yml",
                "--namespace",
                "couple-finance",
            ],
            vec![
                "nervature-cli",
                "cfg",
                "rb",
                "--namespace",
                "couple-finance",
            ],
            vec![
                "nervature-cli",
                "cfg",
                "v",
                "f.yml",
                "--namespace",
                "couple-finance",
            ],
        ] {
            assert!(
                Cli::try_parse_from(args.clone()).is_ok(),
                "alias falhou: {args:?}"
            );
        }
    }

    fn input_pipeline(json: &str) -> nervature::routes::PipelineConfig {
        serde_json::from_str(json).expect("fixture de pipeline com inputs")
    }

    #[test]
    fn pipeline_body_carries_inputs_under_input_inputs() {
        let cfg = nervature::repo_config::parse(PIPELINE_MANIFEST).expect("manifest");
        let inputs = BTreeMap::from([
            ("CLIP".to_string(), "anime-01".to_string()),
            ("TOKEN".to_string(), "real".to_string()),
        ]);
        let body = nerv_run_body(
            &cfg,
            PIPELINE_MANIFEST,
            "anime-tracker",
            None,
            None,
            &inputs,
            None,
        )
        .expect("body com inputs");
        assert_eq!(body["input"]["inputs"]["CLIP"], "anime-01");
        assert_eq!(body["input"]["inputs"]["TOKEN"], "real");
        assert_eq!(body["pipeline"], "anime-tracker");
    }

    fn environment_pipeline() -> nervature::routes::PipelineConfig {
        input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[],"environments":{"local":{},"anime2":{}}}"#,
        )
    }

    #[test]
    fn environment_flag_and_prompt_resolve_against_the_declared_environments() {
        let pipeline = environment_pipeline();
        // Flag declared: resolves without ever prompting (empty fake would panic).
        let mut prompter = FakePrompter::new(vec![]);
        let selected = resolve_pipeline_environment(
            Some(&pipeline),
            "p",
            Some("anime2".to_string()),
            true,
            &mut prompter,
        )
        .expect("flag declarada");
        assert_eq!(selected, Some("anime2".to_string()));
        assert!(prompter.asked.is_empty(), "flag nao pode cair no prompt");

        // Flag nao declarada: erro de config nomeando os declarados.
        let mut prompter = FakePrompter::new(vec![]);
        let err = resolve_pipeline_environment(
            Some(&pipeline),
            "p",
            Some("nope".to_string()),
            false,
            &mut prompter,
        )
        .expect_err("flag nao declarada deve falhar");
        assert_eq!(err.code, 3);
        assert!(err.message.contains("nope"), "{}", err.message);
        assert!(
            err.message.contains("anime2") && err.message.contains("local"),
            "declarados nomeados na mensagem: {}",
            err.message
        );

        // Sem flag em TTY: prompt select exatamente uma vez.
        let mut prompter = FakePrompter::new(vec![FakeAnswer::Select("anime2".to_string())]);
        let selected =
            resolve_pipeline_environment(Some(&pipeline), "p", None, true, &mut prompter)
                .expect("prompt select");
        assert_eq!(selected, Some("anime2".to_string()));
        assert_eq!(prompter.asked, ["environment"]);

        // Sem flag sem TTY: nenhuma selecao, nenhum prompt (comportamento atual).
        let mut prompter = FakePrompter::new(vec![]);
        let selected =
            resolve_pipeline_environment(Some(&pipeline), "p", None, false, &mut prompter)
                .expect("sem TTY");
        assert_eq!(selected, None);
        assert!(prompter.asked.is_empty());
    }

    #[test]
    fn environment_without_declaration_is_named_and_absent_flag_is_none() {
        let pipeline = input_pipeline(r#"{"slug":"p","name":"P","inputs":[]}"#);
        // Sem declaracao + flag: erro nomeado, nada selecionado.
        let mut prompter = FakePrompter::new(vec![]);
        let err = resolve_pipeline_environment(
            Some(&pipeline),
            "p",
            Some("anime2".to_string()),
            true,
            &mut prompter,
        )
        .expect_err("flag sem declaracao deve falhar");
        assert_eq!(err.code, 3);
        assert!(
            err.message.contains("declares no environments"),
            "{}",
            err.message
        );
        // Pipeline nao declarada + flag: erro nomeado.
        let mut prompter = FakePrompter::new(vec![]);
        let err = resolve_pipeline_environment(
            None,
            "pinned",
            Some("anime2".to_string()),
            false,
            &mut prompter,
        )
        .expect_err("flag sem pipeline declarada deve falhar");
        assert_eq!(err.code, 3);
        assert!(err.message.contains("pinned"), "{}", err.message);
        // Sem declaracao e sem flag: None mesmo em TTY (nunca pergunta).
        let mut prompter = FakePrompter::new(vec![]);
        let selected =
            resolve_pipeline_environment(Some(&pipeline), "p", None, true, &mut prompter)
                .expect("sem declaracao");
        assert_eq!(selected, None);
        assert!(prompter.asked.is_empty());
    }

    #[test]
    fn environment_default_from_manifest_resolves_without_flag_or_tty() {
        let pipeline = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[],"environments":{"local":{},"anime2":{}},"default_environment":"anime2"}"#,
        );
        // Sem flag, sem TTY: resolve o default do manifesto.
        let mut prompter = FakePrompter::new(vec![]);
        let selected =
            resolve_pipeline_environment(Some(&pipeline), "p", None, false, &mut prompter)
                .expect("default do manifesto resolve sem TTY");
        assert_eq!(selected, Some("anime2".to_string()));
        assert!(prompter.asked.is_empty());

        // Com TTY: prompt usa o default do manifesto como pré-seleção.
        let mut prompter = FakePrompter::new(vec![FakeAnswer::Select("local".to_string())]);
        let selected =
            resolve_pipeline_environment(Some(&pipeline), "p", None, true, &mut prompter)
                .expect("prompt usa default do manifesto");
        assert_eq!(selected, Some("local".to_string()));
    }

    #[test]
    fn environment_default_validation_rejects_undeclared_default() {
        let pipeline = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[],"environments":{"local":{}},"default_environment":"anime2"}"#,
        );
        // default_environment nao declarado: erro de config.
        let mut prompter = FakePrompter::new(vec![]);
        let err = resolve_pipeline_environment(Some(&pipeline), "p", None, false, &mut prompter)
            .expect_err("default nao declarado deve falhar");
        assert_eq!(err.code, 3);
        assert!(err.message.contains("anime2"), "{}", err.message);
        assert!(err.message.contains("local"), "declarados nomeados: {}", err.message);
    }

    #[test]
    fn environment_default_without_environments_is_invalid() {
        let pipeline = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[],"default_environment":"anime2"}"#,
        );
        // Sem environments declarado mas com default: validação no schema falha antes.
        let mut prompter = FakePrompter::new(vec![]);
        let err = resolve_pipeline_environment(Some(&pipeline), "p", None, false, &mut prompter)
            .expect_err("default sem environments deve falhar");
        assert_eq!(err.code, 3);
        assert!(err.message.contains("anime2"), "{}", err.message);
    }

    #[test]
    fn pipeline_body_carries_environment_beside_inputs() {
        let cfg = nervature::repo_config::parse(PIPELINE_MANIFEST).expect("manifest");
        let inputs = BTreeMap::from([("CLIP".to_string(), "anime-01".to_string())]);
        let body = nerv_run_body(
            &cfg,
            PIPELINE_MANIFEST,
            "anime-tracker",
            None,
            None,
            &inputs,
            Some("anime2"),
        )
        .expect("body com environment");
        assert_eq!(body["input"]["environment"], "anime2");
        assert_eq!(body["input"]["inputs"]["CLIP"], "anime-01");

        // So environment (sem inputs): input existe sem a chave inputs.
        let body = nerv_run_body(
            &cfg,
            PIPELINE_MANIFEST,
            "anime-tracker",
            None,
            None,
            &BTreeMap::new(),
            Some("local"),
        )
        .expect("body so environment");
        assert_eq!(body["input"]["environment"], "local");
        assert!(body["input"].get("inputs").is_none(), "body: {body}");
    }

    #[test]
    fn environment_flag_parses_on_pipeline_run() {
        assert!(
            Cli::try_parse_from(["nrv", "pipeline", "run", "--environment", "anime2"]).is_ok(),
            "--environment NAME deve parsear"
        );
        assert!(
            Cli::try_parse_from(["nrv", "pipeline", "run", "--environment"]).is_err(),
            "--environment sem valor deve falhar no parse"
        );
    }

    #[test]
    fn input_flags_parse_repeated_pairs_and_never_echo_a_malformed_item() {
        let parsed =
            parse_input_flags(&["A=1".to_string(), "B=x=y".to_string(), "A=2".to_string()])
                .expect("flags válidas");
        assert_eq!(parsed["A"], "2", "a última ocorrência vence");
        assert_eq!(parsed["B"], "x=y", "só o primeiro '=' separa");

        let err =
            parse_input_flags(&["segredo-sem-igual".to_string()]).expect_err("item sem '=' é erro");
        assert_eq!(err.code, 3);
        assert!(
            !err.message.contains("segredo-sem-igual"),
            "item ecoado no erro: {}",
            err.message
        );
    }

    fn fake_answers(answers: Vec<FakeAnswer>) -> FakePrompter {
        FakePrompter::new(answers)
    }

    #[test]
    fn fake_prompter_answers_text_select_confirm_and_secret() {
        let pipeline = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[
                {"name":"TEXT","label":"Text"},
                {"name":"MODE","label":"Mode","kind":"select","options":["fast","slow"]},
                {"name":"DRY","label":"Dry","kind":"confirm"},
                {"name":"TOKEN","label":"Token","kind":"secret"}
            ]}"#,
        );
        let mut prompter = fake_answers(vec![
            FakeAnswer::Text("typed".to_string()),
            FakeAnswer::Select("slow".to_string()),
            FakeAnswer::Confirm(true),
            FakeAnswer::Secret("hunter2".to_string()),
        ]);

        let resolved = resolve_pipeline_inputs(
            &pipeline,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &|_| None,
            true,
            &mut prompter,
        )
        .expect("prompt preenche todos os campos");

        assert_eq!(resolved["TEXT"], "typed");
        assert_eq!(resolved["MODE"], "slow");
        assert_eq!(resolved["DRY"], "true");
        assert_eq!(resolved["TOKEN"], "hunter2");
        assert_eq!(prompter.asked, ["TEXT", "MODE", "DRY", "TOKEN"]);
    }

    #[test]
    fn hidden_input_is_never_prompted_and_uses_its_default() {
        let pipeline = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[
                {"name":"VISIBLE","label":"Visible"},
                {"name":"INTERNAL","label":"Internal","kind":"select","default":"1","hidden":true,"options":["0","1"]}
            ]}"#,
        );
        let mut prompter = fake_answers(vec![FakeAnswer::Text("typed".to_string())]);

        let resolved = resolve_pipeline_inputs(
            &pipeline,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &|_| None,
            true,
            &mut prompter,
        )
        .expect("hidden resolve com default");

        assert_eq!(resolved["VISIBLE"], "typed");
        assert_eq!(resolved["INTERNAL"], "1");
        assert_eq!(prompter.asked, ["VISIBLE"], "hidden nao foi perguntado");
    }

    #[test]
    fn precedence_is_cli_then_values_then_env_then_prompt_then_default() {
        let pipeline = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[
                {"name":"A","label":"A","required":true},
                {"name":"B","label":"B","required":true},
                {"name":"C","label":"C","required":true},
                {"name":"D","label":"D","required":true},
                {"name":"E","label":"E","required":true,"default":"def"}
            ]}"#,
        );
        let cli = BTreeMap::from([("A".to_string(), "from-cli".to_string())]);
        let values = BTreeMap::from([
            ("A".to_string(), "from-values".to_string()),
            ("B".to_string(), "from-values".to_string()),
        ]);
        let env = BTreeMap::from([
            ("B".to_string(), "from-env".to_string()),
            ("C".to_string(), "from-env".to_string()),
        ]);
        let env_lookup = |name: &str| env.get(name).map(|value| value.to_string());
        let mut prompter = fake_answers(vec![
            FakeAnswer::Text("prompt-D".to_string()),
            FakeAnswer::Text("prompt-E".to_string()),
        ]);

        let resolved =
            resolve_pipeline_inputs(&pipeline, &cli, &values, &env_lookup, true, &mut prompter)
                .expect("precedência resolve todos");

        assert_eq!(resolved["A"], "from-cli", "CLI vence values e env");
        assert_eq!(resolved["B"], "from-values", "values vence env");
        assert_eq!(resolved["C"], "from-env", "env vence prompt");
        assert_eq!(resolved["D"], "prompt-D", "prompt sem outra fonte");
        assert_eq!(resolved["E"], "prompt-E", "prompt vence default em TTY");
        assert_eq!(
            prompter.asked,
            ["D", "E"],
            "só campos sem fonte são perguntados"
        );
    }

    #[test]
    fn default_is_used_only_when_nothing_else_supplies_the_field() {
        let pipeline = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[
                {"name":"E","label":"E","required":true,"default":"def"}
            ]}"#,
        );
        let mut prompter = fake_answers(Vec::new());

        let resolved = resolve_pipeline_inputs(
            &pipeline,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &|_| None,
            false,
            &mut prompter,
        )
        .expect("default preenche sem TTY");

        assert_eq!(resolved["E"], "def");
        assert!(prompter.asked.is_empty(), "sem TTY nada é perguntado");
    }

    #[test]
    fn required_without_any_source_errors_3_naming_the_field() {
        let pipeline = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[{"name":"REQ","label":"Required","required":true}]}"#,
        );
        let mut prompter = fake_answers(Vec::new());

        let err = resolve_pipeline_inputs(
            &pipeline,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &|_| None,
            false,
            &mut prompter,
        )
        .expect_err("fonte ausente é erro");

        assert_eq!(err.code, 3);
        assert!(err.message.contains("REQ"), "{}", err.message);
    }

    #[test]
    fn optional_without_value_is_skipped() {
        let pipeline = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[
                {"name":"OPT","label":"Optional","required":false}
            ]}"#,
        );
        let mut prompter = fake_answers(Vec::new());

        let resolved = resolve_pipeline_inputs(
            &pipeline,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &|_| None,
            false,
            &mut prompter,
        )
        .expect("opcional é omitido");

        assert!(resolved.is_empty(), "opcional não entra: {resolved:?}");
    }

    #[test]
    fn prompt_label_appends_the_declared_help() {
        let with_help = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[
                {"name":"CLIP","label":"Clip","help":"episode or URL"}
            ]}"#,
        );
        let field = &with_help.inputs[0];
        assert_eq!(prompt_label(field), "Clip [episode or URL]");

        let without =
            input_pipeline(r#"{"slug":"p","name":"P","inputs":[{"name":"CLIP","label":"Clip"}]}"#);
        assert_eq!(prompt_label(&without.inputs[0]), "Clip");
    }

    #[test]
    fn optional_empty_answer_is_omitted_like_the_non_tty_path() {
        let pipeline = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[
                {"name":"OPT","label":"Optional","required":false}
            ]}"#,
        );
        for answer in ["", "   "] {
            let mut prompter = fake_answers(vec![FakeAnswer::Text(answer.to_string())]);
            let resolved = resolve_pipeline_inputs(
                &pipeline,
                &BTreeMap::new(),
                &BTreeMap::new(),
                &|_| None,
                true,
                &mut prompter,
            )
            .expect("opcional vazio é omitido");
            assert!(
                resolved.is_empty(),
                "TTY and non-TTY must agree on an absent optional ({answer:?}): {resolved:?}"
            );
        }
    }

    #[test]
    fn cli_values_and_env_beat_a_manifest_default() {
        let pipeline = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[
                {"name":"A","label":"A","default":"def"},
                {"name":"B","label":"B","default":"def"},
                {"name":"C","label":"C","default":"def"}
            ]}"#,
        );
        let cli = BTreeMap::from([("A".to_string(), "cli".to_string())]);
        let values = BTreeMap::from([("B".to_string(), "values".to_string())]);
        let env = BTreeMap::from([("C".to_string(), "env".to_string())]);
        let env_lookup = |name: &str| env.get(name).map(|value| value.to_string());
        let mut prompter = fake_answers(Vec::new());

        let resolved =
            resolve_pipeline_inputs(&pipeline, &cli, &values, &env_lookup, false, &mut prompter)
                .expect("fontes vencem o default");
        assert_eq!(resolved["A"], "cli");
        assert_eq!(resolved["B"], "values");
        assert_eq!(resolved["C"], "env");
    }

    #[test]
    fn secret_from_cli_is_rejected_without_echoing_the_value() {
        let pipeline = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[
                {"name":"TOKEN","label":"Token","kind":"secret","required":true}
            ]}"#,
        );
        let cli = BTreeMap::from([("TOKEN".to_string(), "argv-secret".to_string())]);
        let mut prompter = fake_answers(Vec::new());

        let err = resolve_pipeline_inputs(
            &pipeline,
            &cli,
            &BTreeMap::new(),
            &|_| None,
            false,
            &mut prompter,
        )
        .expect_err("segredo em argv é recusado");

        assert_eq!(err.code, 3);
        assert!(err.message.contains("TOKEN"), "{}", err.message);
        assert!(err.message.contains("secret"), "{}", err.message);
        assert!(
            !err.message.contains("argv-secret"),
            "valor vazou: {}",
            err.message
        );

        let values = BTreeMap::from([("TOKEN".to_string(), "file-secret".to_string())]);
        let err = resolve_pipeline_inputs(
            &pipeline,
            &BTreeMap::new(),
            &values,
            &|_| None,
            false,
            &mut prompter,
        )
        .expect_err("segredo em --values também é recusado");
        assert_eq!(err.code, 3);
        assert!(err.message.contains("TOKEN"), "{}", err.message);
        assert!(
            !err.message.contains("file-secret"),
            "valor vazou: {}",
            err.message
        );
    }

    #[test]
    fn select_and_confirm_values_are_validated_before_prompting() {
        let pipeline = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[
                {"name":"MODE","label":"Mode","kind":"select","options":["fast","slow"]},
                {"name":"DRY","label":"Dry","kind":"confirm"}
            ]}"#,
        );
        let cli = BTreeMap::from([
            ("MODE".to_string(), "bogus".to_string()),
            ("DRY".to_string(), "yes".to_string()),
        ]);
        let mut prompter = fake_answers(Vec::new());

        let select_err = resolve_pipeline_inputs(
            &pipeline,
            &BTreeMap::from([("MODE".to_string(), "bogus".to_string())]),
            &BTreeMap::new(),
            &|_| None,
            false,
            &mut prompter,
        )
        .expect_err("select fora das options é recusado");
        assert_eq!(select_err.code, 3);
        assert!(
            select_err.message.contains("MODE"),
            "{}",
            select_err.message
        );
        assert!(
            !select_err.message.contains("bogus"),
            "valor vazou: {}",
            select_err.message
        );

        let confirm_err = resolve_pipeline_inputs(
            &pipeline,
            &cli,
            &BTreeMap::new(),
            &|_| None,
            false,
            &mut prompter,
        );
        assert!(confirm_err.is_err(), "campo select inválido já falha antes");
        let dry_pipeline = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[{"name":"DRY","label":"Dry","kind":"confirm"}]}"#,
        );
        let dry_err = resolve_pipeline_inputs(
            &dry_pipeline,
            &BTreeMap::from([("DRY".to_string(), "yes".to_string())]),
            &BTreeMap::new(),
            &|_| None,
            false,
            &mut prompter,
        )
        .expect_err("confirm só aceita true/false");
        assert_eq!(dry_err.code, 3);
        assert!(dry_err.message.contains("DRY"), "{}", dry_err.message);
    }

    #[test]
    fn undeclared_fields_and_pipelines_without_inputs_are_rejected() {
        let pipeline = input_pipeline(r#"{"slug":"p","name":"P","inputs":[]}"#);
        let mut prompter = fake_answers(Vec::new());

        let cli_err = resolve_pipeline_inputs(
            &pipeline,
            &BTreeMap::from([("X".to_string(), "1".to_string())]),
            &BTreeMap::new(),
            &|_| None,
            false,
            &mut prompter,
        )
        .expect_err("pipeline sem inputs recusa --input");
        assert_eq!(cli_err.code, 3);
        assert!(cli_err.message.contains('X'), "{}", cli_err.message);

        let values_err = resolve_pipeline_inputs(
            &pipeline,
            &BTreeMap::new(),
            &BTreeMap::from([("Y".to_string(), "2".to_string())]),
            &|_| None,
            false,
            &mut prompter,
        )
        .expect_err("pipeline sem inputs recusa --values");
        assert_eq!(values_err.code, 3);
        assert!(values_err.message.contains('Y'), "{}", values_err.message);

        let declared =
            input_pipeline(r#"{"slug":"p","name":"P","inputs":[{"name":"CLIP","label":"Clip"}]}"#);
        let unknown_err = resolve_pipeline_inputs(
            &declared,
            &BTreeMap::from([("NOPE".to_string(), "x".to_string())]),
            &BTreeMap::new(),
            &|_| None,
            false,
            &mut prompter,
        )
        .expect_err("campo desconhecido é recusado");
        assert_eq!(unknown_err.code, 3);
        assert!(
            unknown_err.message.contains("NOPE"),
            "{}",
            unknown_err.message
        );
    }

    #[test]
    fn conditional_input_skips_prompt_and_required_when_condition_misses() {
        let pipeline = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[
                {"name":"STACK","label":"Stack","kind":"select","required":true,"options":["headless","plex"]},
                {"name":"CLAIM","label":"Claim","kind":"secret","required":true,"when":"STACK=plex"}
            ]}"#,
        );
        let cli = BTreeMap::from([("STACK".to_string(), "headless".to_string())]);
        let mut prompter = fake_answers(Vec::new());

        let resolved = resolve_pipeline_inputs(
            &pipeline,
            &cli,
            &BTreeMap::new(),
            &|_| None,
            true,
            &mut prompter,
        )
        .expect("condicao nao batida nao exige o campo");

        assert_eq!(resolved["STACK"], "headless");
        assert!(
            !resolved.contains_key("CLAIM"),
            "campo pulado nao entra: {resolved:?}"
        );
        assert!(
            prompter.asked.is_empty(),
            "nada e perguntado: {:?}",
            prompter.asked
        );
    }

    #[test]
    fn conditional_input_asks_when_condition_matches_prompted_value() {
        let pipeline = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[
                {"name":"STACK","label":"Stack","kind":"select","required":true,"options":["headless","plex"]},
                {"name":"CLAIM","label":"Claim","kind":"secret","required":true,"when":"STACK=plex"}
            ]}"#,
        );
        let mut prompter = fake_answers(vec![
            FakeAnswer::Select("plex".to_string()),
            FakeAnswer::Secret("claim-1".to_string()),
        ]);

        let resolved = resolve_pipeline_inputs(
            &pipeline,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &|_| None,
            true,
            &mut prompter,
        )
        .expect("condicao batida coleta o campo");

        assert_eq!(resolved["CLAIM"], "claim-1");
        assert_eq!(prompter.asked, ["STACK", "CLAIM"]);
    }

    #[test]
    fn conditional_input_supplied_value_never_prompts_even_when_condition_misses() {
        let pipeline = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[
                {"name":"STACK","label":"Stack","kind":"select","required":true,"options":["headless","plex"]},
                {"name":"CLAIM","label":"Claim","kind":"secret","required":true,"when":"STACK=plex"}
            ]}"#,
        );
        let cli = BTreeMap::from([("STACK".to_string(), "headless".to_string())]);
        let env = BTreeMap::from([("CLAIM".to_string(), "via-env".to_string())]);
        let env_lookup = |name: &str| env.get(name).map(|value| value.to_string());
        let mut prompter = fake_answers(Vec::new());

        let resolved = resolve_pipeline_inputs(
            &pipeline,
            &cli,
            &BTreeMap::new(),
            &env_lookup,
            true,
            &mut prompter,
        )
        .expect("valor fornecido vale sem prompt");

        assert_eq!(resolved["CLAIM"], "via-env");
        assert!(
            prompter.asked.is_empty(),
            "nada e perguntado: {:?}",
            prompter.asked
        );
    }

    #[test]
    fn labeled_select_delivers_value_not_label() {
        let pipeline = input_pipeline(
            r#"{"slug":"p","name":"P","inputs":[
                {"name":"STACK","label":"Stack","kind":"select","required":true,"default":"headless","options":[{"value":"headless","label":"AniDeck"},"plex","jellyfin"]}
            ]}"#,
        );
        // The prompt layer maps the chosen item back to the option value; the resolver
        // must carry that value (never the display label) into the resolved inputs.
        let mut prompter = fake_answers(vec![FakeAnswer::Select("headless".to_string())]);

        let resolved = resolve_pipeline_inputs(
            &pipeline,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &|_| None,
            true,
            &mut prompter,
        )
        .expect("select rotulado resolve");

        assert_eq!(resolved["STACK"], "headless");
        assert_eq!(prompter.asked, ["STACK"]);
    }

    #[test]
    fn cwd_token_resolves_only_the_exact_token() {
        let cwd = std::path::Path::new("/x/y");
        assert_eq!(
            resolve_default_with_cwd(Some("$cwd"), cwd).as_deref(),
            Some("/x/y")
        );
        assert_eq!(
            resolve_default_with_cwd(Some("/fixed"), cwd).as_deref(),
            Some("/fixed")
        );
        assert_eq!(
            resolve_default_with_cwd(Some("$cwd2"), cwd).as_deref(),
            Some("$cwd2")
        );
        assert_eq!(resolve_default_with_cwd(None, cwd), None);
    }

    /// Prompter stub that records the effective default it was shown.
    struct CapturePrompter {
        seen_default: Option<Option<String>>,
    }

    impl Prompter for CapturePrompter {
        fn text(&mut self, field: &InputField) -> Result<String, CliError> {
            self.seen_default = Some(field.default.clone());
            Ok(field.default.clone().unwrap_or_default())
        }
        fn select(&mut self, _field: &InputField) -> Result<String, CliError> {
            Err(config_error("unused".to_string()))
        }
        fn confirm(&mut self, _field: &InputField) -> Result<bool, CliError> {
            Err(config_error("unused".to_string()))
        }
        fn secret(&mut self, _field: &InputField) -> Result<String, CliError> {
            Err(config_error("unused".to_string()))
        }
    }

    #[test]
    fn prompt_input_shows_resolved_cwd_default_to_the_prompter() {
        let field: InputField = serde_json::from_value(serde_json::json!({
            "name": "DIR", "label": "Directory", "kind": "text", "required": true, "default": "$cwd"
        }))
        .expect("field parses");
        let mut prompter = CapturePrompter { seen_default: None };

        let answered = prompt_input(&field, &mut prompter).expect("prompt resolve");

        let cwd = std::env::current_dir()
            .expect("cwd")
            .to_string_lossy()
            .into_owned();
        assert_eq!(prompter.seen_default, Some(Some(cwd.clone())));
        assert_eq!(answered, cwd);
        assert_ne!(answered, "$cwd");
    }

    #[test]
    fn token_resolution_flag_env_file_precedence_and_loopback_gate() {
        let dir = tempfile::tempdir().expect("tempdir");
        let home_file = dir.path().join(".config/event-hub/mesh-token");
        std::fs::create_dir_all(home_file.parent().expect("parent")).expect("mkdirs");
        std::fs::write(&home_file, "from-home-file\n").expect("fixture");
        let home = Some(dir.path());
        let loopback = "http://127.0.0.1:8097";

        // Flag beats env and file; env beats file.
        assert_eq!(
            resolve_token_from(
                Some("flag-val"),
                Some("env-val"),
                loopback,
                None,
                home,
                None
            )
            .as_deref(),
            Some("flag-val")
        );
        assert_eq!(
            resolve_token_from(None, Some("env-val"), loopback, None, home, None).as_deref(),
            Some("env-val")
        );
        // File on loopback variants (default, localhost, ::1).
        for base in [loopback, "http://localhost:8095", "http://[::1]:8095"] {
            assert_eq!(
                resolve_token_from(None, None, base, None, home, None).as_deref(),
                Some("from-home-file"),
                "base {base}"
            );
        }
        // Non-loopback never reads the file.
        assert_eq!(
            resolve_token_from(None, None, "http://203.0.113.10:8097", None, home, None),
            None
        );
        assert_eq!(
            resolve_token_from(None, None, "not a url", None, home, None),
            None,
            "unparsable base fails closed"
        );
        // Explicit MESH_TOKEN_FILE wins over the home convention; blank env counts absent.
        let explicit = dir.path().join("explicit-token");
        std::fs::write(&explicit, "from-explicit").expect("fixture");
        assert_eq!(
            resolve_token_from(None, Some("  "), loopback, Some(&explicit), home, None).as_deref(),
            Some("from-explicit")
        );
        // State-dir sibling is the candidate of last resort.
        let state = dir.path().join("state");
        std::fs::create_dir_all(&state).expect("state dir");
        std::fs::write(state.join("mesh-token"), "from-state").expect("fixture");
        assert_eq!(
            resolve_token_from(None, None, loopback, None, None, Some(&state)).as_deref(),
            Some("from-state")
        );
    }

    #[test]
    fn token_resolution_defaults_to_home_local_state_nervature_on_loopback() {
        let dir = tempfile::tempdir().expect("tempdir");
        let home = dir.path();
        let loopback = "http://127.0.0.1:8097";
        let default_state = home.join(".local/state/nervature/mesh-token");
        std::fs::create_dir_all(default_state.parent().expect("parent")).expect("mkdirs");
        std::fs::write(&default_state, "from-default-state\n").expect("fixture");

        // ANTES/sem env: sem NERVATURE_STATE_DIR e sem ~/.config/event-hub/mesh-token,
        // o default ~/.local/state/nervature/mesh-token resolve no loopback.
        assert_eq!(
            resolve_token_from(None, None, loopback, None, Some(home), None).as_deref(),
            Some("from-default-state"),
            "fresh local install should resolve token without mesh config"
        );
        // Nao-leakback: remoto nunca le arquivo.
        assert_eq!(
            resolve_token_from(None, None, "https://hub.example.com", None, Some(home), None),
            None
        );
        // Precedencia: config/event-hub ganha do default state dir.
        let home_cfg = home.join(".config/event-hub/mesh-token");
        std::fs::create_dir_all(home_cfg.parent().expect("parent")).expect("mkdirs");
        std::fs::write(&home_cfg, "from-home-file").expect("fixture");
        assert_eq!(
            resolve_token_from(None, None, loopback, None, Some(home), None).as_deref(),
            Some("from-home-file"),
            "home config keeps precedence over default state dir"
        );
        // Precedencia: NERVATURE_STATE_DIR explicito ganha do default (sem home config).
        let home2 = tempfile::tempdir().expect("tempdir2");
        let home2p = home2.path();
        let default2 = home2p.join(".local/state/nervature/mesh-token");
        std::fs::create_dir_all(default2.parent().expect("parent")).expect("mkdirs");
        std::fs::write(&default2, "from-default-state-2").expect("fixture");
        let explicit_state = home2p.join("custom-state");
        std::fs::create_dir_all(&explicit_state).expect("state dir");
        std::fs::write(explicit_state.join("mesh-token"), "from-explicit-state").expect("fixture");
        assert_eq!(
            resolve_token_from(None, None, loopback, None, Some(home2p), Some(&explicit_state))
                .as_deref(),
            Some("from-explicit-state"),
            "explicit NERVATURE_STATE_DIR keeps precedence over default"
        );
    }

    #[test]
    fn parse_progress_takes_the_last_marker_with_its_label() {
        let out = "trabalho\nPROGRESS 4/17 paths de armazenamento\nmais ruiso\nPROGRESS 9/17 settings do transmission\n";
        let (n, total, label) = parse_progress(out).expect("ultimo marcador");
        assert_eq!(n, 9);
        assert_eq!(total, 17);
        assert_eq!(label, "settings do transmission");
        let (n, total, label) = parse_progress("PROGRESS 17/17 verifica claim do Plex (pulada)\n").expect("pulada");
        assert_eq!((n, total), (17, 17));
        assert!(label.contains("(pulada)"), "rotulo pulada: {label}");
    }

    #[test]
    fn parse_progress_ignores_absent_or_malformed_markers() {
        assert!(parse_progress("sem marcador\n").is_none());
        assert!(parse_progress("PROGRESS x/17 rotulo\n").is_none());
        assert!(parse_progress("PROGRESS 3/0 rotulo\n").is_none(), "total zero nao e marcador valido");
        assert!(parse_progress("PROGRESS 3/17\n").is_none(), "sem rotulo nao renderiza");
        assert!(parse_progress("prefixo PROGRESS 3/17 rotulo\n").is_none(), "marcador so vale no inicio da linha");
    }

    #[test]
    fn stage_progress_derives_done_total_and_current_from_statuses() {
        // ANTES: quatro stages, nenhum marcador `PROGRESS` envolvido.
        let steps = vec![
            serde_json::json!({"idx": 0, "name": "checkout", "status": "succeeded"}),
            serde_json::json!({"idx": 1, "name": "gates", "status": "running"}),
            serde_json::json!({"idx": 2, "name": "build", "status": "skipped"}),
            serde_json::json!({"idx": 3, "name": "restart", "status": "queued"}),
        ];
        // DURANTE: done=2 (succeeded+skipped), total=4, atual=idx+1=2, nome=gates.
        let (done, total, current_idx, current_name) = stage_progress(&steps);
        assert_eq!(
            (done, total, current_idx, current_name.as_str()),
            (2, 4, 2, "gates")
        );
        // Negativas: queued nao entra em done; indice e 1-based; nome e o do running.
        assert_ne!(done, 3, "queued nao pode contar como done");
        assert_ne!(current_idx, 1, "current_idx e idx+1, nao o idx 0-based");
        assert_ne!(current_name, "restart", "nome atual e o running, nao o queued");
        // DEPOIS: sem stages nao ha progresso nenhum.
        let empty: Vec<serde_json::Value> = Vec::new();
        let (d, t, i, n) = stage_progress(&empty);
        assert!((d, t, i) == (0, 0, 0) && n.is_empty(), "total 0 nao inventa indice/nome");
    }

    #[test]
    fn fresh_output_lines_emits_only_new_complete_lines() {
        // ANTES: a linha final incompleta nao pode ser emitida.
        let mut emitted = 0usize;
        let fresh = fresh_output_lines("a\nb\npartial", &mut emitted);
        assert_eq!(fresh, vec!["a", "b"]);
        assert_eq!(emitted, 2);
        assert!(!fresh.contains(&"partial"), "linha incompleta nao sai");

        // DURANTE: so a linha realmente nova aparece; as antigas nao repetem.
        let fresh = fresh_output_lines("a\nb\nc\npartial", &mut emitted);
        assert_eq!(fresh, vec!["c"]);
        assert_eq!(emitted, 3);
        assert!(
            !fresh.contains(&"a") && !fresh.contains(&"b"),
            "nao reemite linhas ja vistas"
        );

        // DEPOIS: output encolheu -> contador reseta e so as linhas completas atuais voltam.
        let fresh = fresh_output_lines("a\n", &mut emitted);
        assert_eq!(fresh, vec!["a"]);
        assert_eq!(emitted, 1);
        assert!(
            !fresh.contains(&"b") && !fresh.contains(&"c"),
            "linhas antigas nao voltam apos shrink"
        );
    }

    #[test]
    fn progress_tracker_dedupes_until_the_section_advances() {
        let mut tracker = ProgressTracker::new();
        let first = tracker
            .observe("provision", "PROGRESS 4/17 paths de armazenamento\n")
            .expect("primeiro avanco emite");
        assert_eq!((first.step.as_str(), first.n, first.total), ("provision", 4, 17));
        assert!(
            tracker.observe("provision", "PROGRESS 4/17 paths de armazenamento\n").is_none(),
            "mesmo n repetido nao emite de novo"
        );
        let advanced = tracker
            .observe("provision", "ruido\nPROGRESS 9/17 settings do transmission\n")
            .expect("avanco emite");
        assert_eq!(advanced.n, 9);
        assert!(
            tracker.observe("capture", "PROGRESS 1/2 captura\n").is_some(),
            "etapa distinta tem progresso independente"
        );
        assert!(tracker.observe("provision", "sem marcador\n").is_none());
    }

    #[test]
    fn progress_message_carries_label_percent_and_elapsed() {
        assert_eq!(progress_percent(9, 17), 52);
        assert_eq!(progress_percent(17, 17), 100);
        assert_eq!(progress_percent(1, 17), 5);
        let msg = format_progress_message("settings do transmission", 9, 17, 3);
        assert!(msg.contains("settings do transmission"), "rotulo: {msg}");
        assert!(msg.contains("52%"), "pct: {msg}");
        assert!(msg.contains("(9/17)"), "n/total: {msg}");
        assert!(msg.contains("3s"), "elapsed: {msg}");
    }

    #[test]
    fn bar_plan_prefers_structured_step_progress() {
        let steps = vec![serde_json::json!({
            "idx": 0,
            "name": "build",
            "status": "running",
            "progress": {"total": 17, "completed": 4, "percent": 24},
            "output": "PROGRESS 9/17 legado\n",
        })];
        let plan = progress_bar_plan(&steps).expect("plano estruturado");
        assert_eq!(plan.total, 17);
        assert_eq!(plan.position, 4);
        assert!(
            plan.message.contains("build"),
            "nome do step: {}",
            plan.message
        );
        assert!(plan.message.contains("4/17"), "n/total: {}", plan.message);
        assert!(
            plan.message.contains("24%"),
            "percent do payload: {}",
            plan.message
        );
        // Negativas: o marcador legado nao entra quando o estruturado existe.
        assert!(
            !plan.message.contains("legado"),
            "marcador venceu o estruturado: {}",
            plan.message
        );
        assert_ne!(plan.position, 9, "posicao do marcador nao pode ser usada");
        // Caso mínimo: sem current nem last_completed, formato atual sem sufixo.
        assert_eq!(plan.message, "build · 4/17 · 24%");
    }

    #[test]
    fn bar_plan_uses_legacy_marker_when_no_structured() {
        let steps = vec![
            serde_json::json!({
                "idx": 0,
                "name": "provision",
                "status": "running",
                "output": "ruido\nPROGRESS 9/17 settings do transmission\n",
            }),
            serde_json::json!({
                "idx": 1,
                "name": "build",
                "status": "queued",
                "progress": {"total": 5, "completed": 5, "percent": 100},
            }),
        ];
        let plan = progress_bar_plan(&steps).expect("plano do marcador");
        assert_eq!((plan.total, plan.position), (17, 9));
        assert!(
            plan.message.contains("settings do transmission"),
            "label do marcador: {}",
            plan.message
        );
        assert!(
            plan.message.contains("52%"),
            "percent derivado: {}",
            plan.message
        );
        // Negativas: step nao-running nao e primado nem com estruturado.
        assert_ne!(plan.total, 5, "step queued nao pode definir o total");
        assert!(
            !plan.message.contains("build"),
            "step queued nao entra: {}",
            plan.message
        );
    }

    #[test]
    fn bar_plan_falls_back_to_stage_xy() {
        let steps = vec![
            serde_json::json!({"idx": 0, "name": "checkout", "status": "succeeded"}),
            serde_json::json!({"idx": 1, "name": "gates", "status": "running", "output": "sem marcador\n"}),
            serde_json::json!({"idx": 2, "name": "build", "status": "queued"}),
        ];
        let plan = progress_bar_plan(&steps).expect("fallback por status");
        assert_eq!(plan.total, 3);
        assert_eq!(plan.position, 1);
        assert_eq!(plan.message, "[2/3] gates");
        // Negativas: nao inventa percentual de step nem marcador.
        assert!(
            !plan.message.contains('%'),
            "fallback nao tem percentual: {}",
            plan.message
        );
        assert_ne!(plan.position, 3, "done conta 1 (succeeded), nao 3");
        // Sem step running o nome do stage fica vazio: nada de barra "[N/N] ".
        let finished =
            vec![serde_json::json!({"idx": 0, "name": "checkout", "status": "succeeded"})];
        assert!(
            progress_bar_plan(&finished).is_none(),
            "sem running nao inventa barra cosmetica"
        );
    }

    #[test]
    fn bar_plan_none_without_any_total() {
        let empty: Vec<serde_json::Value> = Vec::new();
        let plan = progress_bar_plan(&empty);
        // Positiva: sem stages, nenhum plano e a resposta correta.
        assert!(plan.is_none(), "sem stages nao ha barra: {plan:?}");
        // Negativa: nunca devolve barra degenerada de total zero.
        assert!(
            !matches!(plan, Some(BarPlan { total: 0, .. })),
            "total zero nao vira barra"
        );
    }

    #[test]
    fn bar_plan_clamps_position_to_total() {
        let steps = vec![serde_json::json!({
            "idx": 0,
            "name": "publish",
            "status": "running",
            "progress": {"total": 10, "completed": 14},
        })];
        let plan = progress_bar_plan(&steps).expect("plano com total");
        assert_eq!(plan.total, 10);
        assert_eq!(plan.position, 10, "posicao clampa no total");
        assert!(plan.position <= plan.total);
        // Negativa: o completed cru nao vaza para a posicao.
        assert_ne!(plan.position, 14, "posicao nunca passa do total");
    }

    #[test]
    fn bar_plan_renders_clamped_step_fraction() {
        let steps = vec![serde_json::json!({
            "idx": 0,
            "name": "publish",
            "status": "running",
            "progress": {"total": 10, "completed": 14},
        })];
        let plan = progress_bar_plan(&steps).expect("plano com total");
        // Um único total efetivo no clamp E no texto.
        assert_eq!(plan.position, 10);
        assert!(
            plan.message.contains("10/10"),
            "fracao clampada: {}",
            plan.message
        );
        assert!(
            !plan.message.contains("14/10"),
            "fracao crua nao renderiza: {}",
            plan.message
        );
        // Percentual ausente no payload: derivado do par clampado.
        assert!(
            plan.message.contains("100%"),
            "percent coerente: {}",
            plan.message
        );
    }

    #[test]
    fn bar_plan_message_carries_current_substep() {
        let steps = vec![serde_json::json!({
            "idx": 0,
            "name": "provision",
            "status": "running",
            "progress": {
                "total": 13,
                "completed": 9,
                "current": {"name": "stack up", "waiting": false},
            },
        })];
        let plan = progress_bar_plan(&steps).expect("plano com fase");
        assert!(
            plan.message.ends_with(" · stack up"),
            "sufixo da fase atual: {}",
            plan.message
        );
        assert!(
            !plan.message.contains("aguardando"),
            "sem espera nao inventa aguardando: {}",
            plan.message
        );
        // A fração continua a do passo, não a da fase.
        assert_eq!((plan.total, plan.position), (13, 9));
        assert!(
            plan.message.contains("9/13"),
            "fracao preservada: {}",
            plan.message
        );
    }

    #[test]
    fn bar_plan_message_shows_waiting_timeout() {
        let steps = vec![serde_json::json!({
            "idx": 0,
            "name": "provision",
            "status": "running",
            "progress": {
                "total": 13,
                "completed": 10,
                "current": {"name": "app healthy", "waiting": true, "timeout_secs": 180},
            },
        })];
        let plan = progress_bar_plan(&steps).expect("plano de espera");
        assert!(plan.message.contains("app healthy"), "{}", plan.message);
        assert!(plan.message.contains("aguardando"), "{}", plan.message);
        assert!(plan.message.contains("180s"), "{}", plan.message);
        assert!(plan.message.contains("10/13"), "{}", plan.message);
        // Negativa: espera não inventa conclusão nem antecipa 100%.
        assert!(!plan.message.contains("concluido"), "{}", plan.message);
        assert!(!plan.message.contains("100%"), "{}", plan.message);
    }

    #[test]
    fn bar_plan_zero_total_is_none() {
        // stage_progress sem nenhum stage: total 0 -> sem barra (spinner atual).
        let empty: Vec<serde_json::Value> = Vec::new();
        assert_eq!(stage_progress(&empty).1, 0, "premissa: fallback sem total");
        assert!(
            progress_bar_plan(&empty).is_none(),
            "total zero nunca vira barra"
        );
        // Negativa: nenhum plano de total zero e devolvido.
        assert!(
            !matches!(progress_bar_plan(&empty), Some(BarPlan { total: 0, .. })),
            "plano nunca tem total zero"
        );
        // Step running com progresso estruturado de total zero: sem barra,
        // nunca uma barra degenerada promovida por max(1).
        let zero_structured = vec![serde_json::json!({
            "idx": 0,
            "name": "capture",
            "status": "running",
            "progress": {"completed": 0, "total": 0},
        })];
        let plan = progress_bar_plan(&zero_structured);
        assert!(
            plan.is_none(),
            "total zero estruturado nao vira barra: {plan:?}"
        );
        assert!(
            !matches!(plan, Some(BarPlan { total: 1, .. })),
            "max(1) nao pode promover total zero"
        );
    }

    #[derive(Debug, Clone, PartialEq)]
    enum FakeOp {
        Start(u64, String),
        Set(u64, String),
        Stop(String),
        Error(String),
    }

    /// Sink fake: registra a sequência de operações e falha se duas barras
    /// ficarem ativas ao mesmo tempo (a invariante do follow).
    #[derive(Default)]
    struct FakeBar {
        ops: Vec<FakeOp>,
        active: Option<u64>,
    }

    impl BarSink for FakeBar {
        fn start(&mut self, total: u64, msg: &str) {
            assert!(self.active.is_none(), "duas barras ativas ao mesmo tempo");
            self.active = Some(total);
            self.ops.push(FakeOp::Start(total, msg.to_string()));
        }

        fn set(&mut self, pos: u64, msg: &str) {
            let total = self.active.expect("set sem barra ativa");
            assert!(pos <= total, "posicao {pos} acima do total {total}");
            self.ops.push(FakeOp::Set(pos, msg.to_string()));
        }

        fn stop(&mut self, msg: &str) {
            assert!(self.active.is_some(), "stop sem barra ativa");
            self.active = None;
            self.ops.push(FakeOp::Stop(msg.to_string()));
        }

        fn error(&mut self, msg: &str) {
            assert!(self.active.is_some(), "error sem barra ativa");
            self.active = None;
            self.ops.push(FakeOp::Error(msg.to_string()));
        }
    }

    fn bar_plan(total: u64, position: u64, message: &str) -> BarPlan {
        BarPlan {
            total,
            position,
            message: message.to_string(),
        }
    }

    #[test]
    fn bar_starts_determinate_when_plan_exists() {
        let mut sink = FakeBar::default();
        let mut current = None;
        drive_bar(
            &mut sink,
            &mut current,
            Some(bar_plan(17, 4, "build · 4/17 · 24%")),
        );
        assert_eq!(
            sink.ops,
            vec![FakeOp::Start(17, "build · 4/17 · 24%".to_string())]
        );
        assert_eq!(current, Some((17, 4, "build · 4/17 · 24%".to_string())));
        assert_eq!(sink.active, Some(17), "exatamente uma barra ativa");
        // Negativa: o primeiro plano só abre, nunca faz Set antes do Start.
        assert!(
            !sink.ops.iter().any(|op| matches!(op, FakeOp::Set(..))),
            "primeiro plano nao atualiza: {:?}",
            sink.ops
        );
    }

    #[test]
    fn bar_updates_position_monotonically() {
        let mut sink = FakeBar::default();
        let mut current = None;
        drive_bar(&mut sink, &mut current, Some(bar_plan(17, 9, "a")));
        // Poll atrasado/retry: completed menor não pode regredir a barra.
        drive_bar(&mut sink, &mut current, Some(bar_plan(17, 4, "b")));
        drive_bar(&mut sink, &mut current, Some(bar_plan(17, 12, "c")));
        let positions: Vec<u64> = sink
            .ops
            .iter()
            .filter_map(|op| match op {
                FakeOp::Set(pos, _) => Some(*pos),
                _ => None,
            })
            .collect();
        assert_eq!(positions, vec![9, 12]);
        assert!(
            positions.windows(2).all(|pair| pair[0] <= pair[1]),
            "posicao nunca regride: {positions:?}"
        );
        assert!(
            !positions.contains(&4),
            "completed menor nao volta a barra: {positions:?}"
        );
        // A mensagem nova ainda é aplicada no mesmo high-water mark.
        assert!(
            sink.ops.contains(&FakeOp::Set(9, "b".to_string())),
            "mensagem do plano novo no high-water: {:?}",
            sink.ops
        );
        assert_eq!(current.as_ref().map(|(_, pos, _)| *pos), Some(12));
    }

    #[test]
    fn bar_recreates_on_total_change() {
        let mut sink = FakeBar::default();
        let mut current = None;
        drive_bar(&mut sink, &mut current, Some(bar_plan(8, 3, "capture")));
        drive_bar(&mut sink, &mut current, Some(bar_plan(17, 1, "provision")));
        assert_eq!(
            sink.ops,
            vec![
                FakeOp::Start(8, "capture".to_string()),
                FakeOp::Stop("capture".to_string()),
                FakeOp::Start(17, "provision".to_string()),
            ]
        );
        // Uma única barra viva: a antiga foi encerrada com a última mensagem.
        assert_eq!(sink.active, Some(17));
        assert_eq!(
            sink.ops
                .iter()
                .filter(|op| matches!(op, FakeOp::Start(..)))
                .count(),
            2
        );
        // Negativa: a troca de total não faz Set na barra velha.
        assert!(
            !sink.ops.iter().any(|op| matches!(op, FakeOp::Set(..))),
            "troca de total nao atualiza a barra anterior: {:?}",
            sink.ops
        );
    }

    #[test]
    fn bar_stops_on_run_finish() {
        let mut sink = FakeBar::default();
        let mut current = None;
        drive_bar(&mut sink, &mut current, Some(bar_plan(3, 2, "gates")));
        finish_bar(&mut sink, &mut current, "concluido", false);
        assert!(current.is_none(), "estado da barra encerrado");
        assert_eq!(sink.active, None, "nenhuma barra ativa depois do fim");
        assert_eq!(
            sink.ops.last(),
            Some(&FakeOp::Stop("concluido".to_string()))
        );
        // Idempotente: um segundo fim não repete o stop.
        let len = sink.ops.len();
        finish_bar(&mut sink, &mut current, "concluido", false);
        assert_eq!(sink.ops.len(), len, "fim repetido nao gera operacao");
        // Negativa: nada de Start/Set depois do encerramento.
        assert!(
            !sink.ops[len..]
                .iter()
                .any(|op| matches!(op, FakeOp::Start(..) | FakeOp::Set(..))),
            "nada reabre depois do fim: {:?}",
            sink.ops
        );
        // Caminho de erro fecha igual, com Error em vez de Stop.
        let mut sink = FakeBar::default();
        let mut current = None;
        drive_bar(&mut sink, &mut current, Some(bar_plan(3, 2, "gates")));
        finish_bar(&mut sink, &mut current, "falhou", true);
        assert!(current.is_none());
        assert_eq!(sink.ops.last(), Some(&FakeOp::Error("falhou".to_string())));
    }

    #[test]
    fn bar_none_keeps_spinner_path() {
        let mut sink = FakeBar::default();
        let mut current = None;
        drive_bar(&mut sink, &mut current, None);
        assert!(
            sink.ops.is_empty(),
            "sem plano nenhuma operacao de barra: {:?}",
            sink.ops
        );
        assert!(current.is_none());
        // Com barra viva, None também não mexe (o fim é do finish_bar).
        drive_bar(&mut sink, &mut current, Some(bar_plan(5, 1, "x")));
        let before = sink.ops.clone();
        drive_bar(&mut sink, &mut current, None);
        assert_eq!(sink.ops, before, "None nao para nem recria a barra");
        assert_eq!(sink.active, Some(5), "barra viva segue ativa");
    }

    #[test]
    fn bar_message_is_redacted() {
        let token = "tok-secret-123";
        let plan = bar_plan(17, 9, "provision tok-secret-123 em /srv/segredo");
        let out = redact_bar_plan(plan, token, &["/srv/segredo".to_string()]);
        assert!(!out.message.contains(token), "token vazou: {}", out.message);
        assert!(
            !out.message.contains("/srv/segredo"),
            "input secreto vazou: {}",
            out.message
        );
        assert!(
            out.message.contains("REDACTED"),
            "sem marca de redacao: {}",
            out.message
        );
        assert!(
            out.message.contains("provision"),
            "texto util preservado: {}",
            out.message
        );
        // Contrato: a redação só mexe na mensagem.
        assert_eq!((out.total, out.position), (17, 9), "total/posicao intactos");
    }
}
