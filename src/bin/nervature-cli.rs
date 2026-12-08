//! CLI fino sobre a API do Nervature. Ver spec `docs/superpowers/specs/2026-12-08-cli-fino-design.md`.

use anyhow::Result;
use clap::{Parser, Subcommand};
use std::collections::BTreeSet;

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
    Ok(out)
}

/// Converte um arquivo de config em linhas estáveis e ordenadas por seção.
fn lines(text: &str) -> Result<BTreeSet<String>> {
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

#[derive(Debug, Parser)]
#[command(name = "nervature-cli", version, about = "CLI fino sobre a API do Nervature")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
    },
}

#[derive(Debug, Subcommand)]
enum ConfigCommand {
    Validate {
        file: std::path::PathBuf,
        #[arg(long)]
        namespace: String,
    },
}

fn run(cli: Cli) -> Result<(), CliError> {
    match cli.command {
        Command::Config { command } => match command {
            ConfigCommand::Validate { file, namespace } => {
                let text = std::fs::read_to_string(&file).map_err(|err| CliError {
                    code: 1,
                    message: format!("cannot read {}: {err}", file.display()),
                })?;
                validate_text(&text, &namespace)
            }
        },
    }
}

fn main() {
    if let Err(err) = run(Cli::parse()) {
        eprintln!("{}", err.message);
        std::process::exit(err.code);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BEFORE: &str =
        "version: 1\nnamespace: anime2\ntopics:\n  anime.downloaded: {}\n  anime.legacy: {}\n";
    const AFTER: &str =
        "version: 1\nnamespace: anime2\ntopics:\n  anime.downloaded: {}\n  anime.registry: {}\n";

    #[test]
    fn diff_renderer_shows_namespace_sections_and_signals() {
        let out = render_diff("anime2", BEFORE, AFTER).expect("diff");
        assert!(out.contains("# namespace: anime2"), "falta o namespace: {out}");
        assert!(out.contains("## topics"), "falta a seção topics: {out}");
        assert!(out.contains("+ topic:anime.registry"), "falta o sinal +: {out}");
        // M1: caminho de remoção afirmado com um topic que existe no BEFORE e não no AFTER.
        assert!(out.contains("- topic:anime.legacy"), "falta o sinal -: {out}");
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

    const VALID: &str =
        "version: 1\nnamespace: anime2\ntopics:\n  anime.downloaded: {}\n";

    #[test]
    fn validate_accepts_matching_namespace() {
        assert!(validate_text(VALID, "anime2").is_ok());
    }

    #[test]
    fn validate_rejects_namespace_mismatch_with_exit_code_3() {
        let err = validate_text(VALID, "outro").expect_err("namespace divergente deve falhar");
        assert_eq!(err.code, 3, "código de config inválida: {}", err.message);
        assert!(err.message.contains("namespace mismatch"), "erro claro: {}", err.message);
    }

    #[test]
    fn validate_rejects_invalid_config_with_exit_code_3() {
        let err = validate_text("version: 2\nnamespace: anime2\n", "anime2")
            .expect_err("config com versão inválida deve falhar");
        assert_eq!(err.code, 3, "código de config inválida: {}", err.message);
    }

    #[test]
    fn validate_does_not_double_prefix_parse_errors() {
        // M3: repo_config::parse já prefixa; o CLI não pode repetir "invalid config:".
        let err = validate_text("{", "anime2").expect_err("JSON inválido deve falhar");
        assert_eq!(err.code, 3, "código de config inválida: {}", err.message);
        assert!(err.message.starts_with("invalid config:"), "{}", err.message);
        assert!(
            !err.message.contains("invalid config: invalid config:"),
            "prefixo duplicado: {}",
            err.message
        );
    }
}
