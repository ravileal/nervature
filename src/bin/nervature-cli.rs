//! CLI fino sobre a API do Nervature. Ver spec `docs/superpowers/specs/2026-12-08-cli-fino-design.md`.

use anyhow::Result;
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

fn main() {}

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
}
