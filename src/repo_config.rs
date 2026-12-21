use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::routes::EventsConfig;

/// Versioned repo-owned config file (`.event-hub.yml` / `.json`).
///
/// Declares only this repo/namespace's scope; secrets stay in hub env/vars.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RepoConfigFile {
    pub version: u32,
    pub namespace: String,
    #[serde(default)]
    pub producers: std::collections::BTreeMap<String, crate::routes::Producer>,
    #[serde(default)]
    pub default_topic: Option<String>,
    #[serde(default)]
    pub topics: std::collections::BTreeMap<String, crate::routes::TopicConfig>,
    #[serde(default)]
    pub activities: Vec<crate::routes::ActivityConfig>,
    #[serde(default)]
    pub pipelines: Vec<crate::routes::PipelineConfig>,
    #[serde(default)]
    pub ephemeral_services: Vec<crate::routes::EphemeralServiceConfig>,
    /// Managed mDNS publisher: hub owns the A records for `names` when enabled.
    ///
    /// Absent keeps every pre-existing file valid and leaves mDNS to the legacy flags.
    #[serde(default)]
    pub mdns: crate::routes::MdnsConfig,
    /// Managed Nginx plugin: mode/instances/render inputs owned by the host nerv in
    /// `host-docker` mode. Absent keeps every pre-existing file valid (`container` mode).
    #[serde(default)]
    pub nginx: crate::routes::NginxConfig,
    /// Allowlist of external manifest sources (section `nerv_sources`).
    ///
    /// Absent keeps every pre-existing file valid and means no allowlist was declared
    /// (`None`, distinct from a present-but-empty section; see `nerv_source_access`).
    #[serde(default)]
    pub nerv_sources: Option<crate::routes::NervSourcesConfig>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ApplyReport {
    pub namespace: String,
    pub dry_run: bool,
    pub changed: bool,
    pub summary: crate::provision::Summary,
}

const MAX_CONFIG_BYTES: usize = 512 * 1024;

pub fn parse(text: &str) -> Result<RepoConfigFile> {
    if text.len() > MAX_CONFIG_BYTES {
        bail!(
            "config file too large ({} bytes > {} limit)",
            text.len(),
            MAX_CONFIG_BYTES
        );
    }
    // JSON first (strict), then YAML.
    match serde_json::from_str::<RepoConfigFile>(text) {
        Ok(v) => Ok(v),
        Err(json_err) => serde_yaml::from_str::<RepoConfigFile>(text).map_err(|yaml_err| {
            let trimmed = text.trim_start();
            if trimmed.starts_with('{') || trimmed.starts_with('[') {
                anyhow::anyhow!("invalid config: {json_err}")
            } else {
                anyhow::anyhow!("invalid config: {yaml_err}")
            }
        }),
    }
}

pub fn validate(cfg: &RepoConfigFile, expected_namespace: &str) -> Result<()> {
    if cfg.version != 1 {
        bail!("unsupported config version {} (expected 1)", cfg.version);
    }
    let ns = cfg.namespace.trim();
    if ns.is_empty() {
        bail!("namespace is required");
    }
    if ns != expected_namespace.trim() {
        bail!(
            "namespace mismatch: file declares {:?} but target is {:?}",
            cfg.namespace,
            expected_namespace
        );
    }
    if ns.len() > 64
        || !ns
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
    {
        bail!("namespace must be [a-z0-9_-] and <= 64 chars");
    }
    // Reject secrets embedded in config: secrets must come from hub env.
    scan_for_secrets(&serde_json::to_value(cfg).context("serializing config for validation")?)?;
    // Reuse existing structural validation by converting to EventsConfig.
    let events = to_events_config(cfg);
    // Single source of the mDNS rules lives in `MdnsConfig::validate` (also called by
    // `EventsConfig::validate`). An inactive block stays inert.
    events.mdns.validate().map_err(anyhow::Error::msg)?;
    // Same single-source rule as mDNS: `NginxConfig::validate` owns the nginx rules.
    events.nginx.validate().map_err(anyhow::Error::msg)?;
    // `NervSourcesConfig::validate` owns the allowlist rules (HTTPS-only, owner/repo, no dups).
    if let Some(nerv_sources) = &events.nerv_sources {
        nerv_sources.validate().map_err(anyhow::Error::msg)?;
    }
    // `PipelineConfig::validate` owns the declared-input rules. `EventsConfig::validate` calls it
    // too, but this function is the entry point of `/nerv/run` and `/nerv/update`, so the block
    // must be refused here, before `apply_text` writes anything.
    for pipeline in &cfg.pipelines {
        pipeline.validate().map_err(anyhow::Error::msg)?;
    }
    // Validate pipeline/topic references the same way provision expects.
    validate_references(&events)?;
    Ok(())
}

fn scan_for_secrets(v: &serde_json::Value) -> Result<()> {
    // Heuristic guardrail: block obvious inline secret fields.
    // Real secrets must be referenced via env/vars, not literals in the repo file.
    match v {
        serde_json::Value::Object(map) => {
            for (k, val) in map {
                let key = k.to_ascii_lowercase();
                if matches!(
                    key.as_str(),
                    "password" | "token" | "api_key" | "apikey" | "secret_value"
                ) {
                    if let Some(s) = val.as_str() {
                        if !s.is_empty() && !s.starts_with("${") {
                            bail!(
                                "inline secret field {:?} is not allowed; use env/var reference",
                                k
                            );
                        }
                    }
                }
                if key == "secret" {
                    // `secret` is allowed as an env reference name in existing schema
                    // (subscriber secret name/ref) but block obvious literal bearer values.
                    if let Some(s) = val.as_str() {
                        let st = s.trim();
                        if st.contains(' ') || st.len() > 128 {
                            bail!("subscriber secret must be a reference/name, not an inline secret value");
                        }
                    }
                }
                scan_for_secrets(val)?;
            }
        }
        serde_json::Value::Array(arr) => {
            for it in arr {
                scan_for_secrets(it)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn validate_references(cfg: &EventsConfig) -> Result<()> {
    // Basic structural checks; provision will enforce topic existence for outputs.
    for (name, _) in &cfg.topics {
        if name.trim().is_empty() {
            bail!("topic name cannot be empty");
        }
    }
    for a in &cfg.activities {
        if a.slug.trim().is_empty() {
            bail!("activity slug is required");
        }
        if let Some(t) = &a.topic {
            if t.trim().is_empty() {
                bail!("activity topic cannot be empty");
            }
        }
    }
    for p in &cfg.pipelines {
        if p.slug.trim().is_empty() || p.name.trim().is_empty() {
            bail!("pipeline slug and name are required");
        }
    }
    Ok(())
}

pub fn to_events_config(cfg: &RepoConfigFile) -> EventsConfig {
    EventsConfig {
        producers: cfg.producers.clone(),
        default_topic: cfg.default_topic.clone(),
        topics: cfg.topics.clone(),
        activities: cfg.activities.clone(),
        pipelines: cfg.pipelines.clone(),
        ephemeral_services: cfg.ephemeral_services.clone(),
        mdns: cfg.mdns.clone(),
        nginx: cfg.nginx.clone(),
        nerv_sources: cfg.nerv_sources.clone(),
        // Repo-owned config files do not carry the hub-local tray menu.
        tray: Default::default(),
    }
}

pub async fn apply_text(
    pool: &sqlx::SqlitePool,
    expected_namespace: &str,
    text: &str,
    dry_run: bool,
    prune: bool,
) -> Result<ApplyReport> {
    let cfg = parse(text)?;
    validate(&cfg, expected_namespace)?;
    let events = to_events_config(&cfg);
    let summary = crate::provision::aplicar(pool, &events, dry_run, prune)
        .await
        .map_err(|e| anyhow::anyhow!(e.to_string()))?;
    Ok(ApplyReport {
        namespace: cfg.namespace,
        dry_run,
        changed: summary.mudou(),
        summary,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_json_and_validate_namespace() {
        let y = r#"{
          "version": 1,
          "namespace": "anime2",
          "topics": { "anime.downloaded": { "description": "d", "subscribers": [] } }
        }"#;
        let cfg = parse(y).unwrap();
        validate(&cfg, "anime2").unwrap();
        assert!(validate(&cfg, "other").is_err());
    }

    #[test]
    fn parse_yaml() {
        let y =
            "version: 1\nnamespace: anime2\ntopics:\n  anime.downloaded:\n    subscribers: []\n";
        let cfg = parse(y).unwrap();
        validate(&cfg, "anime2").unwrap();
    }

    #[test]
    fn reject_wrong_version_and_inline_secret() {
        let bad = r#"{"version":2,"namespace":"a","topics":{}}"#;
        let cfg = parse(bad).unwrap();
        assert!(validate(&cfg, "a")
            .unwrap_err()
            .to_string()
            .contains("version"));

        let bad2 = r#"{"version":1,"namespace":"a","topics":{"t":{"subscribers":[{"name":"s","kind":"webhook","url":"http://x","secret":"Bearer supersecret with spaces"}]}}}"#;
        let cfg = parse(bad2).unwrap();
        let err = validate(&cfg, "a").unwrap_err().to_string();
        assert!(err.contains("secret"), "{err}");
    }

    #[test]
    fn reject_namespace_mismatch() {
        let y = r#"{"version":1,"namespace":"a","topics":{}}"#;
        let cfg = parse(y).unwrap();
        assert!(validate(&cfg, "b").is_err());
    }
}
