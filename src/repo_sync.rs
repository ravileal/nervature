use anyhow::{bail, Context, Result};
use serde_json::Value;
use sqlx::SqlitePool;

use crate::db::config_sync::{self, NewConfigSyncRun};

pub const DEFAULT_CONFIG_PATH: &str = ".event-hub.yml";
pub const FALLBACK_CONFIG_PATHS: &[&str] = &[".event-hub/config.yml", ".event-hub.json"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GithubPush {
    pub repo: String,
    pub sha: String,
    pub ref_name: Option<String>,
    pub deleted: bool,
}

pub fn is_zero_sha(sha: &str) -> bool {
    !sha.is_empty() && sha.chars().all(|c| c == '0')
}

pub fn parse_github_push(payload: &Value) -> Result<GithubPush> {
    let repo = payload
        .pointer("/repository/full_name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow::anyhow!("missing repository.full_name"))?
        .to_string();
    let sha = payload
        .get("after")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow::anyhow!("missing after sha"))?
        .to_string();
    let ref_name = payload
        .get("ref")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let deleted = payload.get("deleted").and_then(Value::as_bool).unwrap_or(false) || is_zero_sha(&sha);
    Ok(GithubPush {
        repo,
        sha,
        ref_name,
        deleted,
    })
}

#[derive(Debug, Clone)]
pub struct FetchedConfig {
    pub path: String,
    pub content: String,
}

pub trait ConfigFetcher {
    fn fetch_config(
        &self,
        repo: &str,
        path: &str,
        sha: &str,
    ) -> impl std::future::Future<Output = Result<Option<String>>> + Send;
}

#[derive(Clone)]
pub struct GithubConfigFetcher {
    client: reqwest::Client,
    token: Option<String>,
}

impl GithubConfigFetcher {
    pub fn from_env(client: reqwest::Client) -> Self {
        let token = std::env::var("GITHUB_TOKEN")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| std::env::var("GH_TOKEN").ok().filter(|s| !s.trim().is_empty()));
        Self { client, token }
    }

    pub fn new(client: reqwest::Client, token: Option<String>) -> Self {
        Self { client, token }
    }
}

impl ConfigFetcher for GithubConfigFetcher {
    async fn fetch_config(&self, repo: &str, path: &str, sha: &str) -> Result<Option<String>> {
        let (owner, name) = split_repo(repo)?;
        if let Some(token) = self.token.as_deref() {
            let url = format!(
                "https://api.github.com/repos/{owner}/{name}/contents/{path}?ref={sha}"
            );
            let resp = self
                .client
                .get(&url)
                .header("Accept", "application/vnd.github.raw+json")
                .header("User-Agent", "event-hub")
                .bearer_auth(token)
                .send()
                .await
                .with_context(|| format!("fetching github contents {repo} {path}@{sha}"))?;
            if resp.status() == reqwest::StatusCode::NOT_FOUND {
                return Ok(None);
            }
            if !resp.status().is_success() {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                bail!("github contents fetch failed: {status}: {body}");
            }
            return Ok(Some(resp.text().await.context("reading github contents body")?));
        }

        // No token: try public raw.
        let url = format!("https://raw.githubusercontent.com/{owner}/{name}/{sha}/{path}");
        let resp = self
            .client
            .get(&url)
            .header("User-Agent", "event-hub")
            .send()
            .await
            .with_context(|| format!("fetching raw github content {repo} {path}@{sha}"))?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            bail!("raw github fetch failed: {status}: {body}");
        }
        Ok(Some(resp.text().await.context("reading raw github body")?))
    }
}

fn split_repo(repo: &str) -> Result<(&str, &str)> {
    let mut parts = repo.splitn(2, '/');
    let owner = parts.next().unwrap_or("").trim();
    let name = parts.next().unwrap_or("").trim();
    if owner.is_empty() || name.is_empty() || name.contains('/') {
        bail!("invalid repo full_name {repo:?} (expected owner/name)");
    }
    Ok((owner, name))
}

pub fn config_path_candidates(mapped: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let primary = mapped.trim();
    let primary = if primary.is_empty() { DEFAULT_CONFIG_PATH } else { primary };
    out.push(primary.to_string());
    for p in FALLBACK_CONFIG_PATHS {
        if !out.iter().any(|x| x == p) {
            out.push((*p).to_string());
        }
    }
    out
}

pub async fn fetch_first_existing<F: ConfigFetcher + Sync>(
    fetcher: &F,
    repo: &str,
    sha: &str,
    candidates: &[String],
) -> Result<Option<FetchedConfig>> {
    for path in candidates {
        if let Some(content) = fetcher.fetch_config(repo, path, sha).await? {
            return Ok(Some(FetchedConfig {
                path: path.clone(),
                content,
            }));
        }
    }
    Ok(None)
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct SyncOutcome {
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub provider: String,
    pub repo: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ref_name: Option<String>,
    pub sha: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deduped: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ignored: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<crate::provision::Summary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub changed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl SyncOutcome {
    fn ignored(provider: &str, repo: &str, sha: &str, ref_name: Option<String>, reason: &str) -> Self {
        Self {
            status: "ignored".to_string(),
            reason: Some(reason.to_string()),
            provider: provider.to_string(),
            repo: repo.to_string(),
            namespace: None,
            ref_name,
            sha: sha.to_string(),
            config_path: None,
            deduped: None,
            ignored: Some(true),
            summary: None,
            changed: None,
            run_id: None,
            error: None,
        }
    }
}

pub async fn sync_github_push<F: ConfigFetcher + Sync>(
    pool: &SqlitePool,
    fetcher: &F,
    payload: &Value,
) -> Result<SyncOutcome> {
    let push = parse_github_push(payload)?;
    let provider = "github";

    if push.deleted {
        let _run = config_sync::insert_sync_run(
            pool,
            &NewConfigSyncRun {
                provider,
                repo: &push.repo,
                namespace: "",
                ref_name: push.ref_name.as_deref(),
                sha: &push.sha,
                config_path: None,
                status: "ignored",
                summary_json: None,
                error: Some("deleted_ref"),
                config_body: None,
            },
        )
        .await?;
        return Ok(SyncOutcome {
            run_id: Some(_run.id),
            ..SyncOutcome::ignored(provider, &push.repo, &push.sha, push.ref_name, "deleted_ref")
        });
    }

    let mapping = config_sync::find_mapping_by_repo(pool, provider, &push.repo).await?;
    let Some(mapping) = mapping else {
        let _run = config_sync::insert_sync_run(
            pool,
            &NewConfigSyncRun {
                provider,
                repo: &push.repo,
                namespace: "",
                ref_name: push.ref_name.as_deref(),
                sha: &push.sha,
                config_path: None,
                status: "ignored",
                summary_json: None,
                error: Some("no_mapping"),
                config_body: None,
            },
        )
        .await?;
        return Ok(SyncOutcome {
            run_id: Some(_run.id),
            ..SyncOutcome::ignored(provider, &push.repo, &push.sha, push.ref_name, "no_mapping")
        });
    };
    if mapping.enabled == 0 {
        let _run = config_sync::insert_sync_run(
            pool,
            &NewConfigSyncRun {
                provider,
                repo: &push.repo,
                namespace: &mapping.namespace,
                ref_name: push.ref_name.as_deref(),
                sha: &push.sha,
                config_path: Some(&mapping.config_path),
                status: "ignored",
                summary_json: None,
                error: Some("mapping_disabled"),
                config_body: None,
            },
        )
        .await?;
        return Ok(SyncOutcome {
            run_id: Some(_run.id),
            namespace: Some(mapping.namespace),
            config_path: Some(mapping.config_path),
            ..SyncOutcome::ignored(provider, &push.repo, &push.sha, push.ref_name, "mapping_disabled")
        });
    }

    if config_sync::has_applied_run(pool, provider, &push.repo, &push.sha).await? {
        let _run = config_sync::insert_sync_run(
            pool,
            &NewConfigSyncRun {
                provider,
                repo: &push.repo,
                namespace: &mapping.namespace,
                ref_name: push.ref_name.as_deref(),
                sha: &push.sha,
                config_path: Some(&mapping.config_path),
                status: "deduped",
                summary_json: None,
                error: None,
                config_body: None,
            },
        )
        .await?;
        return Ok(SyncOutcome {
            status: "deduped".to_string(),
            reason: None,
            provider: provider.to_string(),
            repo: push.repo,
            namespace: Some(mapping.namespace),
            ref_name: push.ref_name,
            sha: push.sha,
            config_path: Some(mapping.config_path),
            deduped: Some(true),
            ignored: None,
            summary: None,
            changed: None,
            run_id: Some(_run.id),
            error: None,
        });
    }

    let candidates = config_path_candidates(&mapping.config_path);
    let fetched = match fetch_first_existing(fetcher, &push.repo, &push.sha, &candidates).await {
        Ok(v) => v,
        Err(e) => {
            let err = e.to_string();
            let _run = config_sync::insert_sync_run(
                pool,
                &NewConfigSyncRun {
                    provider,
                    repo: &push.repo,
                    namespace: &mapping.namespace,
                    ref_name: push.ref_name.as_deref(),
                    sha: &push.sha,
                    config_path: Some(&mapping.config_path),
                    status: "error",
                    summary_json: None,
                    error: Some(&err),
                    config_body: None,
                },
            )
            .await?;
            return Ok(SyncOutcome {
                status: "error".to_string(),
                reason: Some("fetch_failed".to_string()),
                provider: provider.to_string(),
                repo: push.repo,
                namespace: Some(mapping.namespace),
                ref_name: push.ref_name,
                sha: push.sha,
                config_path: Some(mapping.config_path),
                deduped: None,
                ignored: None,
                summary: None,
                changed: None,
                run_id: Some(_run.id),
                error: Some(err),
            });
        }
    };
    let Some(fetched) = fetched else {
        let err = format!("config file not found (tried: {})", candidates.join(", "));
        let _run = config_sync::insert_sync_run(
            pool,
            &NewConfigSyncRun {
                provider,
                repo: &push.repo,
                namespace: &mapping.namespace,
                ref_name: push.ref_name.as_deref(),
                sha: &push.sha,
                config_path: Some(&mapping.config_path),
                status: "error",
                summary_json: None,
                error: Some(&err),
                config_body: None,
            },
        )
        .await?;
        return Ok(SyncOutcome {
            status: "error".to_string(),
            reason: Some("config_not_found".to_string()),
            provider: provider.to_string(),
            repo: push.repo,
            namespace: Some(mapping.namespace),
            ref_name: push.ref_name,
            sha: push.sha,
            config_path: Some(mapping.config_path),
            deduped: None,
            ignored: None,
            summary: None,
            changed: None,
            run_id: Some(_run.id),
            error: Some(err),
        });
    };

    match crate::repo_config::apply_text(pool, &mapping.namespace, &fetched.content, false, false).await {
        Ok(report) => {
            let summary_json = serde_json::to_string(&report.summary).ok();
            let config_body = config_sync::storable_config_body("applied", &fetched.content);
            let _run = config_sync::insert_sync_run(
                pool,
                &NewConfigSyncRun {
                    provider,
                    repo: &push.repo,
                    namespace: &mapping.namespace,
                    ref_name: push.ref_name.as_deref(),
                    sha: &push.sha,
                    config_path: Some(&fetched.path),
                    status: "applied",
                    summary_json: summary_json.as_deref(),
                    error: None,
                    config_body,
                },
            )
            .await?;
            Ok(SyncOutcome {
                status: "applied".to_string(),
                reason: None,
                provider: provider.to_string(),
                repo: push.repo,
                namespace: Some(mapping.namespace),
                ref_name: push.ref_name,
                sha: push.sha,
                config_path: Some(fetched.path),
                deduped: Some(false),
                ignored: None,
                summary: Some(report.summary),
                changed: Some(report.changed),
                run_id: Some(_run.id),
                error: None,
            })
        }
        Err(e) => {
            let err = e.to_string();
            let _run = config_sync::insert_sync_run(
                pool,
                &NewConfigSyncRun {
                    provider,
                    repo: &push.repo,
                    namespace: &mapping.namespace,
                    ref_name: push.ref_name.as_deref(),
                    sha: &push.sha,
                    config_path: Some(&fetched.path),
                    status: "error",
                    summary_json: None,
                    error: Some(&err),
                    config_body: None,
                },
            )
            .await?;
            Ok(SyncOutcome {
                status: "error".to_string(),
                reason: Some("apply_failed".to_string()),
                provider: provider.to_string(),
                repo: push.repo,
                namespace: Some(mapping.namespace),
                ref_name: push.ref_name,
                sha: push.sha,
                config_path: Some(fetched.path),
                deduped: None,
                ignored: None,
                summary: None,
                changed: None,
                run_id: Some(_run.id),
                error: Some(err),
            })
        }
    }
}
