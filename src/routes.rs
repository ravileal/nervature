use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use crate::models::{ActivityPause, ActivitySchedule};

/// Table declarativa of routes of the `POST /ingest`, lida the vez in the boot.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EventsConfig {
    #[serde(default)]
    pub producers: BTreeMap<String, Producer>,
    #[serde(default)]
    pub default_topic: Option<String>,
    /// Topics + subscribers (secao `topics`): the hub reconcilia isso in the boot.
    /// Empty = modo antigo, without provisioning.
    #[serde(default)]
    pub topics: BTreeMap<String, TopicConfig>,
    /// Scheduled activities (secção `activities`): reconciled in the boot like the topics.
    ///
    /// `#[serde(default)]` keeps every file written before this section existed valid — absent
    /// means "no scheduling declared", which is exactly today's behaviour.
    #[serde(default)]
    pub activities: Vec<ActivityConfig>,
    /// Declarative pipelines (section `pipelines`): upserted by `slug` in the boot.
    ///
    /// `#[serde(default)]` keeps every file written before this section existed valid — absent
    /// means "this file does not manage pipelines", so nothing is disabled.
    #[serde(default)]
    pub pipelines: Vec<PipelineConfig>,
    /// Ephemeral docker services managed by the hub (sleep on idle, wake on access).
    #[serde(default)]
    pub ephemeral_services: Vec<EphemeralServiceConfig>,
    /// Managed mDNS publisher (section `mdns`): the hub publishes one A record per name.
    ///
    /// `#[serde(default)]` keeps every file written before this section existed valid — absent
    /// means `enabled: false`, so the legacy `--mdns-backend`/`--mdns-name` flags keep owning mDNS.
    #[serde(default)]
    pub mdns: MdnsConfig,
    /// Managed Nginx plugin (section `nginx`): owner mode, instances and render inputs.
    ///
    /// `#[serde(default)]` keeps every file written before this section existed valid — absent
    /// means `container` mode, i.e. `setup.sh` keeps ownership and the hub never writes.
    #[serde(default)]
    pub nginx: NginxConfig,
    /// Allowlist of external manifest sources (section `nerv_sources`).
    ///
    /// `#[serde(default)]` keeps every file written before this section existed valid. Absent
    /// (`None`) is NOT the same as present-but-empty: with no section the hub trusts the source
    /// an authenticated operator applied (see `nerv_source_access`); only a present section
    /// enforces its list.
    #[serde(default)]
    pub nerv_sources: Option<NervSourcesConfig>,
    /// Tray launcher menu (section `tray`): the labels the desktop client renders.
    ///
    /// `#[serde(default)]` keeps every file written before this section existed valid — absent
    /// means a disabled, empty menu.
    #[serde(default)]
    pub tray: TrayConfig,
}

impl Default for EventsConfig {
    fn default() -> Self {
        Self {
            producers: BTreeMap::new(),
            default_topic: None,
            topics: BTreeMap::new(),
            activities: Vec::new(),
            pipelines: Vec::new(),
            ephemeral_services: Vec::new(),
            mdns: MdnsConfig {
                enabled: false,
                names: Vec::new(),
                template: None,
                services: Vec::new(),
                domain: String::new(),
                address: String::new(),
                refresh_secs: MDNS_REFRESH_SECS_DEFAULT,
            },
            nginx: NginxConfig::default(),
            nerv_sources: None,
            tray: TrayConfig::default(),
        }
    }
}

/// Tray launcher menu (section `tray`): the hub owns the labels and the client only renders them.
///
/// An empty or absent block is inert (`enabled: false` / no items). `items` is validated even when
/// `enabled` is false: a disabled block still declares what would be served once enabled, so a
/// broken declaration fails at boot instead of at the first enable.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TrayConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub items: Vec<TrayItem>,
}

/// One entry of the tray menu: a script already registered in the executor, plus its label.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TrayItem {
    /// Script name, same rule as `POST /run` and pipeline stages (`comando_valido`).
    pub command: String,
    /// Human label shown in the tray menu, 1..=120 chars after trimming.
    pub label: String,
    /// Forwarded to `POST /run`; absent lets the executor apply its own default.
    #[serde(default)]
    pub timeout_ms: Option<u64>,
}

impl TrayConfig {
    /// Canonical validation of the block, shared by the boot-time `EventsConfig::validate`.
    ///
    /// Duplicates are refused because the menu would show two identical entries pointing at the
    /// same script; the command rule is reused from `comando_valido` (single source of truth).
    pub fn validate(&self) -> Result<(), String> {
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        for item in &self.items {
            if !comando_valido(&item.command) {
                return Err(format!(
                    "tray: command {:?} invalid (use 1..64 chars matching ^[a-z0-9][a-z0-9._-]*$)",
                    item.command
                ));
            }
            if !seen.insert(item.command.as_str()) {
                return Err(format!("tray: duplicate command {:?}", item.command));
            }
            let len = item.label.trim().chars().count();
            if !(1..=120).contains(&len) {
                return Err(format!(
                    "tray: command {:?}: label must be 1..120 chars",
                    item.command
                ));
            }
        }
        Ok(())
    }
}

/// Allowlist of external manifest sources (section `nerv_sources`).
///
/// The hub never fetches a URL it was not declared to trust: each rule pins one HTTPS domain and
/// the repos under it. An empty `allowed` list inside a PRESENT section trusts nothing.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(deny_unknown_fields)]
pub struct NervSourcesConfig {
    #[serde(default)]
    pub allowed: Vec<NervSourceRule>,
}

/// One trusted domain and the `owner/repo` entries under it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(deny_unknown_fields)]
pub struct NervSourceRule {
    /// Absolute HTTPS origin, e.g. `https://github.com`; `http://` and bare hosts are refused.
    #[serde(default)]
    pub domain: String,
    /// Repos under `domain` that may serve a manifest, each `owner/repo`.
    #[serde(default)]
    pub repos: Vec<String>,
}

impl NervSourcesConfig {
    /// Canonical allowlist decision: does `url` point at a repo this config trusts?
    ///
    /// Normalization is owned here (single source of truth): scheme must be HTTPS, the host is
    /// compared case-insensitively with the default port `443` normalized away, userinfo is
    /// refused, and the first two path segments must be `owner/repo` (case-insensitive, `.git`
    /// suffix ignored). Any URL whose host/repo pair is not listed fails closed.
    pub fn allows(&self, url: &str) -> bool {
        let Some((host, owner, repo)) = parse_https_repo(url) else {
            return false;
        };
        self.allowed.iter().any(|rule| {
            normalize_host(&rule.domain).as_deref() == Some(host.as_str())
                && rule.repos.iter().any(|entry| {
                    let entry = entry.trim();
                    let mut parts = entry.split('/');
                    let owner_rule = parts.next().unwrap_or_default();
                    let repo_rule = parts.next().unwrap_or_default();
                    parts.next().is_none()
                        && owner_rule.eq_ignore_ascii_case(&owner)
                        && repo_rule.eq_ignore_ascii_case(&repo)
                })
        })
    }

    /// Canonical validation of the block, shared by `RepoConfigFile::validate` and the boot-time
    /// `EventsConfig::validate`. An empty block is inert, never an error.
    pub fn validate(&self) -> Result<(), String> {
        let mut domains: BTreeSet<String> = BTreeSet::new();
        for rule in &self.allowed {
            let domain = rule.domain.trim();
            if !domain.starts_with("https://") {
                return Err(format!(
                    "nerv_sources: domain {:?} must start with https:// (only HTTPS sources are trusted)",
                    rule.domain
                ));
            }
            let host = domain.trim_start_matches("https://");
            if host.is_empty() {
                return Err(format!("nerv_sources: domain {domain:?} has an empty host"));
            }
            if host
                .chars()
                .any(|c| c.is_whitespace() || c == '/' || c == '@')
            {
                return Err(format!(
                    "nerv_sources: domain {domain:?} must be a bare HTTPS origin (no path, userinfo or spaces)"
                ));
            }
            // A rule is a bare HTTPS origin: only the default 443 may be spelled out. Any other
            // port (or a non-numeric/empty one) is a config error, never an inert rule.
            let (hostname, port) = match host.rsplit_once(':') {
                Some((hostname, port)) => (hostname, Some(port)),
                None => (host, None),
            };
            if hostname.is_empty() {
                return Err(format!("nerv_sources: domain {domain:?} has an empty host"));
            }
            if let Some(port) = port {
                if port != "443" {
                    return Err(format!(
                        "nerv_sources: domain {domain:?} has an invalid port {port:?} (only the default 443 may be omitted or written)"
                    ));
                }
            }
            if rule.repos.is_empty() {
                return Err(format!(
                    "nerv_sources: domain {domain:?}: `repos` must list at least one owner/repo entry"
                ));
            }
            // Duplicates are decided on the normalized host: `https://GitHub.com` and
            // `https://github.com` (or `:443`) are the same origin and must collide.
            let domain_key = normalize_host(domain).unwrap_or_else(|| domain.to_ascii_lowercase());
            if !domains.insert(domain_key) {
                return Err(format!("nerv_sources: duplicate domain {domain:?}"));
            }
            let mut repos: BTreeSet<String> = BTreeSet::new();
            for repo in &rule.repos {
                let repo = repo.trim();
                let mut parts = repo.split('/');
                let owner = parts.next().unwrap_or_default();
                let name = parts.next().unwrap_or_default();
                let shaped = parts.next().is_none() && valid_owner_repo(owner, name);
                if !shaped {
                    return Err(format!(
                        "nerv_sources: repo {repo:?} under {domain:?} must be owner/repo (no ref, path or spaces)"
                    ));
                }
                if !repos.insert(repo.to_ascii_lowercase()) {
                    return Err(format!(
                        "nerv_sources: duplicate repo {repo:?} under {domain:?}"
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Outcome of gating one manifest source URL against the hub allowlist (single canonical
/// decision; callers must not reimplement the absent-vs-present distinction).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NervSourceAccess {
    /// A present section lists this repo: accepted by the allowlist itself.
    Listed,
    /// No `nerv_sources` section is configured at all: accepted because the applying operator
    /// is authenticated and no allowlist was ever declared (callers log WARN naming the source).
    NoAllowlist,
    /// A present section does not list this repo (present-but-empty included): refused.
    Denied,
}

/// Canonical absent-vs-present gate for `url`.
///
/// `None` (section absent from the hub config) accepts any well-formed HTTPS repo URL as
/// `NoAllowlist`; `Some` delegates to `NervSourcesConfig::allows`, so a present-but-empty list
/// denies everything exactly as a list without the repo does.
pub fn nerv_source_access(config: Option<&NervSourcesConfig>, url: &str) -> NervSourceAccess {
    match config {
        None => NervSourceAccess::NoAllowlist,
        Some(block) if block.allows(url) => NervSourceAccess::Listed,
        Some(_) => NervSourceAccess::Denied,
    }
}

/// Normalized HTTPS origin host: lowercase, default `443` port removed.
///
/// Returns `None` for anything that is not a bare HTTPS origin, so a malformed rule can never
/// match a URL (fail closed).
fn normalize_host(domain: &str) -> Option<String> {
    let domain = domain.trim();
    let (scheme, rest) = domain.split_once("://")?;
    if !scheme.eq_ignore_ascii_case("https") {
        return None;
    }
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if authority.is_empty() {
        return None;
    }
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (authority, None),
    };
    if matches!(port, Some(port) if port != "443") {
        return None;
    }
    let host = host.to_ascii_lowercase();
    if host.is_empty() || host.chars().any(|c| c.is_whitespace()) {
        return None;
    }
    Some(host)
}

/// Parses `https://host[:443]/owner/repo[/...]` into `(host, owner, repo)`.
///
/// Returns `None` for a non-HTTPS scheme, userinfo, a non-default port, or a path without two
/// segments; callers treat that as "not allowed".
fn parse_https_repo(url: &str) -> Option<(String, String, String)> {
    let url = url.trim();
    let (scheme, rest) = url.split_once("://")?;
    if !scheme.eq_ignore_ascii_case("https") {
        return None;
    }
    let rest = rest.split(['?', '#']).next().unwrap_or_default();
    let (authority, path) = match rest.split_once('/') {
        Some((authority, path)) => (authority, path),
        None => (rest, ""),
    };
    if authority.is_empty() || authority.contains('@') {
        return None;
    }
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (authority, None),
    };
    if matches!(port, Some(port) if port != "443") {
        return None;
    }
    let host = host.to_ascii_lowercase();
    if host.is_empty() || host.chars().any(|c| c.is_whitespace()) {
        return None;
    }
    let mut segments = path.split('/').filter(|segment| !segment.is_empty());
    let owner = segments.next()?;
    let repo = segments.next()?;
    // Strip exactly one `.git` suffix: `repo.git` is `repo`, `repo.git.git` is not.
    let repo = repo.strip_suffix(".git").unwrap_or(repo);
    if repo.is_empty() {
        return None;
    }
    Some((host, owner.to_string(), repo.to_string()))
}

/// Parsed, canonical form of one external manifest source.
///
/// Single owner of the accepted source shapes; the hub and the CLI (Task 4) both use this.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NervSourceSpec {
    /// `github` for the shorthand `https://github.com/owner/repo@ref[:path]`, `https` for a raw
    /// HTTPS URL with an explicit pinned ref.
    pub kind: &'static str,
    /// URL the hub/CLI actually fetches (canonical raw URL for the GitHub shorthand).
    pub canonical_url: String,
    /// Pinned ref; present on every accepted shape (no floating branch).
    pub git_ref: Option<String>,
    /// Manifest path inside the source; never empty (`nerv.json` default).
    pub manifest_path: String,
}

impl NervSourceSpec {
    /// Logical GitHub URL (`https://github.com/<owner>/<repo>`) of a canonical raw GitHub URL.
    ///
    /// Lets a hub rule written against `github.com` authorize both the shorthand source and a raw
    /// `raw.githubusercontent.com/<owner>/<repo>/<ref>/<path>` input, even though the fetched URL
    /// lives on the raw host. Other hosts have no logical GitHub form.
    pub fn github_logical_url(&self) -> Option<String> {
        let rest = self
            .canonical_url
            .strip_prefix("https://raw.githubusercontent.com/")?;
        let mut segments = rest.split('/');
        let owner = segments.next()?;
        let repo = segments.next()?;
        if owner.is_empty() || repo.is_empty() {
            return None;
        }
        Some(format!("https://github.com/{owner}/{repo}"))
    }
}

/// Masks userinfo (`user:secret@`) and the query string before echoing a source in an error or
/// log: a source can carry credentials, and the hub answer must not leak them.
fn redact_source(source: &str) -> String {
    let Some((scheme, rest)) = source.split_once("://") else {
        return source.to_string();
    };
    let rest = rest.split(['?', '#']).next().unwrap_or_default();
    let (authority, tail) = match rest.split_once('/') {
        Some((authority, tail)) => (authority, format!("/{tail}")),
        None => (rest, String::new()),
    };
    let masked = match authority.rsplit_once('@') {
        Some((_, host)) => format!("***@{host}"),
        None => authority.to_string(),
    };
    format!("{scheme}://{masked}{tail}")
}

/// `owner/repo` shape shared by the allowlist rules and the source parser.
fn valid_owner_repo(owner: &str, repo: &str) -> bool {
    !owner.is_empty()
        && !repo.is_empty()
        && owner != "."
        && owner != ".."
        && repo != "."
        && repo != ".."
        && owner
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
        && repo
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
}

/// Parses an external manifest source into its canonical form.
///
/// Accepted (operator decision — the allowlist keeps `owner/repo`, no domain-only form):
/// - `https://github.com/<owner>/<repo>@<ref>[:<path>]` -> `github`, canonical
///   `https://raw.githubusercontent.com/<owner>/<repo>/<ref>/<path>`;
/// - an HTTPS raw URL containing `/<owner>/<repo>/` with an explicit pinned ref
///   (`/raw/<ref>/...`, `/refs/<ref>/...` or `<repo>@<ref>`), which stays canonical as-is.
///
/// Anything else (including `https://host/nerv.json`) is an error, never a silent accept.
pub fn parse_nerv_source(source: &str) -> Result<NervSourceSpec, String> {
    let source = source.trim();
    let shown = redact_source(source);
    if source.is_empty() {
        return Err("source is empty".to_string());
    }
    let (scheme, rest) = source
        .split_once("://")
        .ok_or_else(|| format!("source {shown:?} must be an absolute https:// URL"))?;
    if !scheme.eq_ignore_ascii_case("https") {
        return Err(format!("source {shown:?} must use https://"));
    }
    let rest = rest.split(['?', '#']).next().unwrap_or_default();
    let (authority, path) = rest.split_once('/').ok_or_else(|| {
        format!(
            "source {shown:?} must contain /<owner>/<repo>/ (domain-only URLs are not accepted)"
        )
    })?;
    if authority.is_empty() || authority.contains('@') {
        return Err(format!(
            "source {shown:?} must be a bare HTTPS host (no userinfo)"
        ));
    }
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (authority, None),
    };
    if host.is_empty() {
        return Err(format!("source {shown:?} has an empty host"));
    }
    if let Some(port) = port {
        if port != "443" {
            return Err(format!(
                "source {shown:?} has an invalid port {port:?} (only the default 443 is accepted)"
            ));
        }
    }
    let host = host.to_ascii_lowercase();

    // Shorthand: https://github.com/<owner>/<repo>@<ref>[:<path>]
    if host == "github.com" {
        let (repo_part, explicit_path) = match path.split_once(':') {
            Some((repo_part, explicit_path)) => (repo_part, Some(explicit_path)),
            None => (path, None),
        };
        let segments: Vec<&str> = repo_part.split('/').filter(|s| !s.is_empty()).collect();
        if segments.len() == 2 {
            if let Some((repo, git_ref)) = segments[1].split_once('@') {
                if !git_ref.is_empty() && valid_owner_repo(segments[0], repo) {
                    let manifest_path = explicit_path
                        .map(str::trim)
                        .map(|p| p.trim_start_matches('/'))
                        .filter(|p| !p.is_empty())
                        .unwrap_or("nerv.json")
                        .to_string();
                    let canonical_url = format!(
                        "https://raw.githubusercontent.com/{}/{}/{}/{}",
                        segments[0], repo, git_ref, manifest_path
                    );
                    return Ok(NervSourceSpec {
                        kind: "github",
                        canonical_url,
                        git_ref: Some(git_ref.to_string()),
                        manifest_path,
                    });
                }
            }
        }
    }

    // Canonical GitHub raw form written by this very parser:
    // https://raw.githubusercontent.com/<owner>/<repo>/<ref>/<path>
    // (`ref` is the segment right after the repo; a missing path defaults to `nerv.json`).
    if host == "raw.githubusercontent.com" {
        let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
        if segments.len() >= 3 {
            let (owner, repo, git_ref) = (segments[0], segments[1], segments[2]);
            if valid_owner_repo(owner, repo) && !git_ref.is_empty() {
                let manifest_path = if segments.len() > 3 {
                    segments[3..].join("/")
                } else {
                    "nerv.json".to_string()
                };
                return Ok(NervSourceSpec {
                    kind: "github",
                    canonical_url: source.to_string(),
                    git_ref: Some(git_ref.to_string()),
                    manifest_path,
                });
            }
        }
    }

    // Raw HTTPS URL with an explicit pinned ref.
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    if segments.len() < 3 {
        return Err(format!(
            "source {shown:?} must contain /<owner>/<repo>/<ref>/... (domain-only URLs such as https://host/nerv.json are not accepted)"
        ));
    }
    let (owner, repo_segment) = (segments[0], segments[1]);
    let (repo, at_ref) = match repo_segment.split_once('@') {
        Some((repo, git_ref)) => (repo, Some(git_ref)),
        None => (repo_segment, None),
    };
    if !valid_owner_repo(owner, repo) {
        return Err(format!(
            "source {shown:?} must contain /<owner>/<repo>/ (got {owner:?}/{repo:?})"
        ));
    }
    let tail = &segments[2..];
    let (git_ref, manifest_segments) = if let Some(git_ref) = at_ref {
        if git_ref.is_empty() {
            return Err(format!("source {shown:?} has an empty ref after '@'"));
        }
        (git_ref.to_string(), tail.to_vec())
    } else if tail.len() >= 2 && (tail[0] == "raw" || tail[0] == "refs") {
        (tail[1].to_string(), tail[2..].to_vec())
    } else {
        return Err(format!(
            "source {shown:?} must pin an explicit ref (/raw/<ref>/..., /refs/<ref>/... or <repo>@<ref>)"
        ));
    };
    let manifest_path = if manifest_segments.is_empty() {
        "nerv.json".to_string()
    } else {
        manifest_segments.join("/")
    };
    Ok(NervSourceSpec {
        kind: "https",
        canonical_url: source.to_string(),
        git_ref: Some(git_ref),
        manifest_path,
    })
}

/// Managed mDNS publisher (section `mdns`): `<name>.<domain>` -> `address` as an A record.
///
/// The hub runs in a bridge network, so it cannot discover the LAN IP (`hostname -i` returns the
/// container address); `address` is injected by the versioned config instead.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MdnsConfig {
    /// Single owner of the A records only when true; a disabled/absent block is inert.
    #[serde(default)]
    pub enabled: bool,
    /// Host labels published as `<name>.<domain>`, each `[a-z0-9._-]` and 1..=63 bytes.
    /// When `template` is set, this list is ignored and names are generated from the template.
    #[serde(default)]
    pub names: Vec<String>,
    /// Custom template for generating mDNS names.
    /// Placeholders: {service}, {env}, {hostname}, {domain}.
    /// Example: "{service}.{env}.{hostname}.local"
    /// When set, `names` is ignored and names are generated from this template
    /// combined with the list of services from the stack and environments from pipelines.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub template: Option<String>,
    /// List of service names to use with the template (e.g., ["anideck", "plex", "sonarr"]).
    /// Required when `template` is set.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub services: Vec<String>,
    /// Zone suffix, e.g. `ravipc-cachy.local`. Required when enabled.
    #[serde(default)]
    pub domain: String,
    /// IPv4 address published as the A record. Required (valid IPv4) when enabled.
    #[serde(default)]
    pub address: String,
    /// Watchdog interval in seconds: republish a publisher that died. A changed `address` is NOT
    /// picked up by the watchdog — repointing a name needs `withdraw` + `announce_addresses`
    /// (recreate/restart of the hub), never a silent rebind.
    #[serde(default = "default_mdns_refresh_secs")]
    pub refresh_secs: u64,
}

/// Default watchdog interval of the managed mDNS publisher.
pub const MDNS_REFRESH_SECS_DEFAULT: u64 = 15;

/// Upper bound of `refresh_secs` (one hour).
pub const MDNS_REFRESH_SECS_MAX: u64 = 3600;

fn default_mdns_refresh_secs() -> u64 {
    MDNS_REFRESH_SECS_DEFAULT
}

impl Default for MdnsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            names: Vec::new(),
            template: None,
            services: Vec::new(),
            domain: String::new(),
            address: String::new(),
            refresh_secs: MDNS_REFRESH_SECS_DEFAULT,
        }
    }
}

/// Validate a single DNS label (no dots allowed), 1..=63 bytes of [a-z0-9_-].
pub fn dns_label_valid(name: &str) -> bool {
    let bytes = name.as_bytes();
    (1..=63).contains(&bytes.len())
        && bytes.iter().all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_'))
}

/// Validate a full mDNS name (can be multiple DNS labels separated by dots).
/// Each label must be 1..=63 bytes of [a-z0-9_-], total length <= 253 bytes.
pub fn mdns_name_valid(name: &str) -> bool {
    let bytes = name.as_bytes();
    if !(1..=253).contains(&bytes.len()) {
        return false;
    }
    // Split by dots and validate each label
    name.split('.').all(|label| {
        let bytes = label.as_bytes();
        (1..=63).contains(&bytes.len())
            && bytes.iter().all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_'))
    })
}

impl MdnsConfig {
    /// Canonical validation of the block. A disabled block is inert: the legacy flags own mDNS,
    /// so placeholder values left in the file must never abort the boot.
    pub fn validate(&self) -> Result<(), String> {
        if !self.enabled {
            return Ok(());
        }
        // If template is set, validate template and services
        if let Some(template) = &self.template {
            if self.services.is_empty() {
                return Err("mdns: `services` list is required when `template` is set".to_string());
            }
            // Validate template contains at least one placeholder
            if !template.contains("{service}") && !template.contains("{env}") && !template.contains("{hostname}") && !template.contains("{domain}") {
                return Err("mdns: `template` must contain at least one placeholder ({service}, {env}, {hostname}, {domain})".to_string());
            }
            for service in &self.services {
                if !mdns_name_valid(service) {
                    return Err(format!(
                        "mdns: invalid service name {service:?} (use valid DNS labels)"
                    ));
                }
            }
        } else {
            if self.names.is_empty() {
                return Err("mdns: `names` must list at least one name when enabled".to_string());
            }
            for name in &self.names {
                if !mdns_name_valid(name) {
                    return Err(format!(
                        "mdns: invalid name {name:?} (use 1..=63 bytes of [a-z0-9._-])"
                    ));
                }
            }
        }
        let domain = self.domain.trim();
        if domain.is_empty() {
            return Err(
                "mdns: `domain` is required when enabled (e.g. ravipc-cachy.local)".to_string(),
            );
        }
        if domain.chars().any(|c| c.is_whitespace() || c == '/') {
            return Err(format!(
                "mdns: invalid domain {domain:?} (no spaces or slashes)"
            ));
        }
        // `auto` is resolved at boot by main.rs (resolve_mdns_config); accept it here.
        if !self.address.trim().eq_ignore_ascii_case("auto")
            && self.address.trim().parse::<std::net::Ipv4Addr>().is_err()
        {
            return Err(format!(
                "mdns: invalid IPv4 `address` {:?} (the hub cannot discover the LAN IP)",
                self.address
            ));
        }
        if !(1..=MDNS_REFRESH_SECS_MAX).contains(&self.refresh_secs) {
            return Err(format!(
                "mdns: `refresh_secs` must be 1..={MDNS_REFRESH_SECS_MAX} (got {})",
                self.refresh_secs
            ));
        }
        Ok(())
    }
}

/// Who owns the Nginx config of the stack (section `nginx.mode`).
///
/// `HostDocker` is the preferred owner: the host nerv renders and rewrites the bind-mounted conf
/// through the Docker plugin (gated by `--nginx-host-mode`). `Container` is the compatibility mode
/// where `setup.sh` keeps ownership and the hub only reports drift. `RemoteNerv` delegates
/// `plan/apply/status` to another nerv in the mesh.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum NginxMode {
    HostDocker,
    Container,
    RemoteNerv,
}

impl Default for NginxMode {
    fn default() -> Self {
        // Absent block = current deploy: the setup.sh owns the conf, the hub never writes.
        Self::Container
    }
}

/// Versioned Nginx plugin block (section `nginx`).
///
/// The render inputs live in the schema on purpose: in `host-docker` mode the nerv renders with
/// exactly these values, never with an implicit `.env` of the stack.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(deny_unknown_fields)]
pub struct NginxConfig {
    #[serde(default)]
    pub mode: NginxMode,
    #[serde(default)]
    pub instances: Vec<NginxInstanceConfig>,
    #[serde(default)]
    pub render: NginxRenderConfig,
    /// Only meaningful in `remote-nerv` mode; an explicit block is still validated everywhere.
    #[serde(default)]
    pub remote: Option<NginxRemoteConfig>,
}

/// One Nginx container the plugin may inspect/write/recreate, addressed by `name`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(deny_unknown_fields)]
pub struct NginxInstanceConfig {
    /// Logical name of the instance, `[a-z0-9._-]` and 1..=63 bytes (same label charset as mDNS).
    #[serde(default)]
    pub name: String,
    /// Compose project that owns the container (Docker label `com.docker.compose.project`).
    #[serde(default)]
    pub compose_project: String,
    /// Compose service of the Nginx container.
    #[serde(default)]
    pub service: String,
    /// Host absolute path of the generated conf that is bind-mounted into the container.
    #[serde(default)]
    pub config_path: String,
    /// Post-recreate HTTP probe (health) of the instance; the compose healthcheck is not trusted.
    #[serde(default)]
    pub health_url: String,
}

/// Render inputs of the `host-docker` mode (template -> player -> lan-domain -> headless).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(deny_unknown_fields)]
pub struct NginxRenderConfig {
    /// Absolute host path of the stack directory whose scripts render the conf.
    #[serde(default)]
    pub stack: String,
    #[serde(default)]
    pub player: String,
    #[serde(default)]
    pub lan_domain: String,
    #[serde(default)]
    pub vpn_domain: String,
    #[serde(default)]
    pub netns: String,
    #[serde(default)]
    pub name_prefix: String,
    #[serde(default)]
    pub headless: bool,
}

/// Target of the `remote-nerv` mode: exactly one of a mesh peer name or an explicit base URL.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(deny_unknown_fields)]
pub struct NginxRemoteConfig {
    #[serde(default)]
    pub peer_name: Option<String>,
    #[serde(default)]
    pub base_url: Option<String>,
}

impl NginxConfig {
    /// Canonical validation of the block, shared by `RepoConfigFile::validate` and the boot-time
    /// `EventsConfig::validate`. An empty/absent block is inert (`container` mode, nothing owned).
    ///
    /// An unknown `mode` never reaches this point: the typed enum fails closed at parse time.
    pub fn validate(&self) -> Result<(), String> {
        let mut names: BTreeSet<&str> = BTreeSet::new();
        for instance in &self.instances {
            instance.validate()?;
            if !names.insert(instance.name.as_str()) {
                return Err(format!(
                    "nginx: duplicate instance name {:?} (instances are addressed by name)",
                    instance.name
                ));
            }
        }
        if self.mode == NginxMode::HostDocker {
            if self.instances.is_empty() {
                return Err(
                    "nginx: mode `host-docker` requires at least one instance to own".to_string(),
                );
            }
            self.render.validate_host_inputs()?;
        }
        match (&self.mode, &self.remote) {
            (NginxMode::RemoteNerv, None) => Err(
                "nginx: mode `remote-nerv` requires `remote` with `peer_name` or `base_url`"
                    .to_string(),
            ),
            (_, Some(remote)) => remote.validate(),
            _ => Ok(()),
        }
    }
}

impl NginxInstanceConfig {
    fn validate(&self) -> Result<(), String> {
        if !dns_label_valid(&self.name) {
            return Err(format!(
                "nginx: instance has invalid `name` {:?} (use 1..=63 bytes of [a-z0-9._-])",
                self.name
            ));
        }
        for (field, value) in [
            ("compose_project", &self.compose_project),
            ("service", &self.service),
        ] {
            let trimmed = value.trim();
            if trimmed.is_empty()
                || trimmed.len() > 128
                || trimmed.chars().any(|c| c.is_whitespace() || c == '/')
            {
                return Err(format!(
                    "nginx instance {:?}: `{field}` must be a non-empty compose name (no spaces or slashes, <= 128 chars)",
                    self.name
                ));
            }
        }
        if !nginx_config_path_valid(&self.config_path) {
            return Err(format!(
                "nginx instance {:?}: `config_path` must be an absolute host path, not the root and without `..` (got {:?})",
                self.name, self.config_path
            ));
        }
        if !http_url_valid(&self.health_url) {
            return Err(format!(
                "nginx instance {:?}: `health_url` must be an absolute http(s) URL (got {:?})",
                self.name, self.health_url
            ));
        }
        Ok(())
    }
}

impl NginxRenderConfig {
    /// `host-docker` owns the render, so every input must come from the schema.
    fn validate_host_inputs(&self) -> Result<(), String> {
        if !nginx_stack_path_valid(&self.stack) {
            return Err(format!(
                "nginx: `render.stack` must be an absolute host path when mode is `host-docker` (got {:?})",
                self.stack
            ));
        }
        for (field, value) in [
            ("player", &self.player),
            ("lan_domain", &self.lan_domain),
            ("vpn_domain", &self.vpn_domain),
            ("netns", &self.netns),
            ("name_prefix", &self.name_prefix),
        ] {
            if value.trim().is_empty() {
                return Err(format!(
                    "nginx: `render.{field}` is required when mode is `host-docker`"
                ));
            }
        }
        Ok(())
    }
}

impl NginxRemoteConfig {
    /// Exactly one target, never both: a silent preference would hide a misconfigured peer.
    fn validate(&self) -> Result<(), String> {
        let peer = self
            .peer_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let url = self
            .base_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        match (peer, url) {
            (None, None) => Err(
                "nginx: `remote` requires `peer_name` or `base_url` (both are empty)".to_string(),
            ),
            (Some(_), Some(_)) => Err(
                "nginx: `remote` must set only one of `peer_name` or `base_url` (both are set)"
                    .to_string(),
            ),
            (Some(peer), None) => {
                if dns_label_valid(peer) {
                    Ok(())
                } else {
                    Err(format!(
                        "nginx: invalid remote `peer_name` {peer:?} (use 1..=63 bytes of [a-z0-9._-])"
                    ))
                }
            }
            (None, Some(url)) => {
                if http_url_valid(url) {
                    Ok(())
                } else {
                    Err(format!(
                        "nginx: invalid remote `base_url` {url:?} (use an absolute http(s) URL)"
                    ))
                }
            }
        }
    }
}

/// A generated conf path is a HOST absolute path (the daemon resolves the bind source): absolute,
/// not the root, no NUL and no `..` traversal. The permitted stack root itself is enforced by the
/// Docker plugin gate, which knows the deployment layout.
pub fn nginx_config_path_valid(path: &str) -> bool {
    data_dir_valido(path) && !path.split('/').any(|segment| segment == "..")
}

/// The stack directory of the render, same safety rules as a conf path.
pub fn nginx_stack_path_valid(path: &str) -> bool {
    nginx_config_path_valid(path)
}

/// Absolute `http(s)://host...` URL without whitespace: the shape every health probe/base URL has.
pub fn http_url_valid(url: &str) -> bool {
    let trimmed = url.trim();
    match trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
    {
        Some(rest) => !rest.is_empty() && !rest.chars().any(char::is_whitespace),
        None => false,
    }
}

/// One pipeline of the `pipelines` section: an ordered list of stages run as commands.
///
/// The stages are sequential in M2a. `slug` is the identity the reconcile matches on, so it must
/// follow the same format as an activity slug.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PipelineConfig {
    pub slug: String,
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub stages: Vec<StageConfig>,
    /// Named environment variable sets. A run can select one via input.environment.
    #[serde(default)]
    pub environments: BTreeMap<String, BTreeMap<String, String>>,
    /// Fields the run prompt asks for. Optional and skipped when empty so a manifest written
    /// before the block existed keeps the same canonical hash.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inputs: Vec<InputField>,
    /// Public repo the executor clones before the first stage and uses as the source of the
    /// stage commands (`<clone>/<scripts_path>` mounted at `/scripts`). Optional and skipped
    /// when absent so a manifest written before the block existed keeps the same canonical
    /// hash; absent means the worker falls back to the persisted manifest source (if any).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor_source: Option<ExecutorSourceConfig>,
    /// Default environment name used by `nrv pipeline run` when no `--environment` flag
    /// is provided and no TTY is available for the interactive prompt. Must be a key
    /// present in `environments`; validated at parse time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_environment: Option<String>,
    /// Service label used by queue blockers/events. Defaults to the pipeline slug in queue logic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    /// Stack label used by queue blockers/events. Absent means no stack.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stack: Option<String>,
    /// Named exclusive resources acquired by a run before it starts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub locks: Vec<String>,
    /// Pipeline dependencies that must be satisfied before a run is promoted.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<PipelineDependency>,
}

/// One pipeline prerequisite. `service` labels the blocker; `health_url` (when present) adds an
/// HTTP 2xx probe within `health_timeout_ms` (default handled by queue logic).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct PipelineDependency {
    pub pipeline: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub health_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub health_timeout_ms: Option<u64>,
}

/// Where the generic executor bootstrap clones the stage commands from. Declared by the
/// domain manifest (never hardcoded in the hub): an HTTPS public repo, an optional pinned
/// `ref` (absent = the persisted source's `git_ref`) and the scripts directory inside the
/// clone (default `executor/scripts`, the motor convention, not a domain rule).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutorSourceConfig {
    pub url: String,
    #[serde(default, rename = "ref", skip_serializing_if = "Option::is_none")]
    pub git_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scripts_path: Option<String>,
}

/// Default scripts directory inside an executor clone when the manifest does not declare one.
pub const EXECUTOR_SCRIPTS_PATH_DEFAULT: &str = "executor/scripts";

impl ExecutorSourceConfig {
    pub fn scripts_path_or_default(&self) -> &str {
        self.scripts_path
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .unwrap_or(EXECUTOR_SCRIPTS_PATH_DEFAULT)
    }

    /// Fail-closed shape rules, owned here with the rest of the schema: public HTTPS url
    /// without userinfo/whitespace, a ref that is safe as a single `git clone --branch`
    /// argv (no leading `-`, no `..`, no whitespace or shell metacharacters) and a
    /// `scripts_path` that is relative and cannot escape the clone root.
    pub fn validate(&self, slug: &str) -> Result<(), String> {
        let url = self.url.trim();
        if !executor_url_valid(url) {
            return Err(format!(
                "pipeline '{slug}': executor_source url invalid (use a non-empty public https:// URL without credentials)"
            ));
        }
        if let Some(git_ref) = self.git_ref.as_deref().map(str::trim) {
            if !executor_ref_valid(git_ref) {
                return Err(format!(
                    "pipeline '{slug}': executor_source ref invalid (use 1..=128 chars of [A-Za-z0-9._/-], no leading '-' and no '..')"
                ));
            }
        }
        if let Some(path) = self.scripts_path.as_deref().map(str::trim) {
            if !executor_scripts_path_valid(path) {
                return Err(format!(
                    "pipeline '{slug}': executor_source scripts_path invalid (use a relative path inside the clone, without '..')"
                ));
            }
        }
        Ok(())
    }
}

/// Public HTTPS clone URL: `https://<host>/<path>` with a non-empty host and path, no
/// whitespace, no userinfo (credentials never belong in a manifest).
pub fn executor_url_valid(url: &str) -> bool {
    let Some(rest) = url.strip_prefix("https://") else {
        return false;
    };
    if url.chars().any(char::is_whitespace) {
        return false;
    }
    let Some((authority, path)) = rest.split_once('/') else {
        return false;
    };
    !authority.is_empty()
        && !authority.contains('@')
        && !path.trim_matches('/').is_empty()
        && !path.contains('\\')
}

/// A git ref safe as one argv element: `[A-Za-z0-9._/-]`, 1..=128 chars, no leading `-`
/// (would read as a flag), no `..` (revision range / traversal) and no trailing `/` or `.`.
pub fn executor_ref_valid(git_ref: &str) -> bool {
    !git_ref.is_empty()
        && git_ref.len() <= 128
        && !git_ref.starts_with('-')
        && !git_ref.ends_with('/')
        && !git_ref.ends_with('.')
        && !git_ref.contains("..")
        && git_ref
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | '/'))
}

/// A directory path relative to the clone root: non-empty, no leading `/`, no backslash,
/// and no empty/`.`/`..` component — it can never escape the clone when joined.
pub fn executor_scripts_path_valid(path: &str) -> bool {
    !path.is_empty()
        && !path.starts_with('/')
        && !path.contains('\\')
        && path
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
}

/// Kind of a declared pipeline input; drives the CLI prompt.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum InputKind {
    /// Free text.
    #[default]
    Text,
    /// One of `options`.
    Select,
    /// Boolean yes/no answered as "true"/"false".
    Confirm,
    /// Sensitive value, prompted without echo and never persisted by the hub.
    Secret,
}

/// One declared input of a pipeline. `name` becomes `EVENT_HUB_INPUT_<NAME>` in the stage env.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct InputField {
    pub name: String,
    pub label: String,
    #[serde(default)]
    pub kind: InputKind,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub default: Option<String>,
    #[serde(default)]
    pub options: Vec<SelectOption>,
    #[serde(default)]
    pub help: Option<String>,
    /// Collection condition `NAME=value`: this field is only collected (prompted) and only
    /// required when the earlier declared input `NAME` resolves to `value`. Absent means
    /// unconditional. Skipped when absent, skipped serialization keeps pre-existing
    /// manifests on the same canonical hash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<String>,
    /// Internal input: still declared (defaults and explicit `--input` /
    /// file / env values apply) but never prompted interactively. Skipped
    /// when false, so pre-existing manifests keep the same canonical hash.
    #[serde(default, skip_serializing_if = "is_false")]
    pub hidden: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// One `select` option: either the legacy bare string (label == value) or a labeled object
/// `{value, label}` where the prompt shows `label` and the run carries `value`. Untagged so
/// both forms share the one canonical `options` list.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum SelectOption {
    /// `{value, label}` object form; a missing label displays the value itself.
    Labeled {
        value: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
    },
    /// Legacy bare string: the value is its own label.
    Legacy(String),
}

impl SelectOption {
    /// The value the run carries (and `default` resolves against).
    pub fn value(&self) -> &str {
        match self {
            SelectOption::Labeled { value, .. } => value,
            SelectOption::Legacy(value) => value,
        }
    }

    /// What the prompt displays: the label when declared, otherwise the value.
    pub fn display_label(&self) -> &str {
        match self {
            SelectOption::Labeled { value, label } => label.as_deref().unwrap_or(value),
            SelectOption::Legacy(value) => value,
        }
    }
}

impl InputField {
    /// Prompt items for a `select` field: display labels in declaration order.
    pub fn select_items(&self) -> Vec<String> {
        self.options
            .iter()
            .map(|option| option.display_label().to_string())
            .collect()
    }

    /// Index of the declared `default` among `options`, resolved by **value** (never label).
    pub fn select_default_index(&self) -> Option<usize> {
        let default = self.default.as_deref()?;
        self.options
            .iter()
            .position(|option| option.value() == default)
    }

    /// Whether `value` is one of the declared option values.
    pub fn allows_option_value(&self, value: &str) -> bool {
        self.options.iter().any(|option| option.value() == value)
    }

    /// Parses `when` into `(name, expected)`; `None` when absent or malformed
    /// (`PipelineConfig::validate` owns refusing the malformed form).
    pub fn when_condition(&self) -> Option<(String, String)> {
        self.when
            .as_ref()
            .and_then(|raw| raw.split_once('='))
            .map(|(name, value)| (name.trim().to_string(), value.to_string()))
    }
}

/// Canonical `when` gate shared by the CLI prompt and the hub's required check: an
/// unconditional field always passes; a conditional one passes when `resolved` carries the
/// referenced input with the expected value (an absent reference matches only an expected
/// empty value). A malformed `when` never passes — validation refuses it before this runs.
pub fn input_condition_met(field: &InputField, resolved: &BTreeMap<String, String>) -> bool {
    if field.when.is_none() {
        return true;
    }
    match field.when_condition() {
        Some((name, expected)) => resolved
            .get(&name)
            .map(|value| value == &expected)
            .unwrap_or(expected.is_empty()),
        None => false,
    }
}

impl PipelineConfig {
    /// Canonical validation of the declared `inputs` block. The pipeline shape (slug, stages,
    /// outputs) stays owned by `EventsConfig::validate_pipelines`.
    pub fn validate(&self) -> Result<(), String> {
        if let Some(source) = &self.executor_source {
            source.validate(&self.slug)?;
        }
        // Validate default_environment: if present, must be a declared environment
        if let Some(ref default_env) = self.default_environment {
            if !self.environments.contains_key(default_env) {
                return Err(format!(
                    "pipeline '{}': default_environment {:?} is not declared in environments (declared: {})",
                    self.slug,
                    default_env,
                    self.environments.keys().cloned().collect::<Vec<_>>().join(", ")
                ));
            }
        }
        let mut names: BTreeSet<&str> = BTreeSet::new();
        for input in &self.inputs {
            if !input_name_valid(&input.name) {
                return Err(format!(
                    "pipeline '{}': input '{}': name invalid (use 1..=64 chars matching ^[A-Z0-9_]+$)",
                    self.slug, input.name
                ));
            }
            if !names.insert(input.name.as_str()) {
                return Err(format!(
                    "pipeline '{}': input '{}' declared twice",
                    self.slug, input.name
                ));
            }
            if let Some(raw_when) = &input.when {
                let Some((ref_name, _value)) = raw_when.split_once('=') else {
                    return Err(format!(
                        "pipeline '{}': input '{}': when {:?} must be NAME=value referencing an earlier declared input",
                        self.slug, input.name, raw_when
                    ));
                };
                let ref_name = ref_name.trim();
                if ref_name == input.name || !names.contains(ref_name) {
                    return Err(format!(
                        "pipeline '{}': input '{}': when references '{ref_name}' which is not an earlier declared input",
                        self.slug, input.name
                    ));
                }
            }
            let label = input.label.trim();
            if label.is_empty() || label.chars().count() > 120 {
                return Err(format!(
                    "pipeline '{}': input '{}': label invalid (use 1..=120 non-blank chars)",
                    self.slug, input.name
                ));
            }
            match input.kind {
                InputKind::Select => {
                    if input.options.is_empty() {
                        return Err(format!(
                            "pipeline '{}': input '{}': kind 'select' requires a non-empty `options` list",
                            self.slug, input.name
                        ));
                    }
                    if let Some(default) = input.default.as_deref() {
                        if !input.allows_option_value(default) {
                            return Err(format!(
                                "pipeline '{}': input '{}': default '{default}' is not in `options`",
                                self.slug, input.name
                            ));
                        }
                    }
                }
                InputKind::Secret => {
                    if input.default.is_some() {
                        return Err(format!(
                            "pipeline '{}': input '{}': kind 'secret' cannot declare a default",
                            self.slug, input.name
                        ));
                    }
                }
                InputKind::Text | InputKind::Confirm => {}
            }
        }
        Ok(())
    }
}

/// One stage of a pipeline. `command` follows the same regex as `POST /run`; `outputs` reuse the
/// subscriber sink shape and rules.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct StageConfig {
    pub name: String,
    /// Legacy executor command name. Exactly one of `command`/`action`
    /// must be declared (enforced in `EventsConfig` stage validation).
    /// `None` (absent) is the action-only stage; legacy stages carry `Some`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    /// Builtin provision-engine action (e.g. `provision_stack`). Takes
    /// dispatch precedence over `command` when declared.
    #[serde(default)]
    pub action: Option<String>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub docker: bool,
    #[serde(default)]
    pub env: Vec<String>,
    #[serde(default)]
    pub outputs: Vec<crate::outputs::OutputSink>,
    #[serde(default)]
    pub max_attempts: Option<u32>,
    #[serde(default)]
    pub backoff_ms: Option<u64>,
    /// Stages that must succeed before this one starts. Empty means "after the previous stage"
    /// (linear default), preserving the original sequential behavior.
    #[serde(default)]
    pub depends_on: Vec<String>,
    /// When true the stage pauses for manual approval instead of executing a command.
    #[serde(default)]
    pub manual: bool,
    /// Input condition: the stage only runs when every entry matches the run input (string
    /// equality on `input[key]`). Absent/empty means always run. A non-matching stage is
    /// recorded as `skipped` and counts as a satisfied dependency for its dependents.
    #[serde(default)]
    pub when: BTreeMap<String, String>,
    /// HOST directory bind-mounted READ-WRITE at `/data` in the executor container, with
    /// `EVENT_HUB_DATA_DIR=/data` in its environment. Absent = no mount (historical behaviour).
    #[serde(default)]
    pub data_dir: Option<String>,
    /// Marks a deployment stage: queue event logic emits `deploy.*` events for it.
    #[serde(default, skip_serializing_if = "is_false")]
    pub deploy: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Producer {
    /// JSON Pointer in the body that decide the route (ex.: `/eventType`).
    pub selector: String,
    /// value of the selector -> list of topics.
    #[serde(default)]
    pub routes: BTreeMap<String, Vec<String>>,
    /// name of the campo of output -> JSON Pointer in the body of input.
    #[serde(default)]
    pub fields: BTreeMap<String, String>,
}

/// Um topic of the secao `topics`: the that the hub creates in the boot.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct TopicConfig {
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub subscribers: Vec<SubscriberConfig>,
}

/// Um subscriber declarado in the file. Os fields opcionais caem in the MESMO default of_the
/// `NewSubscriberRequest` (ver `db::subscribers::create_subscriber`), senao the reconcile
/// acusaria divergencia falsa in every boot.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SubscriberConfig {
    pub name: String,
    #[serde(default = "default_kind")]
    pub kind: String,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub secret: Option<String>,
    #[serde(default)]
    pub max_attempts: Option<i64>,
    #[serde(default)]
    pub backoff_ms: Option<i64>,
    #[serde(default)]
    pub timeout_ms: Option<i64>,
    /// Ferramenta de output do stdout do command (`stream`); legado — prefira `outputs`.
    #[serde(default)]
    pub output_kind: Option<String>,
    #[serde(default)]
    pub output_topic: Option<String>,
    /// Destinos declarados do stdout: `[{"kind":"event"|"stream","topic":"..."}]`.
    ///
    /// Declarar junto do par legado acima é ambíguo e recusa o boot.
    #[serde(default)]
    pub outputs: Option<Vec<crate::outputs::OutputSink>>,
    /// Gives the executor container the Docker socket (rw) and the stack dir (ro at `/stack`).
    #[serde(default)]
    pub docker: bool,
    /// Names of hub environment variables forwarded into this subscriber's command container.
    #[serde(default)]
    pub env: Vec<String>,
    /// HOST directory bind-mounted READ-WRITE at `/data` in the executor container, with
    /// `EVENT_HUB_DATA_DIR=/data` in its environment. Absent = no mount (historical behaviour).
    #[serde(default)]
    pub data_dir: Option<String>,
}

/// Ephemeral docker service: hub stops containers after idle and wakes on access.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct EphemeralServiceConfig {
    pub name: String,
    pub namespace: String,
    /// Docker container names/ids to stop/start together.
    #[serde(default)]
    pub containers: Vec<String>,
    /// Base URL to proxy to when running (e.g. http://127.0.0.1:3000).
    pub target_url: String,
    /// Dedicated gate listen port for access signal A.
    pub gate_port: u16,
    /// Stop containers after this many seconds without access.
    pub idle_after_seconds: u64,
    /// Max time to wait for container readiness on wake.
    pub wake_timeout_ms: u64,
    /// Optional health probe path (defaults to "/").
    #[serde(default)]
    pub health_path: Option<String>,
}

fn default_kind() -> String {
    String::from("webhook")
}

/// Uma activity declarada na secção `activities` do arquivo de topologia (§2.7).
///
/// It mirrors the create format (`NewActivityRequest`, §2.3) with one difference: `slug` is
/// **required**. The file names the activity it manages — deriving it from `name` on every boot
/// would collide with the row created by the previous boot and produce `name-2`, `name-3`, …
///
/// The optional fields behave like `PATCH`: absent means "do not touch what the bank has", which
/// is what keeps a second boot from rewriting every activity. `payload`, `headers`, `tags` and
/// `pauses` only count as a divergence when the file actually declares them.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ActivityConfig {
    /// `^[a-z0-9][a-z0-9-]{0,63}$`. Identidade estável: the reconcile casa por aqui.
    pub slug: String,
    pub name: String,
    /// Required for `publish_event`; optional (and normally absent) for `run_pipeline`.
    #[serde(default)]
    pub topic: Option<String>,
    pub schedule: ActivitySchedule,
    #[serde(default)]
    pub description: Option<String>,
    /// `publish_event` (the default) or `run_pipeline`.
    #[serde(default)]
    pub action: Option<String>,
    /// Pipeline slug for `run_pipeline`; ignored otherwise.
    #[serde(default)]
    pub pipeline: Option<String>,
    #[serde(default)]
    pub payload: Option<Value>,
    #[serde(default)]
    pub headers: Option<Value>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
    #[serde(default)]
    pub pauses: Option<Vec<ActivityPause>>,
    #[serde(default)]
    pub starts_at: Option<String>,
    #[serde(default)]
    pub ends_at: Option<String>,
    #[serde(default)]
    pub max_runs: Option<i64>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ErrorRotas {
    SemProdutores,
    ProdutorDesconhecido(String),
    ProdutorAmbiguo,
    SemTopicoPadrao,
}

/// `^[a-z0-9][a-z0-9._-]*$`, 1..=64 chars. Same rule as `POST /run`: the name becomes `argv[1]`
/// of the runner and never goes through a shell. Single source for the config and the route.
pub fn comando_valido(name: &str) -> bool {
    let bytes = name.as_bytes();
    (1..=64).contains(&bytes.len())
        && matches!(bytes[0], b'a'..=b'z' | b'0'..=b'9')
        && bytes[1..]
            .iter()
            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'-' | b'_'))
}

/// A `data_dir` is a HOST absolute path: the Docker daemon resolves the bind source on the host,
/// so a relative path would silently mount whatever the daemon's cwd happens to be. Trimmed
/// non-empty, starts with `/`, is not the root itself and carries no NUL. `Some("")` (or
/// whitespace-only) is invalid; only an absent/`None` value means "no mount".
pub fn data_dir_valido(s: &str) -> bool {
    let trimmed = s.trim();
    !trimmed.is_empty() && trimmed.starts_with('/') && trimmed != "/" && !s.contains('\0')
}

/// `^[A-Z0-9_]{1,64}$`: the env-style name of a declared pipeline input. Uppercase keeps the
/// injected `EVENT_HUB_INPUT_<NAME>` variable unambiguous.
pub fn input_name_valid(name: &str) -> bool {
    let bytes = name.as_bytes();
    (1..=64).contains(&bytes.len())
        && bytes
            .iter()
            .all(|b| matches!(b, b'A'..=b'Z' | b'0'..=b'9' | b'_'))
}

/// `^[a-z0-9][a-z0-9-]{0,63}$`: the stable identity format of activities, reused by pipelines.
pub fn slug_valido(slug: &str) -> bool {
    let bytes = slug.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return false;
    }
    if !(bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit()) {
        return false;
    }
    bytes
        .iter()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'-')
}

/// Outcome of the resolution: the topics, the origem and the payload already mapeado.
#[derive(Debug, PartialEq)]
pub struct Resolution {
    pub source: String,
    pub topics: Vec<String>,
    pub payload: Value,
}

impl EventsConfig {
    pub fn load(path: &Path) -> Result<Self> {
        Self::load_with_document(path).map(|(config, _)| config)
    }

    /// Reads the file **once** and returns the typed config plus the raw JSON document.
    ///
    /// Callers that need to inspect the presence of an optional section (the online reload) use
    /// this so the decision and the parsed value come from the same snapshot of the file.
    pub fn load_with_document(path: &Path) -> Result<(Self, Value)> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("lendo table of routes in {}", path.display()))?;
        let document: Value = serde_json::from_str(&raw)
            .with_context(|| format!("interpretando table of routes in {}", path.display()))?;
        let config: EventsConfig = serde_json::from_str(&raw)
            .with_context(|| format!("interpretando table of routes in {}", path.display()))?;
        Ok((config, document))
    }

    pub fn resolver(&self, origem: Option<&str>, body: &Value) -> Result<Resolution, ErrorRotas> {
        let (source, producer) = self.escolher_producer(origem)?;

        let key = body.pointer(&producer.selector).and_then(key_do_selector);

        let topics = match key.as_deref().and_then(|k| producer.routes.get(k)) {
            Some(list) if !list.is_empty() => list.clone(),
            _ => {
                let default = self
                    .default_topic
                    .as_deref()
                    .map(str::trim)
                    .unwrap_or_default();
                if default.is_empty() {
                    return Err(ErrorRotas::SemTopicoPadrao);
                }
                vec![default.to_string()]
            }
        };

        let mut payload = Map::new();
        payload.insert("source".to_string(), json!(source));
        for (campo, ponteiro) in &producer.fields {
            let value = body
                .pointer(ponteiro)
                .cloned()
                .unwrap_or_else(|| Value::String(String::new()));
            payload.insert(campo.clone(), value);
        }
        payload.insert("raw".to_string(), body.clone());

        Ok(Resolution {
            source,
            topics,
            payload: Value::Object(payload),
        })
    }

    /// Recusa the subida when the file cita topic that not exists in the secao `topics`.
    ///
    /// O producer and fire-and-forget: publicar in topic not_found returns 404 and the event
    /// if perde. Melhor not subir of the that subir cego (foi like this that the event `Rename` if
    /// perdia before of the topic `file.renamed` existir).
    ///
    /// The `pipelines` section is always validated, even without `topics`: a pipeline-only file is
    /// a valid config, but a stage that points at a missing output topic or carries an invalid
    /// command is still refused at boot.
    pub fn validate(&self) -> Result<(), String> {
        self.mdns.validate()?;
        self.nginx.validate()?;
        if let Some(nerv_sources) = &self.nerv_sources {
            nerv_sources.validate()?;
        }
        self.tray.validate()?;
        for (topic_name, topic) in &self.topics {
            for subscriber in &topic.subscribers {
                if let Some(data_dir) = subscriber.data_dir.as_deref() {
                    if !data_dir_valido(data_dir) {
                        return Err(format!(
                            "topic '{topic_name}' subscriber '{}': data_dir invalid '{data_dir}' (use an absolute host path, e.g. /srv/data)",
                            subscriber.name
                        ));
                    }
                }
            }
        }
        if !self.topics.is_empty() {
            let mut faltando: BTreeSet<&str> = BTreeSet::new();
            for producer in self.producers.values() {
                for topics in producer.routes.values() {
                    for topic in topics {
                        if !self.topics.contains_key(topic) {
                            faltando.insert(topic);
                        }
                    }
                }
            }
            // Atividade apontando para topico que nao existe agenda um slot que morre em
            // `topic_not_found` a cada tick — sem erro no boot e sem event entregue. Melhor recusar.
            for activity in &self.activities {
                // Only `publish_event` needs a topic; `run_pipeline` publishes nothing.
                if activity.action.as_deref().unwrap_or("publish_event") != "run_pipeline" {
                    let topic = activity.topic.as_deref().unwrap_or_default();
                    if !self.topics.contains_key(topic) {
                        faltando.insert(topic);
                    }
                }
            }
            if let Some(default) = self
                .default_topic
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                if !self.topics.contains_key(default) {
                    faltando.insert(default);
                }
            }
            if !faltando.is_empty() {
                return Err(format!(
                    "topics citados in the routes but ausentes of secao `topics`: {}",
                    faltando.into_iter().collect::<Vec<_>>().join(", ")
                ));
            }
        }
        for activity in &self.activities {
            match activity.action.as_deref().unwrap_or("publish_event") {
                "publish_event" => {
                    if activity
                        .topic
                        .as_deref()
                        .unwrap_or_default()
                        .trim()
                        .is_empty()
                    {
                        return Err(format!(
                            "activity '{}': topic is required for publish_event",
                            activity.slug
                        ));
                    }
                }
                "run_pipeline" => {
                    let Some(pipeline) = activity
                        .pipeline
                        .as_deref()
                        .map(str::trim)
                        .filter(|slug| !slug.is_empty())
                    else {
                        return Err(format!(
                            "activity '{}': pipeline is required for run_pipeline",
                            activity.slug
                        ));
                    };
                    if !self.pipelines.iter().any(|p| p.slug == pipeline) {
                        return Err(format!(
                            "activity '{}': pipeline '{}' is not declared in `pipelines`",
                            activity.slug, pipeline
                        ));
                    }
                }
                other => {
                    return Err(format!(
                        "activity '{}': unsupported action '{other}'",
                        activity.slug
                    ))
                }
            }
        }
        self.validate_ephemeral_services()?;
        self.validate_pipelines()
    }

    /// At least one declarative section owns the boot reconcile. An empty file keeps the old
    /// behaviour (no provisioning at all).
    ///
    /// The `mdns` and `nginx` blocks are deliberately NOT counted: they are owned by their
    /// plugins, not by provisioning. Counting them would let a plugin-only file enter
    /// `provision::aplicar` and, with `--config-prune`, retire the whole topology from a file that
    /// never declared one.
    pub fn has_declarative_section(&self) -> bool {
        !self.topics.is_empty()
            || !self.activities.is_empty()
            || !self.pipelines.is_empty()
            || !self.ephemeral_services.is_empty()
    }

    fn validate_ephemeral_services(&self) -> Result<(), String> {
        let mut names: BTreeSet<&str> = BTreeSet::new();
        let mut ports: BTreeSet<u16> = BTreeSet::new();
        for svc in &self.ephemeral_services {
            if !slug_valido(&svc.name) {
                return Err(format!(
                    "ephemeral service '{}': invalid name (use slug: [a-z0-9][a-z0-9-]{{0,63}})",
                    svc.name
                ));
            }
            if !names.insert(svc.name.as_str()) {
                return Err(format!("ephemeral service '{}': duplicate name", svc.name));
            }
            if !slug_valido(&svc.namespace) {
                return Err(format!(
                    "ephemeral service '{}': invalid namespace '{}' (use slug)",
                    svc.name, svc.namespace
                ));
            }
            if svc.containers.is_empty() || svc.containers.iter().any(|c| c.trim().is_empty()) {
                return Err(format!(
                    "ephemeral service '{}': containers must not be empty",
                    svc.name
                ));
            }
            let url = svc.target_url.trim();
            if !(url.starts_with("http://") || url.starts_with("https://")) {
                return Err(format!(
                    "ephemeral service '{}': target_url must start with http:// or https://",
                    svc.name
                ));
            }
            if svc.gate_port == 0 {
                return Err(format!(
                    "ephemeral service '{}': gate_port must be > 0",
                    svc.name
                ));
            }
            if !ports.insert(svc.gate_port) {
                return Err(format!(
                    "ephemeral service '{}': duplicate gate_port {}",
                    svc.name, svc.gate_port
                ));
            }
            if svc.idle_after_seconds < 30 {
                return Err(format!(
                    "ephemeral service '{}': idle_after_seconds must be >= 30",
                    svc.name
                ));
            }
            if svc.wake_timeout_ms < 1000 {
                return Err(format!(
                    "ephemeral service '{}': wake_timeout_ms must be >= 1000",
                    svc.name
                ));
            }
            if let Some(hp) = svc.health_path.as_deref() {
                if !hp.starts_with('/') {
                    return Err(format!(
                        "ephemeral service '{}': health_path must start with '/'",
                        svc.name
                    ));
                }
            }
        }
        Ok(())
    }

    fn validate_pipelines(&self) -> Result<(), String> {
        let mut slugs: BTreeSet<&str> = BTreeSet::new();
        for pipeline in &self.pipelines {
            if !slug_valido(&pipeline.slug) {
                return Err(format!(
                    "pipeline '{}': slug invalid (use ^[a-z0-9][a-z0-9-]{{0,63}}$)",
                    pipeline.slug
                ));
            }
            // The slug is the identity of the row: a duplicate in the file would make the second
            // boot fight the first (and the upsert would silently keep only the last one).
            if !slugs.insert(pipeline.slug.as_str()) {
                return Err(format!(
                    "pipeline '{}': declared twice in the section `pipelines`",
                    pipeline.slug
                ));
            }
            // The declared prompts are part of the config contract: refuse a malformed block
            // before provisioning or a run ever reaches it.
            pipeline.validate()?;
            if pipeline.stages.is_empty() {
                return Err(format!(
                    "pipeline '{}': at least one stage is required",
                    pipeline.slug
                ));
            }

            let mut stages: BTreeSet<&str> = BTreeSet::new();
            for stage in &pipeline.stages {
                let name = stage.name.trim();
                if name.is_empty() {
                    return Err(format!(
                        "pipeline '{}': stage name is required",
                        pipeline.slug
                    ));
                }
                if !stages.insert(name) {
                    return Err(format!(
                        "pipeline '{}': stage '{}' declared twice",
                        pipeline.slug, name
                    ));
                }
                // Exactly one execution declaration per stage: a legacy
                // `command` or a builtin `action`, never both, never neither.
                let declared_command = stage
                    .command
                    .as_deref()
                    .map(str::trim)
                    .filter(|command| !command.is_empty());
                let declared_action = stage
                    .action
                    .as_deref()
                    .map(str::trim)
                    .filter(|action| !action.is_empty());
                match (declared_command, declared_action) {
                    (Some(_), Some(_)) => {
                        return Err(format!(
                            "pipeline '{}' stage '{}': declares both `command` and `action` (declare exactly one)",
                            pipeline.slug, name
                        ));
                    }
                    (None, None) => {
                        return Err(format!(
                            "pipeline '{}' stage '{}': declares neither `command` nor `action` (declare exactly one)",
                            pipeline.slug, name
                        ));
                    }
                    (Some(command), None) => {
                        if !comando_valido(command) {
                            return Err(format!(
                                "pipeline '{}' stage '{}': command invalid (use 1..64 chars matching ^[a-z0-9][a-z0-9._-]*$)",
                                pipeline.slug, name
                            ));
                        }
                    }
                    (None, Some(action)) => {
                        if !comando_valido(action) {
                            return Err(format!(
                                "pipeline '{}' stage '{}': action invalid (use 1..64 chars matching ^[a-z0-9][a-z0-9._-]*$)",
                                pipeline.slug, name
                            ));
                        }
                    }
                }
                if let Some(data_dir) = stage.data_dir.as_deref() {
                    if !data_dir_valido(data_dir) {
                        return Err(format!(
                            "pipeline '{}' stage '{}': data_dir invalid '{data_dir}' (use an absolute host path, e.g. /srv/data)",
                            pipeline.slug, name
                        ));
                    }
                }
                // Same rules as `outputs.rs` (kind, topic format, duplicates)...
                let sinks = crate::outputs::validate(&stage.outputs)
                    .map_err(|e| format!("pipeline '{}' stage '{}': {e}", pipeline.slug, name))?;
                // ...and every output topic must be declared, event or stream: otherwise the
                // stdout of a stage would land in a topic nobody provisioned (silent loss).
                for sink in &sinks {
                    if !self.topics.contains_key(&sink.topic) {
                        return Err(format!(
                            "pipeline '{}' stage '{}': output topic '{}' does not exist in the `topics` section",
                            pipeline.slug, name, sink.topic
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    fn escolher_producer(&self, origem: Option<&str>) -> Result<(String, &Producer), ErrorRotas> {
        if let Some(origem) = origem.map(str::trim).filter(|s| !s.is_empty()) {
            let producer = self
                .producers
                .get(origem)
                .ok_or_else(|| ErrorRotas::ProdutorDesconhecido(origem.to_string()))?;
            return Ok((origem.to_string(), producer));
        }

        match self.producers.len() {
            0 => Err(ErrorRotas::SemProdutores),
            1 => {
                let (name, producer) = self.producers.iter().next().expect("a producer");
                Ok((name.clone(), producer))
            }
            _ => Err(ErrorRotas::ProdutorAmbiguo),
        }
    }
}

/// Converte the value apontado by the selector numa key of route.
fn key_do_selector(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Null => None,
        outro => serde_json::to_string(outro).ok(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXEMPLO: &str = r#"{
      "producers": {
        "sonarr": {
          "selector": "/eventType",
          "routes": {
            "Download":          ["media.imported"],
            "Grab":              ["episode.grabbed"],
            "SeriesAdd":         ["media.added"],
            "SeriesDelete":      ["series.removed", "cleanup"],
            "EpisodeFileDelete": ["file.removed"],
            "Rename":            ["file.renamed"]
          },
          "fields": {
            "event":      "/eventType",
            "title":      "/series/title",
            "series_id":   "/series/id",
            "path":     "/episodeFile/path",
            "season":   "/episodes/0/seasonNumber",
            "episodes":   "/episodes/0/episodeNumber",
            "download_id": "/downloadId"
          }
        }
      },
      "default_topic": "not.classified"
    }"#;

    fn config() -> EventsConfig {
        serde_json::from_str(EXEMPLO).expect("config of exemplo")
    }

    fn payload_download() -> Value {
        json!({
            "eventType": "Download",
            "series": {"id": 42, "title": "Test Hub", "tvdbId": 12345},
            "episodes": [{"seasonNumber": 1, "episodeNumber": 3}],
            "episodeFile": {"path": "/animes/Test Hub/S01And03.mkv"},
            "downloadId": "ABC123"
        })
    }

    const EXEMPLO_TOPICOS: &str = r#"{
      "topics": {
        "media.imported": {"description": "Imported", "subscribers": [
          {"name": "ptbr-subs", "kind": "webhook", "url": "http://ptbr-subs:8080/events"}]},
        "episode.grabbed": {"subscribers": []},
        "media.added": {"subscribers": []},
        "series.removed": {"subscribers": []},
        "file.removed": {"subscribers": []},
        "file.renamed": {"subscribers": []},
        "not.classified": {"subscribers": []}
      },
      "producers": {
        "sonarr": {
          "selector": "/eventType",
          "routes": {
            "Download": ["media.imported"],
            "Grab": ["episode.grabbed"],
            "SeriesAdd": ["media.added"],
            "SeriesDelete": ["series.removed"],
            "EpisodeFileDelete": ["file.removed"],
            "Rename": ["file.renamed"]
          },
          "fields": {}
        }
      },
      "default_topic": "not.classified"
    }"#;

    #[test]
    fn data_dir_valido_aceita_caminho_absoluto_e_recusa_o_resto() {
        assert!(data_dir_valido("/srv/data"));
        assert!(data_dir_valido("  /srv/data/sub  "));
        assert!(!data_dir_valido("relative/path"));
        assert!(!data_dir_valido("/"));
        assert!(!data_dir_valido("  "));
        assert!(!data_dir_valido(""));
        assert!(!data_dir_valido("/srv/data\0junk"));
    }

    #[test]
    fn validar_recusa_data_dir_relativo_em_subscriber() {
        let mut c: EventsConfig = serde_json::from_str(EXEMPLO_TOPICOS).expect("config");
        c.topics
            .get_mut("media.imported")
            .expect("topic")
            .subscribers[0]
            .data_dir = Some("relative/path".to_string());
        let error = c.validate().expect_err("deveria recusar");
        assert!(error.contains("data_dir"), "mensagem: {error}");
        assert!(error.contains("ptbr-subs"), "mensagem: {error}");

        c.topics
            .get_mut("media.imported")
            .expect("topic")
            .subscribers[0]
            .data_dir = Some("/srv/data".to_string());
        assert!(c.validate().is_ok());
    }

    #[test]
    fn validar_recusa_data_dir_relativo_em_stage() {
        let mut c: EventsConfig = serde_json::from_str(EXEMPLO_TOPICOS).expect("config");
        c.pipelines.push(PipelineConfig {
            default_environment: None,
            slug: "pipe".to_string(),
            name: "Pipe".to_string(),
            description: None,
            stages: vec![StageConfig {
                name: "s1".to_string(),
                command: Some("true".to_string()),
                action: None,
                timeout_ms: None,
                docker: false,
                env: Vec::new(),
                outputs: Vec::new(),
                max_attempts: None,
                backoff_ms: None,
                depends_on: Vec::new(),
                manual: false,
                when: BTreeMap::new(),
                data_dir: Some("relative/path".to_string()),
                deploy: false,
            }],
            environments: BTreeMap::new(),
            inputs: Vec::new(),
            executor_source: None,
            service: None,
            stack: None,
            locks: Vec::new(),
            depends_on: Vec::new(),
        });
        let error = c.validate().expect_err("deveria recusar");
        assert!(error.contains("data_dir"), "mensagem: {error}");
    }

    fn config_with_one_stage(command: &str, action: Option<&str>) -> EventsConfig {
        let mut c: EventsConfig = serde_json::from_str(EXEMPLO_TOPICOS).expect("config");
        c.pipelines.push(PipelineConfig {
            default_environment: None,
            slug: "pipe".to_string(),
            name: "Pipe".to_string(),
            description: None,
            stages: vec![StageConfig {
                name: "s1".to_string(),
                command: Some(command.to_string()),
                action: action.map(str::to_string),
                timeout_ms: None,
                docker: false,
                env: Vec::new(),
                outputs: Vec::new(),
                max_attempts: None,
                backoff_ms: None,
                depends_on: Vec::new(),
                manual: false,
                when: BTreeMap::new(),
                data_dir: None,
                deploy: false,
            }],
            environments: BTreeMap::new(),
            inputs: Vec::new(),
            executor_source: None,
            service: None,
            stack: None,
            locks: Vec::new(),
            depends_on: Vec::new(),
        });
        c
    }

    #[test]
    fn validar_aceita_stage_so_com_action_e_so_com_command() {
        // Builtin-only stage (the media manifest shape) loads and validates.
        let only_action = config_with_one_stage("", Some("provision_stack"));
        assert!(only_action.validate().is_ok(), "{:?}", only_action.validate().err());
        // Legacy command-only stage keeps validating untouched.
        let only_command = config_with_one_stage("pipeline-provision-stack", None);
        assert!(only_command.validate().is_ok(), "{:?}", only_command.validate().err());
    }

    #[test]
    fn validar_recusa_stage_com_command_e_action_ou_com_nenhum() {
        let both = config_with_one_stage("true", Some("provision_stack"));
        let err = both.validate().expect_err("both must be refused");
        assert!(err.contains("both `command` and `action`"), "mensagem: {err}");

        let neither = config_with_one_stage("", None);
        let err = neither.validate().expect_err("neither must be refused");
        assert!(err.contains("neither `command` nor `action`"), "mensagem: {err}");

        // Blank action counts as undeclared: command-only still passes,
        // blank-everything still refuses as neither.
        let blank_action = config_with_one_stage("true", Some("   "));
        assert!(blank_action.validate().is_ok(), "{:?}", blank_action.validate().err());
        let blank_both = config_with_one_stage("", Some(""));
        assert!(blank_both.validate().is_err());
    }

    #[test]
    fn validar_aprova_when_todo_topic_citado_exists() {
        let c: EventsConfig = serde_json::from_str(EXEMPLO_TOPICOS).expect("config");
        assert!(c.validate().is_ok());
    }

    #[test]
    fn stage_json_action_only_deserializes_missing_command() {
        // Regression (rollout bloqueio 1): a stage declaring only `action`
        // (as in the media-stack nerv.json) must deserialize — `command`
        // defaults to "" — and the exactly-one validation decides.
        fn config_with_stage_json(stage: serde_json::Value) -> EventsConfig {
            let mut value: serde_json::Value =
                serde_json::from_str(EXEMPLO_TOPICOS).expect("base config");
            value
                .as_object_mut()
                .expect("base config object")
                .insert(
                    "pipelines".to_string(),
                    serde_json::json!([{
                        "slug": "setup-apply",
                        "name": "Setup",
                        "stages": [stage],
                    }]),
                );
            serde_json::from_value(value).expect("config with staged pipeline must deserialize")
        }

        let only_action = config_with_stage_json(serde_json::json!({
            "name": "provision", "action": "provision_stack"
        }));
        let stage = &only_action.pipelines[0].stages[0];
        assert_eq!(stage.command, None);
        assert_eq!(stage.action.as_deref(), Some("provision_stack"));
        assert!(only_action.validate().is_ok(), "{:?}", only_action.validate().err());

        let only_command = config_with_stage_json(serde_json::json!({
            "name": "legacy", "command": "pipeline-provision-stack"
        }));
        assert!(only_command.validate().is_ok(), "{:?}", only_command.validate().err());

        let both = config_with_stage_json(serde_json::json!({
            "name": "both", "command": "true", "action": "provision_stack"
        }));
        let err = both.validate().expect_err("both must be refused");
        assert!(err.contains("both `command` and `action`"), "mensagem: {err}");

        let neither = config_with_stage_json(serde_json::json!({"name": "none"}));
        let err = neither.validate().expect_err("neither must be refused");
        assert!(err.contains("neither `command` nor `action`"), "mensagem: {err}");
    }

    #[test]
    fn validar_recusa_topic_citado_in_the_routes_e_missing() {
        let mut c: EventsConfig = serde_json::from_str(EXEMPLO_TOPICOS).expect("config");
        c.topics.remove("file.renamed");
        let error = c.validate().expect_err("deveria recusar");
        assert!(error.contains("file.renamed"), "mensagem: {error}");
    }

    #[test]
    fn validar_recusa_default_topic_missing() {
        let mut c: EventsConfig = serde_json::from_str(EXEMPLO_TOPICOS).expect("config");
        c.topics.remove("not.classified");
        assert!(c.validate().is_err());
    }

    #[test]
    fn validar_recusa_atividade_apontando_para_topic_ausente() {
        let mut c: EventsConfig = serde_json::from_str(EXEMPLO_TOPICOS).expect("config");
        c.activities.push(ActivityConfig {
            slug: "tick".to_string(),
            name: "Tick".to_string(),
            topic: Some("nao.declarado".to_string()),
            schedule: crate::models::ActivitySchedule {
                kind: "interval".to_string(),
                interval_minutes: Some(1),
                interval_seconds: None,
                at_time: None,
                weekday: None,
                day_of_month: None,
                once_at: None,
            },
            description: None,
            action: None,
            pipeline: None,
            payload: None,
            headers: None,
            tags: None,
            pauses: None,
            starts_at: None,
            ends_at: None,
            max_runs: None,
        });
        let error = c.validate().expect_err("deveria recusar");
        assert!(error.contains("nao.declarado"), "mensagem: {error}");

        // com o topico declarado a mesma atividade passa
        c.topics
            .insert("nao.declarado".to_string(), TopicConfig::default());
        assert!(c.validate().is_ok());
    }

    #[test]
    fn validar_ignora_file_sem_secao_topics() {
        let c: EventsConfig = serde_json::from_str(EXEMPLO).expect("config");
        assert!(c.validate().is_ok());
    }

    #[test]
    fn selector_por_json_pointer_decide_a_route() {
        let r = config()
            .resolver(None, &payload_download())
            .expect("resolve");
        assert_eq!(r.source, "sonarr");
        assert_eq!(r.topics, vec!["media.imported"]);
    }

    #[test]
    fn fields_usam_json_pointer_e_missing_vira_string_vazia() {
        let r = config()
            .resolver(None, &payload_download())
            .expect("resolve");
        assert_eq!(r.payload["event"], json!("Download"));
        assert_eq!(r.payload["title"], json!("Test Hub"));
        assert_eq!(r.payload["series_id"], json!(42));
        assert_eq!(r.payload["season"], json!(1));
        assert_eq!(r.payload["episodes"], json!(3));
        assert_eq!(r.payload["path"], json!("/animes/Test Hub/S01And03.mkv"));
        assert_eq!(r.payload["download_id"], json!("ABC123"));
        assert_eq!(r.payload["source"], json!("sonarr"));
        assert_eq!(r.payload["raw"], payload_download());

        // SeriesAdd not tem episodeFile/episodes/downloadId: tudo vira "".
        let add = json!({
            "eventType": "SeriesAdd",
            "series": {"id": 42, "title": "Test Hub", "tvdbId": 12345}
        });
        let r = config().resolver(None, &add).expect("resolve");
        assert_eq!(r.topics, vec!["media.added"]);
        assert_eq!(r.payload["path"], json!(""));
        assert_eq!(r.payload["season"], json!(""));
        assert_eq!(r.payload["download_id"], json!(""));
    }

    #[test]
    fn uma_route_vira_n_topics() {
        let r = config()
            .resolver(None, &json!({"eventType": "SeriesDelete"}))
            .expect("resolve");
        assert_eq!(r.topics, vec!["series.removed", "cleanup"]);
    }

    #[test]
    fn nada_casou_cai_no_default_topic() {
        let r = config()
            .resolver(None, &json!({"eventType": "Test"}))
            .expect("resolve");
        assert_eq!(r.topics, vec!["not.classified"]);
    }

    #[test]
    fn default_topic_empty_e_error() {
        let mut c = config();
        c.default_topic = None;
        assert_eq!(
            c.resolver(None, &json!({"eventType": "Test"})),
            Err(ErrorRotas::SemTopicoPadrao)
        );
    }

    #[test]
    fn origem_escolhe_o_producer() {
        let c = config();
        assert_eq!(
            c.resolver(Some("nope"), &json!({})),
            Err(ErrorRotas::ProdutorDesconhecido("nope".to_string()))
        );
        let r = c
            .resolver(Some("sonarr"), &json!({"eventType": "Grab"}))
            .expect("resolve");
        assert_eq!(r.source, "sonarr");
        assert_eq!(r.topics, vec!["episode.grabbed"]);
    }

    #[test]
    fn sem_producers_e_ambiguous() {
        let empty: EventsConfig =
            serde_json::from_str(r#"{"producers":{},"default_topic":"x"}"#).unwrap();
        assert_eq!(
            empty.resolver(None, &json!({})),
            Err(ErrorRotas::SemProdutores)
        );

        let two: EventsConfig = serde_json::from_str(
            r#"{"producers":{"a":{"selector":"/e"},"b":{"selector":"/e"}},"default_topic":"x"}"#,
        )
        .unwrap();
        assert_eq!(
            two.resolver(None, &json!({})),
            Err(ErrorRotas::ProdutorAmbiguo)
        );
    }
}
