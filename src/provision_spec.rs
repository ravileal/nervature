//! Declarative provision manifest (`provision.yaml`): strict parsing,
//! semantic validation and pure input resolution.
//!
//! The YAML carries declarations only — no shell strings, no secret values,
//! no free commands. Every nested struct denies unknown fields, so a typo
//! or a legacy key (explicit ports, project names, stack dirs as user
//! inputs) fails before any side effect instead of silently changing a run.
//!
//! Decisions owned here (single owner, per the design): the closed builtin
//! action catalog, the product vocabulary (never `headless`), per-run
//! isolation policy shape, and the secret redaction contract. This module
//! does no filesystem, network or process work.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, Result};
use serde::{Deserialize, Serialize};

const MAX_SPEC_BYTES: usize = 512 * 1024;

/// Closed catalog of builtin stage actions. A stage naming anything else
/// fails validation before any side effect; dispatch (Task 4) maps these
/// names onto typed enum variants and never accepts a free command.
pub const BUILTIN_ACTIONS: &[&str] = &["provision", "sync-stack", "verify"];

pub fn is_builtin_action(action: &str) -> bool {
    BUILTIN_ACTIONS.contains(&action)
}

/// Media-stack product profile. `headless` is deliberately not a variant:
/// as a profile key it fails deserialization, as an input or option value
/// it fails [`Product::parse_name`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Product {
    #[default]
    Anideck,
    Plex,
    Jellyfin,
}

impl Product {
    pub fn as_str(&self) -> &'static str {
        match self {
            Product::Anideck => "anideck",
            Product::Plex => "plex",
            Product::Jellyfin => "jellyfin",
        }
    }

    pub fn parse_name(value: &str) -> Result<Self> {
        match value.trim() {
            "anideck" => Ok(Product::Anideck),
            "plex" => Ok(Product::Plex),
            "jellyfin" => Ok(Product::Jellyfin),
            other => bail!(
                "unknown product {other:?} (expected anideck, plex or jellyfin)"
            ),
        }
    }
}

/// A secret value (e.g. the Plex claim token). Only `[redacted]` is ever
/// printed or serialized: `Debug` and `Serialize` both emit the marker, so
/// a resolved plan snapshot, progress event or failure summary can never
/// leak the value by formatting it.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretValue(String);

impl SecretValue {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// The wrapped secret. Call sites must keep it out of logs, events,
    /// plans and argv rendering.
    pub fn expose(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.trim().is_empty()
    }
}

impl fmt::Debug for SecretValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[redacted]")
    }
}

impl Serialize for SecretValue {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str("[redacted]")
    }
}

/// One declared user input. `default: "$cwd"` on `media_dir` means "the
/// run's working directory", resolved by [`resolve_inputs`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpecInputsDecl {
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub default: Option<String>,
    #[serde(default)]
    pub secret: bool,
    #[serde(default)]
    pub options: Vec<String>,
}

impl Default for SpecInputsDecl {
    fn default() -> Self {
        Self {
            required: false,
            default: None,
            secret: false,
            options: Vec::new(),
        }
    }
}

/// The four user-facing inputs of the manifest. Ports, project name and
/// stack destination are never inputs — they are engine decisions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpecInputs {
    #[serde(default)]
    pub media_dir: SpecInputsDecl,
    #[serde(default)]
    pub product: SpecInputsDecl,
    #[serde(default)]
    pub lan_domain: SpecInputsDecl,
    #[serde(default)]
    pub plex_claim: SpecInputsDecl,
}

impl Default for SpecInputs {
    fn default() -> Self {
        Self {
            media_dir: SpecInputsDecl {
                required: true,
                default: Some("$cwd".to_string()),
                secret: false,
                options: Vec::new(),
            },
            product: SpecInputsDecl {
                required: true,
                default: Some("anideck".to_string()),
                secret: false,
                options: vec![
                    "anideck".to_string(),
                    "plex".to_string(),
                    "jellyfin".to_string(),
                ],
            },
            lan_domain: SpecInputsDecl::default(),
            plex_claim: SpecInputsDecl {
                required: false,
                default: None,
                secret: true,
                options: Vec::new(),
            },
        }
    }
}

/// Domain profile for one product: which compose files and services the
/// product brings up. Lives in the media-stack manifest, not in the hub.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    #[serde(default)]
    pub compose_files: Vec<PathBuf>,
    #[serde(default)]
    pub services: Vec<String>,
}

/// Hub-side execution policy shape. `isolation: per-run` is the only
/// accepted value; anything else would share mutable run state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionPolicy {
    #[serde(default)]
    pub isolation: Option<String>,
    /// Project-name template/value, e.g. `media-stack-{run_id}`. The
    /// resolved name itself is owned by `run_workspace::project_name_for`.
    #[serde(default)]
    pub project_name: Option<String>,
    #[serde(default)]
    pub http_port_preference: Option<u16>,
    #[serde(default)]
    pub alt_port_preference: Option<u16>,
    #[serde(default = "default_teardown")]
    pub teardown: bool,
}

fn default_teardown() -> bool {
    true
}

impl Default for ExecutionPolicy {
    fn default() -> Self {
        Self {
            isolation: None,
            project_name: None,
            http_port_preference: None,
            alt_port_preference: None,
            teardown: true,
        }
    }
}

/// One named deployment environment. Values only (production project name
/// and stack dir); no logic keyed on the environment name lives here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct EnvironmentSpec {
    #[serde(default)]
    pub project_name: Option<String>,
    #[serde(default)]
    pub stack_dir: Option<PathBuf>,
}

/// One pipeline stage: a named builtin action with an optional timeout.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StageDecl {
    pub name: String,
    pub action: String,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
}

/// The declarative media-stack manifest (Task 1 interface).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProvisionSpec {
    pub schema: String,
    #[serde(default)]
    pub inputs: SpecInputs,
    #[serde(default)]
    pub profiles: BTreeMap<Product, Profile>,
    #[serde(default)]
    pub execution: ExecutionPolicy,
    #[serde(default)]
    pub environments: BTreeMap<String, EnvironmentSpec>,
    #[serde(default)]
    pub stages: Vec<StageDecl>,
}

/// Inputs after resolution against what the caller provided. The secret,
/// when present, only ever renders as `[redacted]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ResolvedInputs {
    pub media_dir: PathBuf,
    pub product: Product,
    pub lan_domain: Option<String>,
    pub plex_claim: Option<SecretValue>,
}

impl ProvisionSpec {
    /// Strict YAML parse followed by semantic validation, so a manifest
    /// that parses but is incoherent (unknown action, missing default
    /// profile, non-positive timeout) is refused here, before any effect.
    pub fn parse(text: &str) -> Result<Self> {
        if text.len() > MAX_SPEC_BYTES {
            bail!(
                "provision spec too large ({} bytes > {} limit)",
                text.len(),
                MAX_SPEC_BYTES
            );
        }
        let spec: ProvisionSpec =
            serde_yaml::from_str(text).map_err(|err| anyhow!("invalid provision spec: {err}"))?;
        spec.validate()?;
        Ok(spec)
    }

    pub fn validate(&self) -> Result<()> {
        if self.schema.trim().is_empty() {
            bail!("provision spec schema is required");
        }

        // Product options/default must stay inside the closed vocabulary.
        let mut seen_options: BTreeSet<&str> = BTreeSet::new();
        for option in &self.inputs.product.options {
            Product::parse_name(option)?;
            if !seen_options.insert(option.trim()) {
                bail!("duplicate product option {option:?}");
            }
        }
        let default_product = self.declared_default_product()?;

        // The default product must have a profile to run zero-config.
        if self.profiles.is_empty() {
            bail!("provision spec declares no profiles");
        }
        if !self.profiles.contains_key(&default_product) {
            bail!(
                "no profile declared for default product {:?}",
                default_product.as_str()
            );
        }
        for (product, profile) in &self.profiles {
            for file in &profile.compose_files {
                if file.as_os_str().is_empty() {
                    bail!("profile {:?} declares an empty compose file", product.as_str());
                }
            }
        }

        // Execution policy: per-run isolation only, sane port preferences.
        if let Some(isolation) = &self.execution.isolation {
            if isolation.trim() != "per-run" {
                bail!(
                    "execution isolation must be per-run, got {isolation:?}"
                );
            }
        }
        if let Some(name) = &self.execution.project_name {
            if name.trim().is_empty() {
                bail!("execution project_name must not be empty");
            }
        }
        for (label, preference) in [
            ("http_port_preference", self.execution.http_port_preference),
            ("alt_port_preference", self.execution.alt_port_preference),
        ] {
            if preference == Some(0) {
                bail!("execution {label} must be positive");
            }
        }
        if let (Some(http), Some(alt)) = (
            self.execution.http_port_preference,
            self.execution.alt_port_preference,
        ) {
            if http == alt {
                bail!("execution port preferences must be distinct, both are {http}");
            }
        }

        // Environments: names are map keys (unique by construction in a
        // BTreeMap); still refuse blank/whitespace keys and bad values.
        for (name, env) in &self.environments {
            if name.trim().is_empty() || name != name.trim() {
                bail!("environment name {name:?} must be a non-empty trimmed key");
            }
            if let Some(project_name) = &env.project_name {
                if project_name.trim().is_empty() {
                    bail!("environment {name:?} project_name must not be empty");
                }
            }
            if let Some(stack_dir) = &env.stack_dir {
                if !stack_dir.is_absolute() {
                    bail!(
                        "environment {name:?} stack_dir must be absolute, got {}",
                        stack_dir.display()
                    );
                }
            }
        }

        // Stages: closed action catalog, unique names, positive timeouts.
        if self.stages.is_empty() {
            bail!("provision spec declares no stages");
        }
        let mut seen_stages: BTreeSet<&str> = BTreeSet::new();
        for stage in &self.stages {
            if stage.name.trim().is_empty() {
                bail!("stage name must not be empty");
            }
            if !seen_stages.insert(stage.name.trim()) {
                bail!("duplicate stage name {:?}", stage.name);
            }
            if !is_builtin_action(stage.action.trim()) {
                bail!(
                    "unknown action {:?} in stage {:?} (catalog: {})",
                    stage.action,
                    stage.name,
                    BUILTIN_ACTIONS.join(", ")
                );
            }
            if stage.timeout_ms == Some(0) {
                bail!("stage {:?} timeout_ms must be positive", stage.name);
            }
        }
        Ok(())
    }

    fn declared_default_product(&self) -> Result<Product> {
        match &self.inputs.product.default {
            Some(value) if !value.trim().is_empty() => Product::parse_name(value),
            _ => Ok(Product::default()),
        }
    }
}

fn provided_value<'a>(provided: &'a BTreeMap<String, String>, keys: &[&str]) -> Option<&'a str> {
    keys.iter()
        .find_map(|key| provided.get(*key).map(String::as_str))
}

/// Resolve the minimal user inputs into a pure plan. Keys accept both the
/// lowercase manifest names (`media_dir`, `product`, `lan_domain`,
/// `plex_claim`) and the uppercase environment spellings (`MEDIA_DIR`,
/// `PRODUCT`, `LAN_DOMAIN`, `PLEX_CLAIM`); the lowercase name wins.
///
/// Defaults: `media_dir` falls back to `cwd`, `product` to the manifest
/// default (`anideck`), empty `LAN_DOMAIN` disables the domain. The Plex
/// claim is required only for `plex` and is rejected for any other product
/// (explicit forbidden transition, never silently stored in a plan).
pub fn resolve_inputs(
    spec: &ProvisionSpec,
    provided: &BTreeMap<String, String>,
    cwd: &Path,
) -> Result<ResolvedInputs> {
    spec.validate()?;

    let media_dir = match provided_value(provided, &["media_dir", "MEDIA_DIR"]) {
        Some(value) if !value.trim().is_empty() => PathBuf::from(value.trim()),
        _ => match spec.inputs.media_dir.default.as_deref() {
            Some(value) if !value.trim().is_empty() && value.trim() != "$cwd" => {
                PathBuf::from(value.trim())
            }
            _ => cwd.to_path_buf(),
        },
    };

    let product = match provided_value(provided, &["product", "PRODUCT"]) {
        Some(value) if !value.trim().is_empty() => Product::parse_name(value)?,
        _ => spec.declared_default_product()?,
    };
    if !spec.profiles.contains_key(&product) {
        bail!("no profile declared for product {:?}", product.as_str());
    }

    let lan_domain = provided_value(provided, &["lan_domain", "LAN_DOMAIN"])
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);

    let claim = provided_value(provided, &["plex_claim", "PLEX_CLAIM"])
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let plex_claim = if product == Product::Plex {
        let value = claim.ok_or_else(|| anyhow!("plex_claim is required when product is plex"))?;
        Some(SecretValue::new(value))
    } else {
        if claim.is_some() {
            bail!("plex_claim is only valid when product is plex");
        }
        None
    };

    Ok(ResolvedInputs {
        media_dir,
        product,
        lan_domain,
        plex_claim,
    })
}
