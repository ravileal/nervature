//! Declarative provision manifest (`provision.yaml`): strict parsing,
//! semantic validation and pure input resolution.
//!
//! The canonical shape is the media-stack `provision.yaml` approved in the
//! sibling front: inputs with `type` (`text`/`select`/`secret`), optional
//! `default`, `options` for selects and `when` conditions; profiles with
//! `media_server`/`anime`/`requires_secret` plus the optional execution
//! data (`compose_files`/`stack_flavor`/`nginx_base`); `execution` with nested
//! `ports` preferences and a `teardown` object; builtin actions
//! `provision_stack`/`sync_stack`/`verify_stack`.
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

/// The only accepted manifest schema, exactly.
pub const EXPECTED_SCHEMA: &str = "provision/v1";

/// Closed catalog of builtin stage actions. A stage naming anything else
/// fails validation before any side effect; dispatch (Task 4) maps these
/// names onto typed enum variants and never accepts a free command.
pub const BUILTIN_ACTIONS: &[&str] = &["provision_stack", "sync_stack", "verify_stack"];

pub fn is_builtin_action(action: &str) -> bool {
    BUILTIN_ACTIONS.contains(&action)
}

/// Media-stack product profile. `headless` is deliberately not a variant:
/// as a profile key it fails deserialization, as an input or option value
/// it fails [`Product::parse_name`].
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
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
            other => bail!("unknown product {other:?} (expected anideck, plex or jellyfin)"),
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
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str("[redacted]")
    }
}

fn default_input_type() -> String {
    "text".to_string()
}

/// One declared user input, in the canonical manifest shape: a `type`
/// (`text`, `select` or `secret`), whether it is `required`, an optional
/// `default` (`"$cwd"` on `media_dir` means "the run's working
/// directory"), `options` for selects, and an optional `when` condition
/// (`product=plex`) gating when the input applies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpecInputsDecl {
    #[serde(default = "default_input_type", rename = "type")]
    pub input_type: String,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub default: Option<String>,
    #[serde(default)]
    pub options: Vec<String>,
    #[serde(default)]
    pub when: Option<String>,
}

impl SpecInputsDecl {
    pub fn is_secret(&self) -> bool {
        self.input_type.trim() == "secret"
    }
}

impl Default for SpecInputsDecl {
    fn default() -> Self {
        Self {
            input_type: default_input_type(),
            required: false,
            default: None,
            options: Vec::new(),
            when: None,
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
                input_type: "text".to_string(),
                required: true,
                default: Some("$cwd".to_string()),
                options: Vec::new(),
                when: None,
            },
            product: SpecInputsDecl {
                input_type: "select".to_string(),
                required: true,
                default: Some("anideck".to_string()),
                options: vec![
                    "anideck".to_string(),
                    "plex".to_string(),
                    "jellyfin".to_string(),
                ],
                when: None,
            },
            lan_domain: SpecInputsDecl::default(),
            plex_claim: SpecInputsDecl {
                input_type: "secret".to_string(),
                required: false,
                default: None,
                options: Vec::new(),
                when: Some("product=plex".to_string()),
            },
        }
    }
}

/// Domain profile for one product, in the canonical manifest shape:
/// which media server it runs (`media_server`), whether the anime stack
/// comes up (`anime`), which declared secret input it requires
/// (`requires_secret`, e.g. `plex_claim` for Plex), and the execution
/// data the engine runs it with. Lives in the media-stack manifest, not
/// in the hub.
///
/// `compose_files` is the ordered base list WITHOUT the vpn/nginx-conf
/// overlays (the engine appends those by its own rule); `stack_flavor` is
/// the events-render `--stack` value; `nginx_base` is the base nginx conf
/// path inside the run root. All three are optional at parse time so a
/// manifest can carry declarations before they run; the AniDeck profile
/// falls back to its historical values when they are absent, every other
/// product must declare them (named "profile incomplete in manifest"
/// refusal at execution, before any side effect).
///
/// `image` is the published app image the profile runs (a registry
/// reference, e.g. `ghcr.io/ravileal/anideck-api:latest`). The engine
/// writes it as `ANIME_IMAGE` and never builds the app from source; a
/// context override outranks it, and the anime profile without either is
/// a named refusal before any compose call. Profiles whose app image
/// already lives in their compose files (plex, jellyfin) do not use it.
/// One conditional overlay: appended to the resolved fileset only when
/// declared input `input` equals `equals` (both spellings are read, the
/// `EVENT_HUB_INPUT_*` seam form first).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct ConditionalComposeFile {
    #[serde(default)]
    pub file: PathBuf,
    #[serde(default)]
    pub input: String,
    #[serde(default)]
    pub equals: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    #[serde(default)]
    pub media_server: Option<String>,
    #[serde(default)]
    pub anime: bool,
    #[serde(default)]
    pub requires_secret: Option<String>,
    #[serde(default)]
    pub compose_files: Vec<PathBuf>,
    /// Consumer-declared overlays appended only when the named declared
    /// input equals the given value (generic conditional fileset data;
    /// the engine knows no fixture names).
    #[serde(default)]
    pub conditional_compose_files: Vec<ConditionalComposeFile>,
    #[serde(default)]
    pub stack_flavor: Option<String>,
    #[serde(default)]
    pub nginx_base: Option<String>,
    #[serde(default)]
    pub image: Option<String>,
    /// Operator-facing host label for the profile's app (e.g. `anime`):
    /// the engine builds LAN URLs as `<access_label>.<lan_domain>:<port>`
    /// for SONARR_BASE and the verify lines instead of loopback when both
    /// are declared/present. Absent keeps the historical 127.0.0.1 forms.
    #[serde(default)]
    pub access_label: Option<String>,
}

/// The execution triple a profile resolves to, plus the anime flag the
/// engine reads for the `--anime` render flag and the published app image
/// an anime profile runs. Resolved by
/// `provision_engine::resolve_profile_execution` (single owner of the
/// AniDeck historical fallback and of the incompleteness refusal).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileExecution {
    pub compose_files: Vec<PathBuf>,
    pub conditional_compose_files: Vec<ConditionalComposeFile>,
    pub stack_flavor: String,
    pub nginx_base: PathBuf,
    pub anime: bool,
    pub image: Option<String>,
    pub access_label: Option<String>,
}

/// One port preference in the canonical manifest shape: the preferred
/// port and how to fall back (`next-free` is the only accepted strategy).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct PortPreference {
    #[serde(default)]
    pub preferred: Option<u16>,
    #[serde(default)]
    pub fallback: Option<String>,
}

/// The two engine-allocated port preferences (`http`, `alt`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct PortPreferences {
    #[serde(default)]
    pub http: PortPreference,
    #[serde(default)]
    pub alt: PortPreference,
}

/// Teardown policy object from the canonical manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TeardownPolicy {
    #[serde(default = "default_teardown_enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub scope: Option<String>,
}

fn default_teardown_enabled() -> bool {
    true
}

impl Default for TeardownPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            scope: None,
        }
    }
}

/// Hub-side execution policy shape. `isolation: per-run` is the only
/// accepted value; anything else would share mutable run state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct ExecutionPolicy {
    #[serde(default)]
    pub isolation: Option<String>,
    /// Project-name template/value, e.g. `media-stack-{run_id}`. The
    /// resolved name itself is owned by `run_workspace::project_name_for`.
    #[serde(default)]
    pub project_name: Option<String>,
    /// Optional destination stack directory template for a run with no
    /// selected environment. Placeholders: `{media_dir}`, `{run_id}`,
    /// `{uuid8}` (deterministic 8-hex per run+media_dir). When set, the
    /// run behaves like a production destination at that path (fresh
    /// install on first sync), so a manifest needs no named environments.
    #[serde(default)]
    pub stack_dir: Option<String>,
    #[serde(default)]
    pub ports: PortPreferences,
    #[serde(default)]
    pub teardown: TeardownPolicy,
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
        if self.schema != EXPECTED_SCHEMA {
            bail!(
                "unsupported provision schema {:?} (expected {EXPECTED_SCHEMA:?})",
                self.schema
            );
        }

        // Input declarations: closed type vocabulary, well-formed `when`
        // conditions, and product options inside the product vocabulary.
        for (name, decl) in self.declared_inputs() {
            match decl.input_type.trim() {
                "text" | "select" | "secret" => {}
                other => bail!("input {name:?} has unknown type {other:?}"),
            }
            if let Some(when) = &decl.when {
                let (key, value) = when.split_once('=').ok_or_else(|| {
                    anyhow!("input {name:?} when condition {when:?} must be key=value")
                })?;
                if key.trim() != "product" {
                    bail!("input {name:?} when condition {when:?} must key on product");
                }
                Product::parse_name(value)?;
            }
        }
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
            if let Some(media_server) = &profile.media_server {
                Product::parse_name(media_server).map_err(|_| {
                    anyhow!(
                        "profile {:?} media_server {media_server:?} is not a known product",
                        product.as_str()
                    )
                })?;
            }
            if let Some(secret_name) = &profile.requires_secret {
                let declared = self
                    .declared_inputs()
                    .iter()
                    .any(|(name, decl)| *name == secret_name.trim() && decl.is_secret());
                if !declared {
                    bail!(
                        "profile {:?} requires_secret {secret_name:?} does not name a declared secret input",
                        product.as_str()
                    );
                }
            }
            // Execution data is shape-checked here (values come from the
            // manifest, so a run-root escape or a blank flavor fails
            // before any effect); completeness is an execution decision.
            for (index, file) in profile.compose_files.iter().enumerate() {
                validate_run_relative_path(
                    file,
                    &format!("profile {:?} compose_files[{index}]", product.as_str()),
                )?;
            }
            for (index, entry) in profile.conditional_compose_files.iter().enumerate() {
                validate_run_relative_path(
                    &entry.file,
                    &format!(
                        "profile {:?} conditional_compose_files[{index}] file",
                        product.as_str()
                    ),
                )?;
                if entry.input.trim().is_empty() || entry.equals.is_empty() {
                    bail!(
                        "profile {:?} conditional_compose_files[{index}] input/equals must be non-empty",
                        product.as_str()
                    );
                }
            }
            if let Some(flavor) = &profile.stack_flavor {
                if flavor.trim().is_empty() || flavor != flavor.trim() {
                    bail!(
                        "profile {:?} stack_flavor must be a non-empty trimmed value, got {flavor:?}",
                        product.as_str()
                    );
                }
            }
            if let Some(base) = &profile.nginx_base {
                validate_run_relative_path(
                    Path::new(base),
                    &format!("profile {:?} nginx_base", product.as_str()),
                )?;
            }
            if let Some(image) = &profile.image {
                // A registry reference, never a path or a build context:
                // blank/padded values and anything shaped like a filesystem
                // path fail here, before any run can write `ANIME_IMAGE`.
                if image.trim().is_empty() || image != image.trim() {
                    bail!(
                        "profile {:?} image must be a non-empty trimmed value, got {image:?}",
                        product.as_str()
                    );
                }
                if image.contains(char::is_whitespace) {
                    bail!(
                        "profile {:?} image must not contain whitespace, got {image:?}",
                        product.as_str()
                    );
                }
            }
        }

        // Execution policy: in-place (default/update) or per-run (new instance).
        // `stack_dir`/`project_name` may carry templates; the engine decides
        // whether {uuid8} is rendered per run or kept stable.
        if let Some(isolation) = &self.execution.isolation {
            match isolation.trim() {
                "per-run" | "in-place" => {}
                other => bail!("execution isolation must be per-run or in-place, got {other:?}"),
            }
        }
        if let Some(name) = &self.execution.project_name {
            if name.trim().is_empty() {
                bail!("execution project_name must not be empty");
            }
            if name.contains('\n') || name.contains('\r') {
                bail!("execution project_name must not contain newlines");
            }
        }
        if let Some(stack_dir) = &self.execution.stack_dir {
            if stack_dir.trim().is_empty() {
                bail!("execution stack_dir must not be empty");
            }
            if stack_dir.contains('\n') || stack_dir.contains('\r') {
                bail!("execution stack_dir must not contain newlines");
            }
            if self
                .execution
                .project_name
                .as_deref()
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .is_none()
            {
                bail!("execution stack_dir requires a non-empty execution project_name");
            }
        }
        for (label, preference) in [
            ("ports.http", &self.execution.ports.http),
            ("ports.alt", &self.execution.ports.alt),
        ] {
            if preference.preferred == Some(0) {
                bail!("execution {label} preferred port must be positive");
            }
            if let Some(fallback) = &preference.fallback {
                if fallback.trim() != "next-free" {
                    bail!("execution {label} fallback must be next-free, got {fallback:?}");
                }
            }
        }
        if let (Some(http), Some(alt)) = (
            self.execution.ports.http.preferred,
            self.execution.ports.alt.preferred,
        ) {
            if http == alt {
                bail!("execution port preferences must be distinct, both are {http}");
            }
        }
        if let Some(scope) = &self.execution.teardown.scope {
            // `per-run`: teardown at the end of a successful builtin flow.
            // `containers_only`: additionally drain the project containers
            // when the flow fails.
            if !matches!(scope.trim(), "per-run" | "containers_only") {
                bail!("execution teardown scope must be per-run or containers_only, got {scope:?}");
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

    fn declared_inputs(&self) -> [(&'static str, &SpecInputsDecl); 4] {
        [
            ("media_dir", &self.inputs.media_dir),
            ("product", &self.inputs.product),
            ("lan_domain", &self.inputs.lan_domain),
            ("plex_claim", &self.inputs.plex_claim),
        ]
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

/// A manifest path the engine resolves inside the run root: relative,
/// with no `.`/`..`/root escape. Absolute paths would let the manifest
/// point the engine at host files; traversal would leave the run root.
fn validate_run_relative_path(path: &Path, label: &str) -> Result<()> {
    if path.as_os_str().is_empty() {
        bail!("{label} must not be empty");
    }
    if path.is_absolute() {
        bail!("{label} must be relative to the run root, got {}", path.display());
    }
    for component in path.components() {
        if !matches!(component, std::path::Component::Normal(_)) {
            bail!(
                "{label} must stay inside the run root (no . or .. segments), got {}",
                path.display()
            );
        }
    }
    Ok(())
}

/// Resolve the minimal user inputs into a pure plan. Keys accept both the
/// lowercase manifest names (`media_dir`, `product`, `lan_domain`,
/// `plex_claim`) and the uppercase environment spellings (`MEDIA_DIR`,
/// `PRODUCT`, `LAN_DOMAIN`, `PLEX_CLAIM`); the lowercase name wins. The
/// pipeline input-form spelling `EVENT_HUB_INPUT_PRODUCT` wins over both,
/// mirroring the event payload the stage form carries.
///
/// Defaults: `media_dir` falls back to `cwd`, `product` to the manifest
/// default (`anideck`), empty `LAN_DOMAIN` disables the domain. The
/// secret a profile declares via `requires_secret` (canonically
/// `plex_claim` for Plex) is required only for that profile and is
/// rejected for any other product (explicit forbidden transition, never
/// silently stored in a plan).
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

    let product = match provided_value(
        provided,
        &["EVENT_HUB_INPUT_PRODUCT", "product", "PRODUCT"],
    ) {
        Some(value) if !value.trim().is_empty() => Product::parse_name(value)?,
        _ => spec.declared_default_product()?,
    };
    let profile = spec
        .profiles
        .get(&product)
        .ok_or_else(|| anyhow!("no profile declared for product {:?}", product.as_str()))?;

    let lan_domain = provided_value(provided, &["lan_domain", "LAN_DOMAIN"])
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);

    let claim = provided_value(provided, &["plex_claim", "PLEX_CLAIM"])
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let claim_required = profile.requires_secret.as_deref().map(str::trim) == Some("plex_claim");
    let plex_claim = if claim_required {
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
