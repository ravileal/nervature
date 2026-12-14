//! Embedded Nervature Hub skills for the MCP server.
//!
//! The P1 MCP server already serves skills through `skills.list` /
//! `skills.get`, reading `SKILL.md` files from the operator's skills
//! directory (`source: "filesystem_fallback"`, `src/mcp_hub.rs` in P1).
//! This module adds the two skills the hub itself ships with the server:
//! `nervature-hub-context`, the factual operating context of a hub run
//! (roles, `nrv chat` announce/send/wait with a cursor, token via
//! variable, run `status.md`), and `hub-pipeline-deploy`, the pipeline
//! deploy path (trigger a hub pipeline run to green, never hand-run
//! docker compose/build). Their contents are the repository files
//! `skills/nervature-hub-context/SKILL.md` and
//! `skills/hub-pipeline-deploy/SKILL.md`, embedded at compile time, so
//! the MCP can serve them with no filesystem dependency and no operator
//! directory to touch.
//!
//! Following the P2 cut (`src/mcp_gated.rs`), this is a pure module: no
//! network, no environment, no filesystem, no mutable state. The exact
//! wiring into the P1 `call_tool`/`tools_list` (dono executor-1/F1) is
//! documented in `spec/nerv-mcp-hub-skill.md`; the served payload mirrors
//! the P1 `skills.get` shape `{name, source, content}` with
//! `source: "mcp_embedded"`, and error codes reuse the P1 ones
//! (`invalid_arguments`, `skill_not_found`) so the integrator maps them
//! 1:1 onto `ToolError`. No token or secret is part of this module or of
//! the served content — the skill only names the `--token "$TOK"`
//! variable form.

use std::fmt;

/// Name of the embedded hub-context skill (its directory under
/// `skills/` and the `name` in its frontmatter).
pub const HUB_CONTEXT_SKILL_NAME: &str = "nervature-hub-context";

/// `source` value reported for embedded skills, distinct from the P1
/// filesystem fallback's `"filesystem_fallback"`.
pub const HUB_CONTEXT_SKILL_SOURCE: &str = "mcp_embedded";

/// Description of the embedded skill — the same text as the frontmatter
/// `description` of `skills/nervature-hub-context/SKILL.md` (the file is
/// the single owner of the wording; this constant only mirrors it for
/// listing before the content is fetched).
pub const HUB_CONTEXT_SKILL_DESCRIPTION: &str = "Operational context of the Nervature Hub orchestration channel — the manager, executor, operator and watcher roles, nrv chat announce/send/wait with a cursor, and token handling via variable. Use when coordinating agents on a hub run channel.";

/// The skill content, embedded from the repository file so the served
/// text and the checked-in `SKILL.md` can never diverge.
const HUB_CONTEXT_SKILL_CONTENT: &str = include_str!("../skills/nervature-hub-context/SKILL.md");

/// Name of the embedded pipeline-deploy skill (its directory under
/// `skills/` and the `name` in its frontmatter).
pub const PIPELINE_DEPLOY_SKILL_NAME: &str = "hub-pipeline-deploy";

/// Description of the embedded pipeline-deploy skill — the same text as
/// the frontmatter `description` of
/// `skills/hub-pipeline-deploy/SKILL.md` (the file is the single owner
/// of the wording; this constant only mirrors it for listing before the
/// content is fetched). Served with the same `source` as the hub-context
/// skill ([`HUB_CONTEXT_SKILL_SOURCE`], `"mcp_embedded"`).
pub const PIPELINE_DEPLOY_SKILL_DESCRIPTION: &str = "Use when deploying, shipping, releasing, or putting a new version of a service live on a stack (\"deploya\", \"coloca no ar\", \"sobe a nova versão\", publish a new image) — the deploy path is a hub pipeline run, never hand-run docker compose/build. Also use when a deploy failed mid-way or someone proposes manual compose/build/rollback shortcuts.";

/// The pipeline-deploy skill content, embedded from the repository file
/// so the served text and the checked-in `SKILL.md` can never diverge.
const PIPELINE_DEPLOY_SKILL_CONTENT: &str = include_str!("../skills/hub-pipeline-deploy/SKILL.md");

/// One skill advertised by [`list_hub_skills`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HubSkillDescriptor {
    pub name: &'static str,
    pub description: &'static str,
    pub source: &'static str,
}

/// A skill resolved by [`serve_hub_skill`], mirroring the P1 `skills.get`
/// payload `{name, source, content}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServedSkill {
    pub name: &'static str,
    pub source: &'static str,
    pub content: &'static str,
}

/// Why a name cannot be served. Codes match the P1 `ToolError` codes so
/// the MCP layer maps them without inventing new ones.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HubSkillError {
    /// Empty, `.`, `..`, or containing `/`, `\`, NUL or more than one
    /// path component — rejected before any lookup (anti-traversal,
    /// same rule as P1's `valid_skill_name`).
    InvalidName(String),
    /// Well-formed name with no embedded skill behind it.
    NotFound(String),
}

impl HubSkillError {
    /// MCP-facing error code: `invalid_arguments` for a malformed name,
    /// `skill_not_found` for a well-formed unknown name.
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidName(_) => "invalid_arguments",
            Self::NotFound(_) => "skill_not_found",
        }
    }
}

impl fmt::Display for HubSkillError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidName(name) => write!(f, "invalid skill name: {name:?}"),
            Self::NotFound(name) => write!(f, "skill not found: {name}"),
        }
    }
}

impl std::error::Error for HubSkillError {}

/// The embedded skills catalog: the hub-context skill first, then the
/// pipeline-deploy skill.
pub fn list_hub_skills() -> Vec<HubSkillDescriptor> {
    vec![
        HubSkillDescriptor {
            name: HUB_CONTEXT_SKILL_NAME,
            description: HUB_CONTEXT_SKILL_DESCRIPTION,
            source: HUB_CONTEXT_SKILL_SOURCE,
        },
        HubSkillDescriptor {
            name: PIPELINE_DEPLOY_SKILL_NAME,
            description: PIPELINE_DEPLOY_SKILL_DESCRIPTION,
            source: HUB_CONTEXT_SKILL_SOURCE,
        },
    ]
}

/// Same name rule as P1's `valid_skill_name` (`src/mcp_hub.rs`): a
/// single path component, never `.`/`..`, no separators or NUL. On
/// integration the P1 validator stays the single owner of the rule and
/// this copy only guards the embedded serving path (see the spec).
pub fn valid_hub_skill_name(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && !name.contains('/')
        && !name.contains('\\')
        && !name.contains('\0')
        && std::path::Path::new(name).components().count() == 1
}

/// Serve the embedded skill by exact name. Traversal/invalid names are
/// rejected before lookup; a well-formed unknown name is an explicit
/// `NotFound` — never an empty success.
pub fn serve_hub_skill(name: &str) -> Result<ServedSkill, HubSkillError> {
    if !valid_hub_skill_name(name) {
        return Err(HubSkillError::InvalidName(name.to_string()));
    }
    if name == HUB_CONTEXT_SKILL_NAME {
        Ok(ServedSkill {
            name: HUB_CONTEXT_SKILL_NAME,
            source: HUB_CONTEXT_SKILL_SOURCE,
            content: HUB_CONTEXT_SKILL_CONTENT,
        })
    } else if name == PIPELINE_DEPLOY_SKILL_NAME {
        Ok(ServedSkill {
            name: PIPELINE_DEPLOY_SKILL_NAME,
            source: HUB_CONTEXT_SKILL_SOURCE,
            content: PIPELINE_DEPLOY_SKILL_CONTENT,
        })
    } else {
        Err(HubSkillError::NotFound(name.to_string()))
    }
}
