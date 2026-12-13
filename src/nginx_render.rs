//! Render determinístico do conf do Nginx para o modo `host-docker`.
//!
//! A saída é função pura de [`NginxRenderConfig`]: o template base vem de
//! `{render.stack}/nginx/nginx.conf`, e a cadeia player → lan-domain → headless →
//! netns é reimplementada aqui (mesma semântica dos scripts do media-stack) sem
//! ler `.env` do stack, sem subprocesso e sem timestamp. Duas chamadas com a
//! mesma config devolvem o mesmo texto e o mesmo [`render_hash`].

use std::collections::HashSet;
use std::path::Path;

use sha2::{Digest, Sha256};

use crate::routes::{NginxConfig, NginxRenderConfig};

/// Falhas tipadas do render. `code()` é estável para API/CLI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RenderError {
    /// Input obrigatório do schema ausente/vazio.
    MissingInput(&'static str),
    /// `render.stack` não é um caminho absoluto.
    InvalidStack(String),
    /// O conf base não pôde ser lido.
    ReadBase(String),
    /// O conf base não tem o fecho do `http {}` onde a rota do player entra.
    PlayerNoHttpClose,
    /// Bloco de referência ausente para o passo headless.
    HeadlessBlockMissing(&'static str),
    /// O bloco do plex não tem `listen 80 default_server;`.
    HeadlessNoDefaultServer,
    /// Depois do passo headless a invariante de um único default quebrou.
    HeadlessInvariant(String),
    /// O conf base não tem o upstream do transmission que o netns reescreve.
    NetnsUpstreamNotFound,
}

impl RenderError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::MissingInput(_) => "missing_input",
            Self::InvalidStack(_) => "invalid_stack",
            Self::ReadBase(_) => "read_base_failed",
            Self::PlayerNoHttpClose => "player_no_http_close",
            Self::HeadlessBlockMissing(_) => "headless_block_missing",
            Self::HeadlessNoDefaultServer => "headless_no_default_server",
            Self::HeadlessInvariant(_) => "headless_invariant",
            Self::NetnsUpstreamNotFound => "netns_upstream_not_found",
        }
    }
}

impl std::fmt::Display for RenderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingInput(field) => {
                write!(f, "nginx render: `render.{field}` is required")
            }
            Self::InvalidStack(stack) => {
                write!(
                    f,
                    "nginx render: `render.stack` must be absolute (got {stack:?})"
                )
            }
            Self::ReadBase(msg) => write!(f, "nginx render: cannot read base conf: {msg}"),
            Self::PlayerNoHttpClose => {
                write!(
                    f,
                    "nginx render: base conf has no closing `}}` for the http block"
                )
            }
            Self::HeadlessBlockMissing(which) => {
                write!(f, "nginx render: headless needs the {which} block")
            }
            Self::HeadlessNoDefaultServer => write!(
                f,
                "nginx render: plex block has no `listen 80 default_server;`"
            ),
            Self::HeadlessInvariant(msg) => {
                write!(f, "nginx render: headless invariant broken: {msg}")
            }
            Self::NetnsUpstreamNotFound => write!(
                f,
                "nginx render: base conf has no transmission upstream for netns"
            ),
        }
    }
}

impl std::error::Error for RenderError {}

/// Renderiza o conf completo a partir dos inputs versionados.
pub fn render(config: &NginxConfig) -> Result<String, RenderError> {
    let inputs = &config.render;
    require_inputs(inputs)?;

    let stack = Path::new(inputs.stack.trim());
    if !stack.is_absolute() {
        return Err(RenderError::InvalidStack(inputs.stack.clone()));
    }
    let base_path = stack.join("nginx").join("nginx.conf");
    let base = std::fs::read_to_string(&base_path)
        .map_err(|err| RenderError::ReadBase(format!("{}: {err}", base_path.display())))?;

    let mut lines: Vec<String> = base.lines().map(str::to_string).collect();

    if inputs.player.trim() == "1" {
        lines = apply_player(lines)?;
    }

    let domains = render_domains(inputs);
    if !domains.is_empty() {
        let suffix = name_prefix_suffix(&inputs.name_prefix);
        lines = apply_lan_domains(lines, &domains, &suffix);
    }

    if inputs.headless {
        lines = apply_headless(lines)?;
    }

    let mut rendered = lines.join("\n");
    rendered.push('\n');

    if !inputs.netns.trim().is_empty() {
        rendered = apply_netns(&rendered, inputs.netns.trim())?;
    }

    Ok(rendered)
}

/// Hash sha256 (hex) do conf gerado; é o que `status` reporta e compara.
pub fn render_hash(content: &str) -> String {
    let digest = Sha256::digest(content.as_bytes());
    hex::encode(digest)
}

fn require_inputs(inputs: &NginxRenderConfig) -> Result<(), RenderError> {
    for (field, value) in [
        ("stack", &inputs.stack),
        ("player", &inputs.player),
        ("lan_domain", &inputs.lan_domain),
        ("vpn_domain", &inputs.vpn_domain),
        ("netns", &inputs.netns),
        ("name_prefix", &inputs.name_prefix),
    ] {
        if value.trim().is_empty() {
            return Err(RenderError::MissingInput(field));
        }
    }
    Ok(())
}

fn render_domains(inputs: &NginxRenderConfig) -> Vec<String> {
    [&inputs.lan_domain, &inputs.vpn_domain]
        .into_iter()
        .filter_map(|value| {
            let domain = value.trim().trim_start_matches('.').to_ascii_lowercase();
            if domain.is_empty() || domain == "-" {
                None
            } else {
                Some(domain)
            }
        })
        .collect()
}

/// Sufixo por stack (`anime2-` → `2`), igual ao `LAN_DOMAIN_SUFFIX` do setup.sh.
fn name_prefix_suffix(prefix: &str) -> String {
    let trimmed = prefix.trim().trim_end_matches('-');
    let digits: String = trimmed
        .chars()
        .rev()
        .take_while(|c| c.is_ascii_digit())
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    digits
}

const PLAYER_BLOCK: &str = r#"    # PLAYER (opt-in PLAYER=1) — GERADO por scripts/player-render-conf.py (nao editar a mao).
    # O servico nao publica porta: esta rota e' o unico caminho para a UI e para o HLS.
    # Sem buffer no HLS: playlist .m3u8 e segmento .ts precisam sair na hora, senao o player
    # espera o buffer inteiro antes do primeiro frame.
    server {
        listen 80;
        server_name player.localhost;

        client_max_body_size 0;
        proxy_buffering off;
        proxy_request_buffering off;
        proxy_read_timeout 3600s;
        proxy_send_timeout 3600s;

        location / {
            set $player_upstream player:8080;
            proxy_pass http://$player_upstream;

            proxy_set_header Host $host;
            proxy_set_header X-Real-IP $remote_addr;
            proxy_set_header X-Forwarded-For $remote_addr;
            proxy_set_header X-Forwarded-Proto $scheme;

            proxy_http_version 1.1;
            proxy_set_header Upgrade $http_upgrade;
            proxy_set_header Connection "upgrade";
        }
    }"#;

fn apply_player(mut lines: Vec<String>) -> Result<Vec<String>, RenderError> {
    if lines
        .iter()
        .any(|line| line.contains("server_name player.localhost;"))
    {
        return Ok(lines);
    }
    let close = lines
        .iter()
        .rposition(|line| line.trim_end() == "}")
        .ok_or(RenderError::PlayerNoHttpClose)?;

    let mut block: Vec<String> = PLAYER_BLOCK.lines().map(str::to_string).collect();
    block.push(String::new());

    let tail = lines.split_off(close);
    lines.extend(block);
    lines.extend(tail);
    Ok(lines)
}

/// Um `server_name ...;` de uma linha, recortado em spans para reescrita estável.
struct ServerNameLine<'a> {
    names_start: usize,
    semicolon: usize,
    names: Vec<&'a str>,
}

fn parse_server_name(line: &str) -> Option<ServerNameLine<'_>> {
    let keyword = line.find("server_name")?;
    if !line[..keyword].chars().all(char::is_whitespace) {
        return None;
    }
    let after_keyword = &line[keyword + "server_name".len()..];
    if !after_keyword.starts_with(char::is_whitespace) {
        return None;
    }
    let names_start = keyword
        + "server_name".len()
        + after_keyword
            .find(|c: char| !c.is_whitespace())
            .unwrap_or(after_keyword.len());
    let semicolon = names_start + line[names_start..].find(';')?;
    let names: Vec<&str> = line[names_start..semicolon].split_whitespace().collect();
    if names.is_empty() {
        return None;
    }
    Some(ServerNameLine {
        names_start,
        semicolon,
        names,
    })
}

fn apply_lan_domains(lines: Vec<String>, domains: &[String], suffix: &str) -> Vec<String> {
    // Nome explícito vence (paridade com `scripts/lan-domain-render.py` do media-stack):
    // o autor do template já declarou `plex2.<dominio>` no bloco explícito, então o
    // render não gera o mesmo alias de novo a partir de `plex.localhost`.
    let explicit_names: HashSet<String> = lines
        .iter()
        .filter_map(|line| parse_server_name(line))
        .flat_map(|parsed| parsed.names.into_iter().map(str::to_string))
        .collect();

    lines
        .into_iter()
        .map(|line| {
            rewrite_server_name(&line, domains, suffix, &explicit_names).unwrap_or(line)
        })
        .collect()
}

fn rewrite_server_name(
    line: &str,
    domains: &[String],
    suffix: &str,
    explicit_names: &HashSet<String>,
) -> Option<String> {
    let parsed = parse_server_name(line)?;
    let ServerNameLine {
        names_start,
        semicolon,
        names,
    } = parsed;

    let mut extras: Vec<String> = Vec::new();
    for domain in domains {
        for name in &names {
            if !name.ends_with(".localhost") {
                continue;
            }
            let label = name.split('.').next().unwrap_or(name);
            let extra = format!("{label}{suffix}.{domain}");
            if !names.iter().any(|existing| *existing == extra)
                && !explicit_names.contains(&extra)
                && !extras.contains(&extra)
            {
                extras.push(extra);
            }
        }
    }
    if extras.is_empty() {
        return None;
    }

    let mut out = String::new();
    out.push_str(&line[..names_start]);
    out.push_str(&names.join(" "));
    out.push(' ');
    out.push_str(&extras.join(" "));
    out.push_str(&line[semicolon..]);
    Some(out)
}

fn apply_headless(lines: Vec<String>) -> Result<Vec<String>, RenderError> {
    let blocks = server_blocks(&lines);
    if blocks.is_empty() {
        return Err(RenderError::HeadlessInvariant(
            "no `server` block found".to_string(),
        ));
    }
    let find = |marker: &str| {
        blocks
            .iter()
            .find(|(start, end)| {
                lines[*start..=*end]
                    .iter()
                    .any(|line| line.contains(marker))
            })
            .copied()
    };
    let plex = find("plex:32400").ok_or(RenderError::HeadlessBlockMissing("plex"))?;
    let anime =
        find("anime-tracker:8481").ok_or(RenderError::HeadlessBlockMissing("anime-tracker"))?;

    let mut lines = lines;

    let plex_default = (plex.0..=plex.1)
        .find(|&i| is_listen(&lines[i], &["listen", "80", "default_server;"]))
        .ok_or(RenderError::HeadlessNoDefaultServer)?;
    let indent = leading_whitespace(&lines[plex_default]).to_string();
    lines[plex_default] = format!("{indent}listen 80;");

    let anime_listen = (anime.0..=anime.1)
        .find(|&i| is_listen(&lines[i], &["listen", "80;"]))
        .ok_or(RenderError::HeadlessInvariant(
            "anime block has no `listen 80;`".to_string(),
        ))?;
    let indent = leading_whitespace(&lines[anime_listen]).to_string();
    lines[anime_listen] = format!("{indent}listen 80 default_server;");

    for line in lines.iter_mut() {
        if line.contains("default_server (Plex)") {
            *line = line.replace("default_server (Plex)", "default_server (anime-tracker)");
        }
    }

    let defaults = lines
        .iter()
        .filter(|line| is_listen(line, &["listen", "80", "default_server;"]))
        .count();
    if defaults != 1 {
        return Err(RenderError::HeadlessInvariant(format!(
            "expected exactly one default_server, found {defaults}"
        )));
    }

    let anime_has_default = server_blocks(&lines)
        .iter()
        .filter(|(start, end)| {
            lines[*start..=*end]
                .iter()
                .any(|line| line.contains("anime-tracker:8481"))
        })
        .any(|(start, end)| {
            lines[*start..=*end]
                .iter()
                .any(|line| line.contains("default_server"))
        });
    if !anime_has_default {
        return Err(RenderError::HeadlessInvariant(
            "default_server did not land in the anime block".to_string(),
        ));
    }

    Ok(lines)
}

fn server_blocks(lines: &[String]) -> Vec<(usize, usize)> {
    let mut depth = 0i32;
    let mut start: Option<usize> = None;
    let mut found = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        if start.is_none() && depth == 1 && is_server_open(line) {
            start = Some(index);
        }
        depth += line.matches('{').count() as i32;
        depth -= line.matches('}').count() as i32;
        if let Some(open) = start {
            if depth == 1 {
                found.push((open, index));
                start = None;
            }
        }
    }
    found
}

fn is_server_open(line: &str) -> bool {
    let trimmed = line.trim_start();
    let Some(rest) = trimmed.strip_prefix("server") else {
        return false;
    };
    rest.trim_start().starts_with('{')
}

fn is_listen(line: &str, expected: &[&str]) -> bool {
    line.split_whitespace().eq(expected.iter().copied())
}

fn leading_whitespace(line: &str) -> &str {
    &line[..line.len() - line.trim_start().len()]
}

fn apply_netns(content: &str, netns: &str) -> Result<String, RenderError> {
    const OLD: &str = "set $tr_upstream transmission:9091;";
    if !content.contains(OLD) {
        return Err(RenderError::NetnsUpstreamNotFound);
    }
    let new = format!("set $tr_upstream {netns}:9091;");
    Ok(content.replace(OLD, &new))
}
