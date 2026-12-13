//! Task 6a — render determinístico do conf do Nginx (RED antes do GREEN).
//!
//! O render é uma função pura dos inputs do schema `nginx.render`: nenhum `.env`
//! do stack é lido, nenhum timestamp entra na saída e a mesma config produz o
//! mesmo texto/hash.

use std::path::PathBuf;

use nervature::nginx_render::{render, render_hash, RenderError};
use nervature::routes::{NginxConfig, NginxInstanceConfig, NginxMode, NginxRenderConfig};
use tempfile::TempDir;

const BASE_CONF: &str = r#"events {
    worker_connections 1024;
}

http {
    # O cliente cai no default_server (Plex) por IP:porta mesmo.
    server {
        listen 80 default_server;
        server_name plex.localhost;

        location / {
            set $plex_upstream plex:32400;
            proxy_pass http://$plex_upstream;
        }
    }

    server {
        listen 80;
        server_name sonarr.localhost;

        location / {
            set $sonarr_upstream sonarr:8989;
            proxy_pass http://$sonarr_upstream;
        }
    }

    server {
        listen 80;
        server_name litefin-seerr;

        location / {
            set $seerr_upstream seerr:5055;
            proxy_pass http://$seerr_upstream;
        }
    }

    server {
        listen 80;
        server_name transmission.localhost;

        location / {
            set $tr_upstream transmission:9091;
            proxy_pass http://$tr_upstream;
        }
    }

    server {
        listen 80;
        server_name anime.localhost;

        location / {
            set $anime_upstream anime-tracker:8481;
            proxy_pass http://$anime_upstream;
        }
    }
}
"#;

fn stack_with(conf: &str) -> TempDir {
    let dir = TempDir::new().expect("tempdir");
    let nginx = dir.path().join("nginx");
    std::fs::create_dir_all(&nginx).expect("mkdir nginx");
    std::fs::write(nginx.join("nginx.conf"), conf).expect("write base conf");
    dir
}

fn render_config(stack: PathBuf) -> NginxConfig {
    NginxConfig {
        mode: NginxMode::HostDocker,
        instances: vec![NginxInstanceConfig {
            name: "anime2".to_string(),
            compose_project: "anime2".to_string(),
            service: "nginx".to_string(),
            config_path: "/opt/stacks/anime2/nginx/nginx.generated.conf".to_string(),
            health_url: "http://127.0.0.1:80/".to_string(),
        }],
        render: NginxRenderConfig {
            stack: stack.to_string_lossy().to_string(),
            player: "1".to_string(),
            lan_domain: "home.lan".to_string(),
            vpn_domain: "internal".to_string(),
            netns: "vpn".to_string(),
            name_prefix: "anime2-".to_string(),
            headless: false,
        },
        remote: None,
    }
}

// ---------------------------------------------------------------------------
// Determinismo e independência do `.env` do stack.
// ---------------------------------------------------------------------------

#[test]
fn same_config_renders_byte_identical_and_hash_stable() {
    let stack = stack_with(BASE_CONF);
    let config = render_config(stack.path().to_path_buf());

    let first = render(&config).expect("render 1");
    let second = render(&config).expect("render 2");

    assert_eq!(first, second, "mesma config = mesmo texto");
    assert_eq!(render_hash(&first), render_hash(&second));
    assert_eq!(render_hash(&first).len(), 64, "sha256 hex");
    assert!(
        !first.contains("2026-") && !first.contains("generated at"),
        "render não pode carregar timestamp: {first}"
    );
}

#[test]
fn changing_the_stack_env_does_not_change_the_render() {
    let stack = stack_with(BASE_CONF);
    let config = render_config(stack.path().to_path_buf());
    let before = render(&config).expect("render before");

    std::fs::write(stack.path().join(".env"), "PLAYER=0\nNETNS=\n").expect("write env 1");
    let after_first_env = render(&config).expect("render env 1");
    std::fs::write(
        stack.path().join(".env"),
        "PLAYER=1\nNETNS=vpn\nLAN_DOMAIN=other.lan\n",
    )
    .expect("write env 2");
    let after_second_env = render(&config).expect("render env 2");

    assert_eq!(before, after_first_env, ".env não é input do render");
    assert_eq!(
        after_first_env, after_second_env,
        ".env não é input do render"
    );
    assert!(
        !after_second_env.contains("other.lan"),
        "domínio do .env não pode vazar: {after_second_env}"
    );
}

// ---------------------------------------------------------------------------
// Validação de inputs: ausente/vazio -> erro tipado.
// ---------------------------------------------------------------------------

#[test]
fn missing_or_empty_render_inputs_are_typed_errors() {
    let stack = stack_with(BASE_CONF);

    for (field, mutate) in [
        (
            "stack",
            (|render: &mut NginxRenderConfig| render.stack = "  ".to_string())
                as fn(&mut NginxRenderConfig),
        ),
        ("player", |render: &mut NginxRenderConfig| {
            render.player = String::new()
        }),
        ("lan_domain", |render: &mut NginxRenderConfig| {
            render.lan_domain = " ".to_string()
        }),
        ("vpn_domain", |render: &mut NginxRenderConfig| {
            render.vpn_domain = String::new()
        }),
        ("netns", |render: &mut NginxRenderConfig| {
            render.netns = String::new()
        }),
        ("name_prefix", |render: &mut NginxRenderConfig| {
            render.name_prefix = String::new()
        }),
    ] {
        let mut config = render_config(stack.path().to_path_buf());
        mutate(&mut config.render);
        let err = render(&config).expect_err(&format!("{field} vazio deve falhar"));
        assert!(
            matches!(err, RenderError::MissingInput(name) if name == field),
            "{field}: erro inesperado {err:?}"
        );
    }
}

#[test]
fn relative_stack_and_missing_base_file_are_typed_errors() {
    let mut config = render_config(PathBuf::from("relative/stack"));
    let err = render(&config).expect_err("stack relativo deve falhar");
    assert!(matches!(err, RenderError::InvalidStack(_)), "got {err:?}");

    config.render.stack = "/nonexistent/nginx-stack-for-tests".to_string();
    let err = render(&config).expect_err("base ausente deve falhar");
    assert!(matches!(err, RenderError::ReadBase(_)), "got {err:?}");
}

// ---------------------------------------------------------------------------
// Cadeia de render: player -> lan-domain -> headless -> netns.
// ---------------------------------------------------------------------------

#[test]
fn player_route_is_inserted_once_and_is_idempotent() {
    let stack = stack_with(BASE_CONF);
    let config = render_config(stack.path().to_path_buf());
    let rendered = render(&config).expect("render");

    assert_eq!(
        rendered.matches("player.localhost").count(),
        1,
        "rota player deve aparecer uma vez"
    );
    assert!(rendered.contains("set $player_upstream player:8080;"));
}

#[test]
fn player_route_already_present_is_not_duplicated() {
    let with_player = BASE_CONF.replace(
        "    server {\n        listen 80;\n        server_name anime.localhost;",
        "    server {\n        listen 80;\n        server_name player.localhost;\n    }\n\n    server {\n        listen 80;\n        server_name anime.localhost;",
    );
    let stack = stack_with(&with_player);
    let config = render_config(stack.path().to_path_buf());
    let rendered = render(&config).expect("render");
    assert_eq!(rendered.matches("server_name player.localhost").count(), 1);
}

#[test]
fn lan_domains_add_suffixed_names_only_for_localhost_routes() {
    let stack = stack_with(BASE_CONF);
    let config = render_config(stack.path().to_path_buf());
    let rendered = render(&config).expect("render");

    assert!(
        rendered.contains("server_name sonarr.localhost sonarr2.home.lan sonarr2.internal;"),
        "par LAN/VPN com sufixo do name_prefix: {rendered}"
    );
    assert!(
        rendered.contains("server_name plex.localhost plex2.home.lan plex2.internal;"),
        "default server também ganha os nomes de LAN: {rendered}"
    );
    assert!(
        !rendered.contains("litefin-seerr2.home.lan"),
        "alias interno sem .localhost não é estendido: {rendered}"
    );
    assert!(
        rendered.contains("server_name litefin-seerr;"),
        "alias permanece intacto: {rendered}"
    );
}

#[test]
fn headless_moves_the_single_default_server_to_anime() {
    let stack = stack_with(BASE_CONF);
    let mut config = render_config(stack.path().to_path_buf());
    config.render.headless = true;

    let rendered = render(&config).expect("render headless");
    assert_eq!(
        rendered.matches("listen 80 default_server;").count(),
        1,
        "continua existindo exatamente um default_server: {rendered}"
    );
    let anime_block = server_block_containing(&rendered, "anime-tracker:8481");
    assert!(
        anime_block.contains("listen 80 default_server;"),
        "o default foi para o bloco do anime: {anime_block}"
    );
    let plex_block = server_block_containing(&rendered, "plex:32400");
    assert!(
        !plex_block.contains("default_server"),
        "o bloco do plex não pode manter o default: {plex_block}"
    );
    assert!(
        rendered.contains("default_server (anime-tracker)"),
        "comentário acompanha o movimento: {rendered}"
    );
}

/// Recorta o bloco `server { ... }` que contém o marcador, por contagem de chaves.
fn server_block_containing(conf: &str, marker: &str) -> String {
    let marker_at = conf.find(marker).expect("marker presente");
    let start = conf[..marker_at].rfind("server {").expect("bloco server");
    let mut depth = 0i32;
    for (offset, ch) in conf[start..].char_indices() {
        match ch {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    return conf[start..start + offset + 1].to_string();
                }
            }
            _ => {}
        }
    }
    panic!("bloco server sem fecho");
}

#[test]
fn headless_without_expected_blocks_is_a_typed_error() {
    let without_anime = BASE_CONF.replace("anime-tracker:8481", "other:1");
    let stack = stack_with(&without_anime);
    let mut config = render_config(stack.path().to_path_buf());
    config.render.headless = true;

    let err = render(&config).expect_err("bloco anime ausente deve falhar");
    assert!(
        matches!(err, RenderError::HeadlessBlockMissing("anime-tracker")),
        "got {err:?}"
    );
}

#[test]
fn netns_rewrites_the_transmission_upstream() {
    let stack = stack_with(BASE_CONF);
    let config = render_config(stack.path().to_path_buf());
    let rendered = render(&config).expect("render");

    assert!(
        rendered.contains("set $tr_upstream vpn:9091;"),
        "upstream do transmission vai para o netns: {rendered}"
    );
    assert!(
        !rendered.contains("transmission:9091"),
        "upstream antigo não pode permanecer: {rendered}"
    );
}

#[test]
fn netns_without_the_transmission_upstream_is_a_typed_error() {
    let without_tr = BASE_CONF.replace("transmission:9091", "other:9091");
    let stack = stack_with(&without_tr);
    let config = render_config(stack.path().to_path_buf());

    let err = render(&config).expect_err("upstream ausente deve falhar");
    assert!(
        matches!(err, RenderError::NetnsUpstreamNotFound),
        "got {err:?}"
    );
}

#[test]
fn hash_changes_when_effective_conf_changes() {
    let stack_a = stack_with(BASE_CONF);
    let stack_b = stack_with(&BASE_CONF.replace("sonarr:8989", "sonarr:9999"));

    let a = render(&render_config(stack_a.path().to_path_buf())).expect("render a");
    let b = render(&render_config(stack_b.path().to_path_buf())).expect("render b");

    assert_ne!(
        render_hash(&a),
        render_hash(&b),
        "conf diferente = hash diferente"
    );
}

// ---------------------------------------------------------------------------
// Paridade com o render Python: nome explícito no template vence.
//
// O render deriva `<nome>2.<dominio>` de cada `.localhost`. Quando o template base
// já declara esse nome explícito (blocos `plex2`/`transmission2` migrados do Plex),
// gerar de novo põe o mesmo `server_name` em dois blocos e o nginx passa a rotear
// pelo bloco errado. Regra do `scripts/lan-domain-render.py`: alias explícito no
// arquivo nunca é gerado outra vez.
// ---------------------------------------------------------------------------

const BASE_CONF_WITH_EXPLICIT_SANDBOX_ALIASES: &str = r#"events {
    worker_connections 1024;
}

http {
    server {
        listen 80 default_server;
        server_name plex.localhost;

        location / {
            set $plex_upstream plex:32400;
            proxy_pass http://$plex_upstream;
        }
    }

    server {
        listen 80;
        server_name transmission.localhost;

        location / {
            set $tr_upstream transmission:9091;
            proxy_pass http://$tr_upstream;
        }
    }

    server {
        listen 80;
        server_name bar.localhost;

        location / {
            set $bar_upstream bar:1;
            proxy_pass http://$bar_upstream;
        }
    }

    server {
        listen 80;
        server_name plex2.localhost plex2.home.lan plex2.internal;

        location / {
            set $plex2_upstream 192.168.1.12:8497;
            proxy_pass http://$plex2_upstream;
        }
    }

    server {
        listen 80;
        server_name transmission2.localhost transmission2.home.lan transmission2.internal;

        location / {
            set $tr2_upstream 192.168.1.12:8491;
            proxy_pass http://$tr2_upstream;
        }
    }

    server {
        listen 80;
        server_name bar2.home.lan;

        location / {
            set $bar2_upstream 192.168.1.12:8498;
            proxy_pass http://$bar2_upstream;
        }
    }
}
"#;

/// Todos os `server_name` declarados no conf, como multiconjunto de tokens.
fn all_server_name_tokens(conf: &str) -> Vec<&str> {
    conf.lines()
        .filter_map(|line| {
            let rest = line.trim_start().strip_prefix("server_name")?;
            let body = rest.split(';').next()?;
            Some(body.split_whitespace().collect::<Vec<_>>())
        })
        .flatten()
        .collect()
}

fn server_name_line(block: &str) -> &str {
    block
        .lines()
        .map(str::trim)
        .find(|line| line.starts_with("server_name"))
        .expect("bloco com server_name")
}

#[test]
fn explicit_server_names_win_over_generated_suffix_aliases() {
    let stack = stack_with(BASE_CONF_WITH_EXPLICIT_SANDBOX_ALIASES);
    let config = render_config(stack.path().to_path_buf());
    let rendered = render(&config).expect("render");

    // O bloco base do plex não pode roubar `plex2.<dominio>` do bloco explícito.
    let plex_block = server_block_containing(&rendered, "plex:32400");
    assert_eq!(
        server_name_line(&plex_block),
        "server_name plex.localhost;",
        "bloco base do plex não ganha alias já declarado: {plex_block}"
    );
    // netns=`vpn` reescreve o upstream do transmission antes da comparação.
    let tr_block = server_block_containing(&rendered, "vpn:9091");
    assert_eq!(
        server_name_line(&tr_block),
        "server_name transmission.localhost;",
        "bloco base do transmission não ganha alias já declarado: {tr_block}"
    );

    // Os destinos sandbox continuam nos blocos explícitos.
    let plex2_block = server_block_containing(&rendered, "192.168.1.12:8497");
    assert!(
        plex2_block.contains("set $plex2_upstream 192.168.1.12:8497;"),
        "destino sandbox do plex2 intacto: {plex2_block}"
    );
    assert_eq!(
        rendered.matches(" plex2.home.lan").count(),
        1,
        "plex2.home.lan pertence só ao bloco explícito: {rendered}"
    );
    assert_eq!(
        rendered.matches(" transmission2.internal").count(),
        1,
        "transmission2.internal pertence só ao bloco explícito: {rendered}"
    );
    let tr2_block = server_block_containing(&rendered, "$tr2_upstream");
    assert!(
        tr2_block.contains("set $tr2_upstream 192.168.1.12:8491;"),
        "destino sandbox do transmission2 intacto: {tr2_block}"
    );

    // Regra geral: só o alias explicitamente declarado é poupado, domínio a domínio.
    let bar_block = server_block_containing(&rendered, "bar:1");
    assert_eq!(
        server_name_line(&bar_block),
        "server_name bar.localhost bar2.internal;",
        "nome explícito é pulado só no domínio em que já existe: {bar_block}"
    );

    // Invariante final: nenhum `server_name` aparece duas vezes no conf gerado.
    let tokens = all_server_name_tokens(&rendered);
    let mut dupes: Vec<&str> = Vec::new();
    for (index, token) in tokens.iter().enumerate() {
        if tokens[..index].contains(token) && !dupes.contains(token) {
            dupes.push(token);
        }
    }
    assert!(
        dupes.is_empty(),
        "server_name duplicado no render: {dupes:?}\n{rendered}"
    );
}
