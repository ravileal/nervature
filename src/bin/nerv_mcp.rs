//! nerv-mcp: servidor MCP stdio do Nervature. Tools read-only, skill de
//! contexto embutida e escritas gated atras de
//! `NERV_MCP_ENABLE_WRITE_ACTIONS=1` + `confirm=true` por chamada.
//!
//! Lê requisições JSON-RPC (uma por linha) do stdin e escreve respostas no
//! stdout, uma por linha. Logs vão somente para o stderr.

use nervature::mcp_hub::{handle_line, McpConfig};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[tokio::main]
async fn main() {
    let cfg = McpConfig::from_env();
    eprintln!(
        "nerv-mcp: ready hub={} skills_dir={}",
        cfg.hub_url,
        cfg.skills_dir.display()
    );
    let http = reqwest::Client::new();
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut stdout = tokio::io::stdout();
    while let Ok(Some(line)) = lines.next_line().await {
        if let Some(resp) = handle_line(&line, &cfg, &http).await {
            if stdout
                .write_all(format!("{resp}\n").as_bytes())
                .await
                .is_err()
            {
                eprintln!("nerv-mcp: failed to write response to stdout");
                std::process::exit(1);
            }
            let _ = stdout.flush().await;
        }
    }
}
