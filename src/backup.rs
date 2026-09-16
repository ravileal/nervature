use anyhow::{bail, Context, Result};
use chrono::Utc;
use sqlx::SqlitePool;
use std::path::{Path, PathBuf};
use std::time::Duration as StdDuration;
use tracing::{error, info, warn};

const INTERVALO: StdDuration = StdDuration::from_secs(6 * 60 * 60);
const PREFIXO: &str = "bus-";

/// Loop periodico: gera um backup consistente via `VACUUM INTO` e rotaciona as
/// copias antigas. Falhas sao logadas e nao derrubam o servico.
pub async fn executar(pool: SqlitePool, dir: PathBuf, manter: usize) {
    let mut intervalo = tokio::time::interval(INTERVALO);
    loop {
        intervalo.tick().await;
        match backup_uma_vez(&pool, &dir, manter).await {
            Ok((caminho, removidos)) => {
                info!(
                    "backup: {} ({})",
                    caminho.display(),
                    tamanho_legivel(tamanho_em_bytes(&caminho))
                );
                if removidos > 0 {
                    info!("rotacao: {} backups antigos removidos", removidos);
                }
            }
            Err(e) => error!("falha no backup: {:#}", e),
        }
    }
}

/// Gera um unico backup de `pool` dentro de `dir` e rotaciona mantendo as
/// `manter` copias mais recentes. Retorna o caminho gerado e quantos arquivos
/// foram removidos.
pub async fn backup_uma_vez(pool: &SqlitePool, dir: &Path, manter: usize) -> Result<(PathBuf, usize)> {
    let manter = manter.max(1);
    std::fs::create_dir_all(dir)
        .with_context(|| format!("criando diretorio de backup {}", dir.display()))?;

    let destino = proximo_caminho(dir);
    let destino_sql = destino.to_string_lossy().replace('\'', "''");

    if let Err(e) = sqlx::query(&format!("VACUUM INTO '{destino_sql}'"))
        .execute(pool)
        .await
    {
        let _ = std::fs::remove_file(&destino);
        return Err(anyhow::Error::new(e).context("executando VACUUM INTO"));
    }

    if !destino.exists() {
        bail!("VACUUM INTO nao gerou o arquivo {}", destino.display());
    }

    let removidos = rotacionar(dir, manter)?;
    Ok((destino, removidos))
}

/// Mantem as `manter` copias `bus-*.db` mais recentes (por mtime) e remove as
/// demais. Retorna quantos arquivos foram apagados.
fn rotacionar(dir: &Path, manter: usize) -> Result<usize> {
    let mut backups = listar_backups(dir)?;
    backups.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| b.0.cmp(&a.0)));

    let mut removidos = 0;
    for (caminho, _) in backups.into_iter().skip(manter) {
        match std::fs::remove_file(&caminho) {
            Ok(()) => removidos += 1,
            Err(e) => warn!("rotacao: falha ao remover {}: {}", caminho.display(), e),
        }
    }
    Ok(removidos)
}

fn listar_backups(dir: &Path) -> Result<Vec<(PathBuf, std::time::SystemTime)>> {
    let entradas = std::fs::read_dir(dir)
        .with_context(|| format!("lendo diretorio de backup {}", dir.display()))?;

    let mut backups = Vec::new();
    for entrada in entradas {
        let entrada = entrada?;
        let caminho = entrada.path();
        let nome = entrada.file_name();
        let nome = nome.to_string_lossy();
        if !nome.starts_with(PREFIXO) || !nome.ends_with(".db") {
            continue;
        }
        if !entrada.file_type()?.is_file() {
            continue;
        }
        let mtime = entrada
            .metadata()
            .and_then(|m| m.modified())
            .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
        backups.push((caminho, mtime));
    }
    Ok(backups)
}

fn proximo_caminho(dir: &Path) -> PathBuf {
    let base = dir.join(format!("{}{}", PREFIXO, Utc::now().format("%Y%m%d-%H%M%S")));
    let mut alvo = base.with_extension("db");
    let mut n = 1;
    while alvo.exists() {
        alvo = PathBuf::from(format!("{}-{}.db", base.display(), n));
        n += 1;
    }
    alvo
}

fn tamanho_em_bytes(caminho: &Path) -> u64 {
    std::fs::metadata(caminho).map(|m| m.len()).unwrap_or(0)
}

fn tamanho_legivel(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= MB {
        format!("{:.1}M", b / MB)
    } else if b >= KB {
        format!("{:.0}K", b / KB)
    } else {
        format!("{bytes}B")
    }
}
