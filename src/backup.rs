use anyhow::{bail, Context, Result};
use chrono::Utc;
use sqlx::SqlitePool;
use std::path::{Path, PathBuf};
use std::time::Duration as StdDuration;
use tracing::{error, info, warn};

const INTERVALO: StdDuration = StdDuration::from_secs(6 * 60 * 60);
const PREFIXO: &str = "bus-";

/// Loop periodic: gera the backup consistente via `VACUUM INTO` and rotaciona the
/// copias antigas. Failures sao logadas and not derrubam the service.
pub async fn executar(pool: SqlitePool, dir: PathBuf, keep: usize) {
    let mut intervalo = tokio::time::interval(INTERVALO);
    loop {
        intervalo.tick().await;
        match backup_uma_vez(&pool, &dir, keep).await {
            Ok((path, removidos)) => {
                info!(
                    "backup: {} ({})",
                    path.display(),
                    tamanho_readable(tamanho_em_bytes(&path))
                );
                if removidos > 0 {
                    info!("rotacao: {} backups antigos removidos", removidos);
                }
            }
            Err(e) => error!("failure in backup: {:#}", e),
        }
    }
}

/// Gera the unico backup of `pool` inside of `dir` and rotaciona mantendo the
/// `keep` copias more recentes. Retorna the path gerado and quantos files
/// foram removidos.
pub async fn backup_uma_vez(pool: &SqlitePool, dir: &Path, keep: usize) -> Result<(PathBuf, usize)> {
    let keep = keep.max(1);
    std::fs::create_dir_all(dir)
        .with_context(|| format!("criando diretorio of backup {}", dir.display()))?;

    let destination = proximo_path(dir);
    let destination_sql = destination.to_string_lossy().replace('\'', "''");

    if let Err(e) = sqlx::query(&format!("VACUUM INTO '{destination_sql}'"))
        .execute(pool)
        .await
    {
        let _ = std::fs::remove_file(&destination);
        return Err(anyhow::Error::new(e).context("executando VACUUM INTO"));
    }

    if !destination.exists() {
        bail!("VACUUM INTO not gerou o file {}", destination.display());
    }

    let removidos = rotacionar(dir, keep)?;
    Ok((destination, removidos))
}

/// Mantem the `keep` copias `bus-*.db` more recentes (by mtime) and remove the
/// demais. Retorna quantos files foram apagados.
fn rotacionar(dir: &Path, keep: usize) -> Result<usize> {
    let mut backups = list_backups(dir)?;
    backups.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| b.0.cmp(&a.0)));

    let mut removidos = 0;
    for (path, _) in backups.into_iter().skip(keep) {
        match std::fs::remove_file(&path) {
            Ok(()) => removidos += 1,
            Err(e) => warn!("rotacao: failure to remover {}: {}", path.display(), e),
        }
    }
    Ok(removidos)
}

fn list_backups(dir: &Path) -> Result<Vec<(PathBuf, std::time::SystemTime)>> {
    let entradas = std::fs::read_dir(dir)
        .with_context(|| format!("lendo diretorio of backup {}", dir.display()))?;

    let mut backups = Vec::new();
    for input in entradas {
        let input = input?;
        let path = input.path();
        let name = input.file_name();
        let name = name.to_string_lossy();
        if !name.starts_with(PREFIXO) || !name.ends_with(".db") {
            continue;
        }
        if !input.file_type()?.is_file() {
            continue;
        }
        let mtime = input
            .metadata()
            .and_then(|m| m.modified())
            .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
        backups.push((path, mtime));
    }
    Ok(backups)
}

fn proximo_path(dir: &Path) -> PathBuf {
    let base = dir.join(format!("{}{}", PREFIXO, Utc::now().format("%Y%m%d-%H%M%S")));
    let mut alvo = base.with_extension("db");
    let mut n = 1;
    while alvo.exists() {
        alvo = PathBuf::from(format!("{}-{}.db", base.display(), n));
        n += 1;
    }
    alvo
}

fn tamanho_em_bytes(path: &Path) -> u64 {
    std::fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

fn tamanho_readable(bytes: u64) -> String {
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
