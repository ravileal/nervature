use anyhow::{bail, Context, Result};
use chrono::Utc;
use sha2::{Digest, Sha256};
use sqlx::SqlitePool;
use std::path::{Path, PathBuf};
use std::time::Duration as StdDuration;
use tracing::{error, info, warn};

/// Periodo do loop de backup.
pub const INTERVALO: StdDuration = StdDuration::from_secs(6 * 60 * 60);
/// Atraso do PRIMEIRO tick: evita coincidir com o boot do dispatcher e da retention.
pub const ATRASO_INICIAL: StdDuration = StdDuration::from_secs(30);
/// Prefixo dos arquivos de backup. Publico de proposito: quem conta/valida backup
/// (testes) usa a MESMA fonte, em vez de repetir o literal e quebrar num rename.
pub const PREFIXO: &str = "event-hub-";

/// Loop periodic: gera the backup consistente via `VACUUM INTO` and rotaciona the
/// copias antigas. Failures sao logadas and not derrubam the service.
pub async fn run(pool: SqlitePool, dir: PathBuf, keep: usize) {
    let mut intervalo =
        tokio::time::interval_at(tokio::time::Instant::now() + ATRASO_INICIAL, INTERVALO);
    loop {
        intervalo.tick().await;
        match backup_uma_vez(&pool, &dir, keep).await {
            Ok((path, removed)) => {
                info!(
                    "backup: {} ({})",
                    path.display(),
                    tamanho_readable(tamanho_em_bytes(&path))
                );
                if removed > 0 {
                    info!("rotation: {} old backups removed", removed);
                }
            }
            Err(e) => error!("failure in backup: {:#}", e),
        }
    }
}

/// Gera the unico backup of `pool` inside of `dir`, grava the sidecar `<arquivo>.sha256`
/// (formato `sha256sum`: `<hex>  <nome>`) logo apos confirmar o arquivo do `VACUUM INTO`
/// and rotaciona mantendo the `keep` copias more recentes. Retorna the path gerado and
/// quantos files foram removed. Falha ao gravar o sidecar e' erro do backup.
pub async fn backup_uma_vez(
    pool: &SqlitePool,
    dir: &Path,
    keep: usize,
) -> Result<(PathBuf, usize)> {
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

    escrever_sidecar_sha256(&destination)?;

    let removed = rotacionar(dir, keep)?;
    Ok((destination, removed))
}

/// Mantem the `keep` copias `event-hub-*.db` more recentes (by mtime) and remove the
/// demais. Retorna quantos files foram apagados.
fn rotacionar(dir: &Path, keep: usize) -> Result<usize> {
    let mut backups = list_backups(dir)?;
    backups.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| b.0.cmp(&a.0)));

    let mut removed = 0;
    for (path, _) in backups.into_iter().skip(keep) {
        match std::fs::remove_file(&path) {
            Ok(()) => {
                removed += 1;
                let sidecar = caminho_sha256(&path);
                if let Err(e) = std::fs::remove_file(&sidecar) {
                    if e.kind() != std::io::ErrorKind::NotFound {
                        warn!("rotation: failure to remover {}: {}", sidecar.display(), e);
                    }
                }
            }
            Err(e) => warn!("rotation: failure to remover {}: {}", path.display(), e),
        }
    }
    Ok(removed)
}

fn list_backups(dir: &Path) -> Result<Vec<(PathBuf, std::time::SystemTime)>> {
    let entries = std::fs::read_dir(dir)
        .with_context(|| format!("lendo diretorio of backup {}", dir.display()))?;

    let mut backups = Vec::new();
    for input in entries {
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

/// Path do sidecar sha256 de um arquivo de backup: `<arquivo>.sha256`.
fn caminho_sha256(path: &Path) -> PathBuf {
    let mut nome = path.as_os_str().to_owned();
    nome.push(".sha256");
    PathBuf::from(nome)
}

/// Grava `<arquivo>.sha256` com `<hex>  <nome>` (`sha256sum`-compativel). Falha de escrita
/// remove o sidecar parcial e vira erro do backup: um par sem hash conferivel nao vale como
/// snapshot para rollback.
fn escrever_sidecar_sha256(path: &Path) -> Result<()> {
    let hex = sha256_hex(path)?;
    let nome = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let sidecar = caminho_sha256(path);
    match std::fs::write(&sidecar, format!("{hex}  {nome}\n")) {
        Ok(()) => Ok(()),
        Err(e) => {
            let _ = std::fs::remove_file(&sidecar);
            Err(anyhow::Error::new(e)
                .context(format!("writing sha256 sidecar {}", sidecar.display())))
        }
    }
}

/// Sha256 hex do arquivo, lido em streaming (backup nao precisa caber em memoria).
fn sha256_hex(path: &Path) -> Result<String> {
    use std::io::Read;

    let mut file = std::fs::File::open(path)
        .with_context(|| format!("opening backup for hashing {}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let lidos = file
            .read(&mut buffer)
            .with_context(|| format!("reading backup for hashing {}", path.display()))?;
        if lidos == 0 {
            break;
        }
        hasher.update(&buffer[..lidos]);
    }
    Ok(hex::encode(hasher.finalize()))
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
