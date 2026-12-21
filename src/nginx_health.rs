//! Health do modo `host-docker`: backup/restore do conf, sonda HTTP e decisão
//! de rollback.
//!
//! Os três pedaços são independentes de propósito: o backup é byte-idêntico e
//! nomeado pelo hash curto do conteúdo; a sonda é um GET com timeout curto onde
//! 2xx/3xx contam como sucesso e 4xx/5xx viram erro tipado (sem depender de
//! `State.Health` do compose); o rollback só deixa de acontecer quando `nginx -t`
//! e a sonda passam.

use std::path::{Path, PathBuf};
use std::time::Duration;

use sha2::{Digest, Sha256};

/// Erros tipados do ciclo de health. `code()` é estável para API/CLI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HealthError {
    /// O conf (ou o backup) não pôde ser lido.
    Read(String),
    /// O arquivo não pôde ser escrito.
    Write(String),
    /// O backup não segue o formato `<path>.bak.<hash>`.
    InvalidBackup(String),
    /// O backup não corresponde ao hash registrado (conteúdo adulterado).
    BackupCorrupted(String),
    /// A sonda estourou o timeout.
    Timeout(String),
    /// A sonda não conseguiu conectar.
    Connection(String),
    /// A sonda recebeu status fora de 2xx/3xx.
    Status(u16),
}

impl HealthError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Read(_) => "read_failed",
            Self::Write(_) => "write_failed",
            Self::InvalidBackup(_) => "invalid_backup",
            Self::BackupCorrupted(_) => "backup_corrupted",
            Self::Timeout(_) => "probe_timeout",
            Self::Connection(_) => "probe_connection",
            Self::Status(_) => "probe_status",
        }
    }
}

impl std::fmt::Display for HealthError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Read(msg) => write!(f, "read failed: {msg}"),
            Self::Write(msg) => write!(f, "write failed: {msg}"),
            Self::InvalidBackup(msg) => write!(f, "invalid backup: {msg}"),
            Self::BackupCorrupted(msg) => write!(f, "backup corrupted: {msg}"),
            Self::Timeout(msg) => write!(f, "health probe timeout: {msg}"),
            Self::Connection(msg) => write!(f, "health probe connection failed: {msg}"),
            Self::Status(status) => write!(f, "health probe returned HTTP {status}"),
        }
    }
}

impl std::error::Error for HealthError {}

/// Backup de um conf: onde ele foi gravado e o sha256 do conteúdo.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Backup {
    /// Caminho do arquivo de backup (`<original>.bak.<12 primeiros do sha256>`).
    pub path: PathBuf,
    /// sha256 hex do conteúdo copiado.
    pub hash: String,
}

/// Resultado de uma sonda saudável.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthReport {
    pub url: String,
    pub status: u16,
}

/// Copia o conf para `<path>.bak.<hash curto>` e devolve o sha256 completo.
pub fn backup_conf(path: &Path) -> Result<Backup, HealthError> {
    let bytes = std::fs::read(path)
        .map_err(|err| HealthError::Read(format!("{}: {err}", path.display())))?;
    let hash = hex::encode(Sha256::digest(&bytes));
    let short = &hash[..12];
    let backup_path = PathBuf::from(format!("{}.bak.{short}", path.display()));
    std::fs::write(&backup_path, &bytes)
        .map_err(|err| HealthError::Write(format!("{}: {err}", backup_path.display())))?;
    Ok(Backup {
        path: backup_path,
        hash,
    })
}

/// Restaura o conteúdo do backup no arquivo original, conferindo o hash antes.
pub fn restore_conf(backup: &Backup) -> Result<(), HealthError> {
    let original = original_path(&backup.path)?;
    let bytes = std::fs::read(&backup.path)
        .map_err(|err| HealthError::Read(format!("{}: {err}", backup.path.display())))?;
    let actual = hex::encode(Sha256::digest(&bytes));
    if actual != backup.hash {
        return Err(HealthError::BackupCorrupted(format!(
            "{}: expected {}, found {}",
            backup.path.display(),
            backup.hash,
            actual
        )));
    }
    std::fs::write(&original, &bytes)
        .map_err(|err| HealthError::Write(format!("{}: {err}", original.display())))
}

fn original_path(backup_path: &Path) -> Result<PathBuf, HealthError> {
    let text = backup_path.to_string_lossy();
    let Some(index) = text.rfind(".bak.") else {
        return Err(HealthError::InvalidBackup(format!(
            "{}: expected <path>.bak.<hash>",
            backup_path.display()
        )));
    };
    if index == 0 {
        return Err(HealthError::InvalidBackup(format!(
            "{}: empty original path",
            backup_path.display()
        )));
    }
    Ok(PathBuf::from(&text[..index]))
}

/// GET com timeout curto. Sucesso = 2xx/3xx; o resto vira erro tipado.
pub async fn probe_health(url: &str, timeout: Duration) -> Result<HealthReport, HealthError> {
    let client = reqwest::Client::builder()
        .timeout(timeout)
        // Sem seguir redirect: 3xx é sucesso visível, não um 2xx disfarçado.
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|err| HealthError::Connection(format!("{url}: {err}")))?;

    let response = client.get(url).send().await.map_err(|err| {
        if err.is_timeout() {
            HealthError::Timeout(format!("{url}: {err}"))
        } else {
            HealthError::Connection(format!("{url}: {err}"))
        }
    })?;

    let status = response.status().as_u16();
    if (200..400).contains(&status) {
        Ok(HealthReport {
            url: url.to_string(),
            status,
        })
    } else {
        Err(HealthError::Status(status))
    }
}

/// Rollback quando `nginx -t` falha ou a sonda não passa.
pub fn decide_rollback(nginx_t_conf_ok: bool, probe: &Result<HealthReport, HealthError>) -> bool {
    !nginx_t_conf_ok || probe.is_err()
}
