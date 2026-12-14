//! Sidecar `.sha256` dos backups (hub smooth deploy, Task 3).
//!
//! `backup_uma_vez` grava `<arquivo>.sha256` no formato `sha256sum` logo apos o
//! `VACUUM INTO`, e a rotacao apaga o sidecar junto do `.db`. O hash e' conferido
//! recalculando o sha256 do arquivo gerado; a rotacao usa `keep=1` com dois backups
//! (sleep de 1,1s entre eles, mesmo padrao do teste de rotacao em `integration.rs`,
//! porque os nomes colidem por segundo).

use sha2::{Digest, Sha256};
use sqlx::SqlitePool;

use nervature::backup::backup_uma_vez;
use nervature::db;

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("criando diretorio temporario");
    let path = dir.path().join("hub.db");
    let pool = db::init(path.to_str().unwrap())
        .await
        .expect("abrindo sqlite temporario");
    (pool, dir)
}

fn caminho_sidecar(path: &std::path::Path) -> std::path::PathBuf {
    let mut nome = path.as_os_str().to_owned();
    nome.push(".sha256");
    std::path::PathBuf::from(nome)
}

#[tokio::test]
async fn backup_grava_sidecar_sha256_conferivel() {
    let (pool, _origem) = pool_temporario().await;
    let destino = tempfile::tempdir().expect("criando dir de backup");

    let (path, removed) = backup_uma_vez(&pool, destino.path(), 3)
        .await
        .expect("gerando backup");
    assert!(path.exists(), "o .db do backup existe");
    assert_eq!(removed, 0, "nada a rotacionar no primeiro backup");

    // O sidecar existe ao lado, com o formato <hex>  <nome> do sha256sum.
    let sidecar = caminho_sidecar(&path);
    assert!(sidecar.exists(), "sidecar gerado ao lado do backup");
    let conteudo = std::fs::read_to_string(&sidecar).expect("lendo sidecar");
    let (hex_no_sidecar, nome_no_sidecar) = conteudo
        .trim_end()
        .split_once("  ")
        .expect("sidecar no formato '<hex>  <nome>'");
    assert_eq!(hex_no_sidecar.len(), 64, "hex sha256 tem 64 caracteres");
    assert!(
        hex_no_sidecar
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
        "hex minusculo: {hex_no_sidecar}"
    );
    assert_eq!(
        nome_no_sidecar,
        path.file_name().unwrap().to_string_lossy(),
        "o nome no sidecar e' o basename do arquivo",
    );

    // O hash confere com o sha256 recalculado do arquivo.
    let bytes = std::fs::read(&path).expect("lendo o .db gerado");
    let mut hasher = Sha256::new();
    hasher.update(&bytes);
    assert_eq!(hex::encode(hasher.finalize()), hex_no_sidecar);
}

#[tokio::test]
async fn rotacao_remove_o_par_db_e_sha256() {
    let (pool, _origem) = pool_temporario().await;
    let destino = tempfile::tempdir().expect("criando dir de backup");

    let (primeiro, _) = backup_uma_vez(&pool, destino.path(), 1)
        .await
        .expect("primeiro backup");
    let sidecar_primeiro = caminho_sidecar(&primeiro);
    assert!(primeiro.exists() && sidecar_primeiro.exists());

    // Nomes sao por segundo: sem o intervalo os dois cairiam no mesmo path.
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;

    let (segundo, removed) = backup_uma_vez(&pool, destino.path(), 1)
        .await
        .expect("segundo backup");
    assert_eq!(removed, 1, "keep=1 rotaciona o backup antigo");
    assert_ne!(primeiro, segundo);

    // O par antigo some junto; o novo fica com o sidecar.
    assert!(!primeiro.exists(), "o .db rotacionado sai");
    assert!(
        !sidecar_primeiro.exists(),
        "o .sha256 rotaciona junto do .db"
    );
    assert!(segundo.exists(), "o backup novo fica");
    assert!(
        caminho_sidecar(&segundo).exists(),
        "o sidecar do backup novo fica"
    );

    // Nenhum .sha256 orfao sobrou no diretorio.
    for entrada in std::fs::read_dir(destino.path()).expect("listando backups") {
        let entrada = entrada.expect("entrada valida");
        let nome = entrada.file_name().to_string_lossy().into_owned();
        if let Some(db_nome) = nome.strip_suffix(".sha256") {
            assert!(
                destino.path().join(db_nome).exists(),
                "sidecar sem .db correspondente: {nome}"
            );
        }
    }
}
