use anyhow::Result;
use clap::Parser;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::watch;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use webhook_bus::api::{self, AppState};
use webhook_bus::cache::CacheAssinantes;
use webhook_bus::destinos::{ConfigExecutor, Contexto, Executor};
use webhook_bus::rotas::ConfigRotas;
use webhook_bus::{backup, db, dispatcher, limpeza, provisionar, retencao};
#[derive(Debug, Parser)]
#[command(name = "webhook-bus", version, about = "Hub de eventos por webhook")]
struct Args {
    /// Porta HTTP
    #[arg(long, default_value_t = 8095)]
    porta: u16,

    /// Caminho do banco SQLite
    #[arg(long, default_value = "./bus.db")]
    db: String,

    /// Segredo global para exigir HMAC-SHA256 (X-Assinatura) no POST /eventos
    #[arg(long)]
    hmac_segredo: Option<String>,

    /// Dias de retencao das entregas (0 = desligado)
    #[arg(long, default_value_t = 30)]
    retencao_dias: i64,

    /// Diretorio para backups periodicos do SQLite (vazio = desligado)
    #[arg(long, default_value = "")]
    backup_dir: String,

    /// Quantas copias de backup manter na rotacao
    #[arg(long, default_value_t = 7)]
    backup_manter: usize,

    /// Socket do Docker para as entregas por comando
    #[arg(long, default_value = "/var/run/docker.sock")]
    docker_socket: String,

    /// Imagem do executor usada nas entregas por comando
    #[arg(long, default_value = "bus-executor:local")]
    executor_imagem: String,

    /// Rede do container do executor (vazio = sem rede)
    #[arg(long, default_value = "")]
    executor_rede: String,

    /// Nome de variavel de ambiente do hub repassada ao container do executor
    /// (repetivel; mesmo contrato de `docker run -e NOME`)
    #[arg(long = "executor-env", value_name = "NOME")]
    executor_env: Vec<String>,

    /// Timeout padrao das entregas por comando (ms)
    #[arg(long, default_value_t = 60000)]
    executor_timeout_ms: u64,

    /// Config do fluxo de eventos: rotas do POST /ingest + secao `topicos`, que o hub
    /// reconcilia no boot (vazio = roteamento e provisionamento desligados)
    #[arg(long = "config", default_value = "")]
    rotas: String,

    /// Nao escreve nada: so relata o que o reconcile da topologia faria (dry-run)
    #[arg(long, default_value_t = false)]
    config_conferir: bool,

    /// Aposenta (`ativo = 0`) o assinante que nao esta no arquivo. Explicito de proposito:
    /// nunca e automatico, e um typo no arquivo nao pode tirar entrega do ar.
    #[arg(long, default_value_t = false)]
    config_podar: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();

    let args = Args::parse();

    let pool = db::init(&args.db).await?;

    // A tabela (com a secao `topicos`) e lida ANTES do cache: o reconcile cria os topicos
    // e os assinantes que faltam, e o `cache.carregar` logo abaixo ja os pega.
    let rotas = if args.rotas.trim().is_empty() {
        info!("roteamento do /ingest desligado (sem --rotas)");
        None
    } else {
        let config = ConfigRotas::carregar(PathBuf::from(&args.rotas).as_path())?;
        // Recusa subir se o arquivo citar topico que nao existe na secao `topicos`.
        config.validar().map_err(anyhow::Error::msg)?;
        if !config.topicos.is_empty() {
            let resumo =
                provisionar::aplicar(&pool, &config, args.config_conferir, args.config_podar)
                    .await?;
            let declarados: usize = config.topicos.values().map(|t| t.assinantes.len()).sum();
            if !resumo.mudou() {
                info!(
                    "topologia do arquivo confere com o banco ({} topico(s), {} assinante(s) declarados)",
                    config.topicos.len(),
                    declarados
                );
            } else if args.config_conferir {
                warn!(
                    "[conferir] a topologia divergiria: {} topico(s) e {} assinante(s) a criar, {} a atualizar, {} a aposentar — NADA foi escrito",
                    resumo.topicos_criados,
                    resumo.assinantes_criados,
                    resumo.assinantes_atualizados,
                    resumo.assinantes_podados
                );
            } else {
                info!(
                    "topologia aplicada do arquivo: {} topico(s) e {} assinante(s) criado(s), {} atualizado(s), {} aposentado(s)",
                    resumo.topicos_criados,
                    resumo.assinantes_criados,
                    resumo.assinantes_atualizados,
                    resumo.assinantes_podados
                );
            }
        }
        info!(
            "tabela carregada de {} ({} produtor(es), {} topico(s))",
            args.rotas,
            config.produtores.len(),
            config.topicos.len()
        );
        Some(Arc::new(config))
    };

    let recuperadas = db::recuperar_em_entrega(&pool).await?;
    if recuperadas > 0 {
        warn!(
            "boot: {} entregas presas em 'em_entrega' devolvidas para 'pendente'",
            recuperadas
        );
    } else {
        info!("boot: nenhuma entrega presa em 'em_entrega'");
    }

    let cache = Arc::new(CacheAssinantes::novo());
    let total = cache.carregar(&pool).await?;
    tracing::info!("{} assinantes ativos carregados no cache", total);

    let (recarga_tx, recarga_rx) = watch::channel(0u64);
    let (encerrar_tx, encerrar_rx) = watch::channel(false);

    let executor = match bollard::Docker::connect_with_socket(
        &args.docker_socket,
        120,
        bollard::API_DEFAULT_VERSION,
    ) {
        Ok(docker) => {
            // Antes de qualquer entrega: faxina dos containers do executor que sobraram de um
            // hub que morreu no meio. Roda aqui porque e onde a conexao com o Docker existe.
            match limpeza::orfaos(&docker).await {
                Ok(0) => info!("faxina: nenhum executor orfao"),
                Ok(n) => info!("faxina: {n} executor(es) orfao(s) removido(s)"),
                Err(e) => warn!("faxina dos executors orfaos falhou: {e}"),
            }
            Executor::Docker(docker)
        }
        Err(e) => {
            warn!(
                "docker indisponivel em {} ({}); entregas por comando falharao",
                args.docker_socket, e
            );
            Executor::Indisponivel(e.to_string())
        }
    };

    let ctx = Arc::new(Contexto {
        http: reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?,
        executor,
        config: ConfigExecutor {
            socket: args.docker_socket.clone(),
            imagem: args.executor_imagem.clone(),
            rede: args.executor_rede.clone(),
            timeout_ms: args.executor_timeout_ms,
            env: args.executor_env.clone(),
        },
    });

    let pool_dispatcher = pool.clone();
    let cache_dispatcher = cache.clone();
    let mut dispatcher_task = tokio::spawn(async move {
        dispatcher::executar(pool_dispatcher, cache_dispatcher, ctx, recarga_rx, encerrar_rx).await;
    });

    let pool_retencao = pool.clone();
    let dias = args.retencao_dias;
    let retencao_task = tokio::spawn(async move {
        retencao::executar(pool_retencao, dias).await;
    });

    let backup_task = if args.backup_dir.is_empty() {
        None
    } else {
        let pool_backup = pool.clone();
        let dir = PathBuf::from(&args.backup_dir);
        let manter = args.backup_manter;
        info!(
            "backup periodico ligado: dir={} manter={}",
            dir.display(),
            manter
        );
        Some(tokio::spawn(async move {
            backup::executar(pool_backup, dir, manter).await;
        }))
    };

    let estado = AppState {
        pool: pool.clone(),
        cache,
        recarga: recarga_tx,
        hmac_segredo: args.hmac_segredo.map(Arc::new),
        rotas,
    };

    let app = api::router(estado);
    let endereco = format!("0.0.0.0:{}", args.porta);
    let listener = tokio::net::TcpListener::bind(&endereco).await?;
    tracing::info!("webhook-bus ouvindo em http://{}", endereco);

    let encerrar_http = encerrar_tx.clone();
    let shutdown = async move {
        aguardar_encerramento().await;
        let _ = encerrar_http.send(true);
    };

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown)
        .await?;

    info!("servidor http encerrado; aguardando entregas em voo (ate 15s)");
    let _ = encerrar_tx.send(true);

    match tokio::time::timeout(Duration::from_secs(15), &mut dispatcher_task).await {
        Ok(_) => info!("dispatcher encerrado sem entregas em voo"),
        Err(_) => {
            warn!("timeout aguardando entregas em voo; abortando dispatcher");
            dispatcher_task.abort();
            let _ = dispatcher_task.await;
        }
    }

    retencao_task.abort();
    if let Some(tarefa) = backup_task {
        tarefa.abort();
    }

    let devolvidas = db::recuperar_em_entrega(&pool).await.unwrap_or(0);
    info!("encerrando: {} entregas devolvidas para pendente", devolvidas);

    Ok(())
}

async fn aguardar_encerramento() {
    let mut terminar = signal(SignalKind::terminate()).expect("instalando handler de SIGTERM");
    let mut interromper = signal(SignalKind::interrupt()).expect("instalando handler de SIGINT");

    tokio::select! {
        _ = terminar.recv() => info!("SIGTERM recebido, encerrando"),
        _ = interromper.recv() => info!("SIGINT recebido, encerrando"),
    }
}
