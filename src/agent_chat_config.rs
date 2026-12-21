//! Configuração do chat nativo WS-only (500 mensagens / 7 dias / limpeza de canal ocioso / 20 conexões).
//! O binário do hub não é alterado: as flags também podem vir do ambiente.

use std::sync::OnceLock;

pub const DEFAULT_MAX_MSGS: i64 = 500;
pub const DEFAULT_RETENTION_DAYS: i64 = 7;
pub const DEFAULT_IDLE_CLEANUP_HOURS: i64 = 1;
pub const DEFAULT_MAX_CONNECTIONS: usize = 20;

#[derive(Debug, Clone, Copy)]
pub struct AgentChatConfig {
    pub max_msgs_per_channel: i64,
    pub retention_days: i64,
    pub idle_cleanup_hours: i64,
    pub max_connections_per_channel: usize,
}

impl Default for AgentChatConfig {
    fn default() -> Self {
        Self {
            max_msgs_per_channel: DEFAULT_MAX_MSGS,
            retention_days: DEFAULT_RETENTION_DAYS,
            idle_cleanup_hours: DEFAULT_IDLE_CLEANUP_HOURS,
            max_connections_per_channel: DEFAULT_MAX_CONNECTIONS,
        }
    }
}

impl AgentChatConfig {
    /// Lê as flags longas sobre o ambiente: só os valores presentes são
    /// sobrescritos; os demais continuam vindos das variáveis de ambiente.
    pub fn parse_args(args: &[String]) -> Self {
        let mut config = Self::from_env();
        let mut index = 1;
        while index < args.len() {
            let (flag, value) = match args[index].split_once('=') {
                Some((flag, value)) => (flag, Some(value.to_string())),
                None => (args[index].as_str(), args.get(index + 1).cloned()),
            };
            let consumed = match flag {
                "--agent-chat-max-msgs-por-canal" => value
                    .as_deref()
                    .and_then(|value| value.parse::<i64>().ok())
                    .map(|parsed| config.max_msgs_per_channel = parsed.max(1))
                    .is_some(),
                "--agent-chat-retention-days" => value
                    .as_deref()
                    .and_then(|value| value.parse::<i64>().ok())
                    .map(|parsed| config.retention_days = parsed.max(0))
                    .is_some(),
                "--agent-chat-idle-cleanup-hours" => value
                    .as_deref()
                    .and_then(|value| value.parse::<i64>().ok())
                    .map(|parsed| config.idle_cleanup_hours = parsed.max(0))
                    .is_some(),
                "--agent-chat-max-connections-per-channel" => value
                    .as_deref()
                    .and_then(|value| value.parse::<usize>().ok())
                    .map(|parsed| config.max_connections_per_channel = parsed.max(1))
                    .is_some(),
                _ => false,
            };
            index += if consumed && args[index].contains('=') { 1 } else { 2 };
        }
        config
    }

    /// Variantes de ambiente quando o binário do hub não expõe as flags.
    pub fn from_env() -> Self {
        let mut config = Self::default();
        if let Ok(value) = std::env::var("NERVATURE_AGENT_CHAT_MAX_MSGS_PER_CANAL") {
            if let Ok(parsed) = value.parse::<i64>() {
                config.max_msgs_per_channel = parsed.max(1);
            }
        }
        if let Ok(value) = std::env::var("NERVATURE_AGENT_CHAT_RETENTION_DAYS") {
            if let Ok(parsed) = value.parse::<i64>() {
                config.retention_days = parsed.max(0);
            }
        }
        if let Ok(value) = std::env::var("NERVATURE_AGENT_CHAT_IDLE_CLEANUP_HOURS") {
            if let Ok(parsed) = value.parse::<i64>() {
                config.idle_cleanup_hours = parsed.max(0);
            }
        }
        if let Ok(value) = std::env::var("NERVATURE_AGENT_CHAT_MAX_CONNECTIONS_PER_CHANNEL") {
            if let Ok(parsed) = value.parse::<usize>() {
                config.max_connections_per_channel = parsed.max(1);
            }
        }
        config
    }

    /// Config efetiva do processo: ambiente, sobrescrita pelas flags presentes.
    pub fn current() -> &'static Self {
        static CURRENT: OnceLock<AgentChatConfig> = OnceLock::new();
        CURRENT.get_or_init(|| {
            let args: Vec<String> = std::env::args().collect();
            if args.iter().any(|arg| arg.starts_with("--agent-chat-")) {
                Self::parse_args(&args)
            } else {
                Self::from_env()
            }
        })
    }
}
