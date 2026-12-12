//! Adaptador de plataforma de rede: unico ponto com mecanismos Linux-only
//! (TPROXY/`SO_ORIGINAL_DST`/socket Docker default) atras de um trait.
//! O nucleo (`gateway::serve`, relay, spans) depende so desta interface;
//! a implementacao e' escolhida em tempo de compilacao por `cfg(target_os)`.
//!
//! Desvio documentado da assinatura literal da spec: `setup_tproxy` recebe
//! `&GatewayConfig` inteiro (e nao `targets`/`capture` separados) porque o
//! render nftables precisa do `listen_port`, que targets+capture nao carregam.

use crate::gateway::GatewayConfig;
use std::net::{Ipv4Addr, TcpListener};
use tokio::net::TcpStream;

/// Mecanismos de rede dependentes do SO. Superficie propositalmente pequena
/// (`GatewayConfig`/`u16`/`TcpListener`/tupla): nenhum tipo de plataforma
/// (argv de nft, fd cru) vaza para o relay.
pub trait NetworkAdapter: Send + Sync {
    /// Socket Docker default deste SO, como constante associada para poder
    /// alimentar o default do clap (`--docker-socket`) na definicao da flag.
    const DEFAULT_DOCKER_SOCKET: &'static str;

    /// Aplica o estado de firewall/politica do gateway.
    /// Linux: `ip rule`/`ip route` + nft. macOS: no-op com warn (Task 3).
    /// Configuracao e' `&GatewayConfig` (ver nota do modulo).
    fn setup_tproxy(&self, config: &GatewayConfig) -> Result<(), String>;

    /// Liga o listener do gateway. Linux: socket com `IP_TRANSPARENT`.
    /// macOS: `TcpListener` comum (captura indisponivel; gateway degrada).
    fn tproxy_listener(&self, port: u16) -> Result<TcpListener, String>;

    /// Destino original de uma conexao aceita no listener transparente.
    /// Linux: `SO_ORIGINAL_DST`. macOS: sempre `None` (sem captura).
    fn original_dst(&self, stream: &TcpStream) -> Option<(Ipv4Addr, u16)>;

    /// Atalho de instancia para a constante da implementacao.
    fn default_docker_socket(&self) -> &'static str {
        Self::DEFAULT_DOCKER_SOCKET
    }
}

/// Implementacao do hub neste SO, resolvida em compilacao.
/// Builds de teste usam o fake (Task 2); metaforas fora de linux/macos tambem.
#[cfg(all(target_os = "linux", not(test)))]
pub type PlatformAdapter = crate::platform_linux::LinuxAdapter;
#[cfg(all(target_os = "macos", not(test)))]
pub type PlatformAdapter = crate::platform_macos::MacAdapter;
#[cfg(any(test, not(any(target_os = "linux", target_os = "macos"))))]
pub type PlatformAdapter = crate::platform_fake::FakeAdapter;

/// Default de `--docker-socket` do SO corrente, para o ponto de definicao
/// da flag no clap (que nao enxerga a constante associada sem o trait em
/// escopo). Valor explicito da flag sempre vence, em qualquer plataforma.
pub fn docker_socket_default() -> String {
    PlatformAdapter::DEFAULT_DOCKER_SOCKET.to_string()
}
