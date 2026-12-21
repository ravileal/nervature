//! Adaptador macOS: gateway degradado, nunca captura silenciosa fingida.
//! O macOS nao tem TPROXY equivalente sem regras PF com root (fora de
//! escopo): o setup avisa uma unica vez e segue, o listener e' comum e
//! `original_dst` e' sempre `None` — o relay cai no caminho legado de
//! destino unico/sem destino, identico ao de um Linux sem `SO_ORIGINAL_DST`.
//! A topologia suportada para captura num hub Mac continua sendo o hub em
//! container Linux (VM do Docker Desktop).

use crate::gateway::GatewayConfig;
use crate::platform::NetworkAdapter;
use std::net::{Ipv4Addr, TcpListener};
use std::sync::Once;
use tokio::net::TcpStream;

/// Adaptador do macOS nativo. O `Once` garante o warn unico de boot mesmo
/// se `setup_tproxy` for chamado mais de uma vez.
#[derive(Debug)]
pub struct MacAdapter {
    warned: Once,
}

impl Default for MacAdapter {
    fn default() -> Self {
        Self {
            warned: Once::new(),
        }
    }
}

impl MacAdapter {
    fn warn_once(&self) {
        self.warned.call_once(|| {
            tracing::warn!(
                "gateway capture indisponivel no macOS (sem TPROXY): hub continua com o gateway degradado"
            );
        });
    }
}

impl NetworkAdapter for MacAdapter {
    const DEFAULT_DOCKER_SOCKET: &'static str = "/var/run/docker.sock";

    fn setup_tproxy(&self, _config: &GatewayConfig) -> Result<(), String> {
        self.warn_once();
        Ok(())
    }

    fn tproxy_listener(&self, port: u16) -> Result<TcpListener, String> {
        // Listener comum, sem opt transparente (falharia no Darwin).
        TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)).map_err(|error| error.to_string())
    }

    fn original_dst(&self, _stream: &TcpStream) -> Option<(Ipv4Addr, u16)> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gateway::GatewayConfig;

    fn config() -> GatewayConfig {
        GatewayConfig::parse(
            r#"[{"vip":"10.99.0.100","dport":8481,"backend_host":"172.23.0.9","backend_port":8481}]"#,
            18081,
        )
        .unwrap()
    }

    #[test]
    fn setup_e_noop_ok_e_default_eh_docker_desktop() {
        let adapter = MacAdapter::default();
        // Warn-not-die: setup nunca falha neste SO, nem repetido (warn-once
        // nao pode virar erro na segunda chamada).
        assert!(adapter.setup_tproxy(&config()).is_ok());
        assert!(adapter.setup_tproxy(&config()).is_ok());
        assert_eq!(MacAdapter::DEFAULT_DOCKER_SOCKET, "/var/run/docker.sock");
        assert_eq!(adapter.default_docker_socket(), "/var/run/docker.sock");
    }

    #[test]
    fn listener_comum_liga_sem_opt_transparente() {
        let adapter = MacAdapter::default();
        let listener = adapter.tproxy_listener(0).unwrap();
        let addr = listener.local_addr().unwrap();
        assert_ne!(addr.port(), 0);
        let cliente = std::net::TcpStream::connect(addr).unwrap();
        let (aceita, _) = listener.accept().unwrap();
        assert_eq!(aceita.peer_addr().unwrap(), cliente.local_addr().unwrap());
    }

    #[tokio::test]
    async fn original_dst_eh_sempre_none() {
        let adapter = MacAdapter::default();
        let listener = adapter.tproxy_listener(0).unwrap();
        let addr = listener.local_addr().unwrap();
        let _cliente = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (aceita_std, _) = listener.accept().unwrap();
        aceita_std.set_nonblocking(true).unwrap();
        let aceita = TcpStream::from_std(aceita_std).unwrap();
        assert_eq!(adapter.original_dst(&aceita), None);
    }
}
