//! Adaptador fake para testes: nenhuma syscall de plataforma. `setup_tproxy`
//! so' registra a chamada, o listener e' um loopback comum e o destino
//! original e' um valor fixo configuravel — os testes exercitam os mesmos
//! caminhos de resolve/relay do Linux sem root/`NET_ADMIN`.

use crate::gateway::{CaptureRule, GatewayConfig, GatewayTarget};
use crate::platform::NetworkAdapter;
use std::net::{Ipv4Addr, TcpListener};
use std::sync::{Arc, Mutex};
use tokio::net::TcpStream;

#[derive(Debug, Default)]
struct FakeInner {
    setups: Mutex<Vec<(Vec<GatewayTarget>, Vec<CaptureRule>)>>,
    dst: Mutex<Option<(Ipv4Addr, u16)>>,
}

/// Clone barato: todos os clones compartilham as chamadas gravadas e o
/// destino configurado (o teste guarda um clone e inspeciona depois).
#[derive(Clone, Debug, Default)]
pub struct FakeAdapter {
    inner: Arc<FakeInner>,
}

impl FakeAdapter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_original_dst(dst: Option<(Ipv4Addr, u16)>) -> Self {
        let fake = Self::new();
        fake.set_original_dst(dst);
        fake
    }

    pub fn set_original_dst(&self, dst: Option<(Ipv4Addr, u16)>) {
        *self
            .inner
            .dst
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = dst;
    }

    /// Chamadas de `setup_tproxy` recebidas ate' aqui, na ordem.
    pub fn setup_calls(&self) -> Vec<(Vec<GatewayTarget>, Vec<CaptureRule>)> {
        self.inner
            .setups
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

impl NetworkAdapter for FakeAdapter {
    const DEFAULT_DOCKER_SOCKET: &'static str = "/var/run/docker.sock";

    fn setup_tproxy(&self, config: &GatewayConfig) -> Result<(), String> {
        self.inner
            .setups
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push((config.targets.clone(), config.capture.clone()));
        Ok(())
    }

    fn tproxy_listener(&self, port: u16) -> Result<TcpListener, String> {
        TcpListener::bind((Ipv4Addr::LOCALHOST, port)).map_err(|error| error.to_string())
    }

    fn original_dst(&self, _stream: &TcpStream) -> Option<(Ipv4Addr, u16)> {
        *self
            .inner
            .dst
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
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
    fn setup_registra_targets_e_captura_sem_syscalls() {
        let fake = FakeAdapter::new();
        assert!(fake.setup_calls().is_empty());
        let mut cfg = config();
        cfg.capture.push(CaptureRule {
            ip: "172.23.0.9".to_string(),
            port: 8481,
        });
        fake.setup_tproxy(&cfg).unwrap();
        let calls = fake.setup_calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, cfg.targets);
        assert_eq!(calls[0].1, cfg.capture);
        // Clone compartilha o registro (handle de inspecao pos-serve).
        let clone = fake.clone();
        fake.setup_tproxy(&cfg).unwrap();
        assert_eq!(clone.setup_calls().len(), 2);
    }

    #[test]
    fn listener_loopback_aceita_conexao() {
        let fake = FakeAdapter::new();
        let listener = fake.tproxy_listener(0).unwrap();
        let addr = listener.local_addr().unwrap();
        assert_eq!(addr.ip(), Ipv4Addr::LOCALHOST);
        let cliente = std::net::TcpStream::connect(addr).unwrap();
        let (aceita, _) = listener.accept().unwrap();
        assert_eq!(aceita.peer_addr().unwrap(), cliente.local_addr().unwrap());
    }

    #[tokio::test]
    async fn original_dst_devolve_o_valor_configurado() {
        let fake = FakeAdapter::with_original_dst(Some((Ipv4Addr::new(10, 99, 0, 100), 8481)));
        let listener = fake.tproxy_listener(0).unwrap();
        let addr = listener.local_addr().unwrap();
        let cliente = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (aceita_std, _) = listener.accept().unwrap();
        aceita_std.set_nonblocking(true).unwrap();
        let aceita = TcpStream::from_std(aceita_std).unwrap();
        assert_eq!(
            fake.original_dst(&aceita),
            Some((Ipv4Addr::new(10, 99, 0, 100), 8481))
        );
        // Sem configuracao, o fake devolve None como um stream sem destino.
        let sem_dst = FakeAdapter::new();
        assert_eq!(sem_dst.original_dst(&aceita), None);
        // O destino e' reconfiguravel no mesmo handle.
        fake.set_original_dst(Some((Ipv4Addr::new(172, 23, 0, 9), 9091)));
        assert_eq!(
            fake.original_dst(&aceita),
            Some((Ipv4Addr::new(172, 23, 0, 9), 9091))
        );
        drop(cliente);
    }
}
