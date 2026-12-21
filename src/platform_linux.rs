//! Adaptador Linux: o codigo de TPROXY que vivia em `gateway.rs`, movido
//! verbatim (comandos, logs `setup warn`, tolerancia a erro). Nenhuma
//! mudanca de comportamento: falha de comando continua sendo warn e o
//! listener sobe mesmo assim (paridade com o sidecar Python original).

use crate::gateway::{render_nftables, GatewayConfig};
use crate::platform::NetworkAdapter;
use std::io;
use std::net::{Ipv4Addr, TcpListener};
use std::os::raw::{c_int, c_void};
use std::os::unix::io::AsRawFd;
use std::process::Command;
use tokio::net::TcpStream;

/// `SOL_IP`/`SO_ORIGINAL_DST`/`IP_TRANSPARENT` no Linux. O repo pina em teste
/// que `Cargo.toml` nao ganha `libc` (mdns_lifecycle), entao as duas syscalls
/// sao declaradas direto no ABI do sistema — sem dependencia nova.
const SOL_IP: c_int = 0;
const SO_ORIGINAL_DST: c_int = 80;
const IP_TRANSPARENT: c_int = 19;

extern "C" {
    fn setsockopt(
        fd: c_int,
        level: c_int,
        optname: c_int,
        optval: *const c_void,
        optlen: u32,
    ) -> c_int;
    fn getsockopt(
        fd: c_int,
        level: c_int,
        optname: c_int,
        optval: *mut c_void,
        optlen: *mut u32,
    ) -> c_int;
}

fn run_cmd(argv: &[&str]) {
    match Command::new(argv[0]).args(&argv[1..]).status() {
        Ok(status) if status.success() => {}
        Ok(_) => tracing::warn!(cmd = argv[0], error = "CalledProcessError", "setup warn"),
        Err(error) => tracing::warn!(cmd = argv[0], error = %error.kind(), "setup warn"),
    }
}

fn bind_transparent(port: u16) -> anyhow::Result<TcpListener> {
    let socket = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    socket.set_reuse_address(true)?;
    let ligado: c_int = 1;
    // SAFETY: fd valido do socket recem-criado; ponteiro/len de um c_int local.
    let rc = unsafe {
        setsockopt(
            socket.as_raw_fd(),
            SOL_IP,
            IP_TRANSPARENT,
            &ligado as *const c_int as *const c_void,
            std::mem::size_of::<c_int>() as u32,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error().into());
    }
    let endereco = std::net::SocketAddr::from((Ipv4Addr::UNSPECIFIED, port));
    socket.bind(&endereco.into())?;
    socket.listen(128)?;
    socket.set_nonblocking(true)?;
    Ok(socket.into())
}

fn original_dst_of<S: AsRawFd>(stream: &S) -> Option<(Ipv4Addr, u16)> {
    let mut raw = [0u8; 16];
    let mut len = raw.len() as u32;
    // SAFETY: buffer fixo de 16 bytes e len coerente com ele.
    let rc = unsafe {
        getsockopt(
            stream.as_raw_fd(),
            SOL_IP,
            SO_ORIGINAL_DST,
            raw.as_mut_ptr() as *mut c_void,
            &mut len,
        )
    };
    if rc != 0 {
        return None;
    }
    crate::gateway::parse_original_dst(&raw[..len as usize])
}

/// Adaptador do Linux nativo (hub em container com `NET_ADMIN` ou host).
#[derive(Clone, Copy, Debug, Default)]
pub struct LinuxAdapter;

impl NetworkAdapter for LinuxAdapter {
    const DEFAULT_DOCKER_SOCKET: &'static str = "/var/run/docker.sock";

    fn setup_tproxy(&self, config: &GatewayConfig) -> Result<(), String> {
        // Corpo do antigo `setup_network` de `gateway.rs`, verbatim: entrega
        // cada destino no hub e aplica o TPROXY escopado por destino. Falha de
        // comando e' warn (dentro de `run_cmd`); o listener ainda sobe.
        for vip in config.destinations() {
            let cidr = format!("{vip}/32");
            run_cmd(&[
                "/sbin/ip", "rule", "add", "iif", "eth0", "to", &cidr, "lookup", "100",
            ]);
            run_cmd(&[
                "/sbin/ip", "route", "add", "local", &cidr, "dev", "lo", "table", "100",
            ]);
        }
        let path = "/tmp/hub-gateway-nftables.conf";
        match std::fs::write(path, render_nftables(config)) {
            Ok(()) => run_cmd(&["/usr/sbin/nft", "-f", path]),
            Err(error) => {
                tracing::warn!(cmd = "/usr/sbin/nft", error = %error.kind(), "setup warn")
            }
        }
        Ok(())
    }

    fn tproxy_listener(&self, port: u16) -> Result<TcpListener, String> {
        bind_transparent(port).map_err(|error| error.to_string())
    }

    fn original_dst(&self, stream: &TcpStream) -> Option<(Ipv4Addr, u16)> {
        original_dst_of(stream)
    }
}
