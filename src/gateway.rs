//! Gateway TPROXY (opcao B): L4 transparente dentro do hub Rust.
//!
//! Substitui o sidecar Python (`gateway/hub-proxy.py`) mantendo o contrato:
//! parse de `GATEWAY_TARGETS`, render nftables por alvo, relay TCP cru com
//! `SO_ORIGINAL_DST` e span sintetico `gateway.hop` escrito direto no
//! `SpanStore` (sem HTTP de loopback).

use serde_json::Value;

/// Um par virtual -> backend. `(vip, dport)` e a chave unica do mapa.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GatewayTarget {
    pub vip: String,
    pub dport: u16,
    pub backend_host: String,
    pub backend_port: u16,
}

impl GatewayTarget {
    /// Rotulo `host:porta` do backend, igual ao `backend` do sidecar Python.
    pub fn backend(&self) -> String {
        format!("{}:{}", self.backend_host, self.backend_port)
    }
}

/// Configuracao do gateway: lista de alvos + porta de escuta do TPROXY.
#[derive(Clone, Debug)]
pub struct GatewayConfig {
    pub targets: Vec<GatewayTarget>,
    pub listen_port: u16,
}

impl GatewayConfig {
    /// Parse do JSON de `--gateway-targets` com a mesma validacao do parser
    /// Python (F1): JSON malformado, lista vazia, item incompleto, porta fora de
    /// 1..=65535 e par `(vip, dport)` duplicado. Nao aceita o formato documento
    /// `{project, targets}` do rollout — so lista, como o sidecar.
    pub fn parse(json: &str, listen_port: u16) -> Result<Self, String> {
        let parsed: Value = serde_json::from_str(json)
            .map_err(|_| "GATEWAY_TARGETS invalido: JSON malformado".to_string())?;
        let items = match parsed {
            Value::Array(items) if !items.is_empty() => items,
            _ => return Err("GATEWAY_TARGETS invalido: lista vazia".to_string()),
        };

        let mut targets = Vec::with_capacity(items.len());
        for (index, item) in items.iter().enumerate() {
            targets.push(parse_item(item, index)?);
        }

        let mut keys = std::collections::HashSet::with_capacity(targets.len());
        for target in &targets {
            if !keys.insert((target.vip.clone(), target.dport)) {
                return Err("GATEWAY_TARGETS invalido: par vip+dport duplicado".to_string());
            }
        }

        Ok(Self {
            targets,
            listen_port,
        })
    }

    /// VIPs unicos na ordem de declaracao (drop e policy route por VIP).
    pub fn vips(&self) -> Vec<String> {
        let mut vips: Vec<String> = Vec::new();
        for target in &self.targets {
            if !vips.contains(&target.vip) {
                vips.push(target.vip.clone());
            }
        }
        vips
    }
}

fn parse_item(item: &Value, index: usize) -> Result<GatewayTarget, String> {
    let object = item
        .as_object()
        .ok_or_else(|| format!("GATEWAY_TARGETS[{index}] deve ser objeto"))?;

    let text_field = |key: &str| -> Result<String, String> {
        match object.get(key).and_then(Value::as_str) {
            Some(value) if !value.trim().is_empty() => Ok(value.trim().to_string()),
            _ => Err(format!("GATEWAY_TARGETS[{index}].{key} ausente ou vazio")),
        }
    };
    let port_field = |key: &str| -> Result<u16, String> {
        let raw = object
            .get(key)
            .ok_or_else(|| format!("GATEWAY_TARGETS[{index}].{key} nao e inteiro"))?;
        let number = match raw {
            // `int()` do Python aceita float e string numerica; paridade mantida.
            Value::Number(number) => number
                .as_i64()
                .or_else(|| number.as_f64().map(|value| value.trunc() as i64)),
            Value::String(text) => text.trim().parse::<i64>().ok(),
            _ => None,
        }
        .ok_or_else(|| format!("GATEWAY_TARGETS[{index}].{key} nao e inteiro"))?;
        u16::try_from(number)
            .ok()
            .filter(|port| (1..=65535).contains(port))
            .ok_or_else(|| format!("GATEWAY_TARGETS[{index}].{key} fora de 1..65535"))
    };

    Ok(GatewayTarget {
        vip: text_field("vip")?,
        dport: port_field("dport")?,
        backend_host: text_field("backend_host")?,
        backend_port: port_field("backend_port")?,
    })
}

/// Esqueleto unico das regras nft (mesmo de `gateway/nftables.conf`): o hub
/// gera drop/tproxy/DNAT por alvo e substitui os marcadores.
const NFTABLES_TEMPLATE: &str = r#"# Esqueleto unico das regras nft do hub gateway. O hub gera as linhas
# de drop/tproxy/DNAT a partir de GATEWAY_TARGETS (lista {vip,dport,backend_host,
# backend_port}) e substitui os marcadores antes de aplicar; nao existe dport
# nem destino fixo neste arquivo.
#
# Loop: o pacote redirecionado reaparece com o mesmo daddr/dport e ct invalid;
# o drop por VIP vem antes dos accepts, escopado ao VIP, sem tocar outro trafego.
# Sem fwmark: a policy rule e por entrada + destino (ip rule iif eth0 to VIP).
table ip hub_gateway {
  chain prerouting {
    type filter hook prerouting priority -150; policy accept;
@@GATEWAY_PREROUTING@@
  }

  chain relay_output {
    type nat hook output priority dstnat; policy accept;
    # O relay diala o original_dst (VIP:dport); o DNAT entrega ao backend real.
@@GATEWAY_RELAY_OUTPUT@@
  }
}
"#;

/// Instancia o template sobre os alvos: um drop por VIP, um tproxy por
/// `(vip, dport)` e um DNAT por item (mesmo texto do Python).
pub fn render_nftables(config: &GatewayConfig) -> String {
    let mut prerouting: Vec<String> = config
        .vips()
        .into_iter()
        .map(|vip| format!("    ip daddr {vip} ct state invalid counter drop"))
        .collect();
    prerouting.extend(config.targets.iter().map(|target| {
        format!(
            "    ip daddr {} tcp dport {} counter tproxy to :{} accept",
            target.vip, target.dport, config.listen_port
        )
    }));
    let relay_output: Vec<String> = config
        .targets
        .iter()
        .map(|target| {
            format!(
                "    ip daddr {} tcp dport {} dnat to {}",
                target.vip,
                target.dport,
                target.backend()
            )
        })
        .collect();

    NFTABLES_TEMPLATE
        .replace("@@GATEWAY_PREROUTING@@", &prerouting.join("\n"))
        .replace("@@GATEWAY_RELAY_OUTPUT@@", &relay_output.join("\n"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_rejeita_json_invalido_e_item_incompleto() {
        assert!(GatewayConfig::parse("not-json", 18081)
            .unwrap_err()
            .starts_with("GATEWAY_TARGETS invalido: "));
        assert!(GatewayConfig::parse(r#"{"targets":[]}"#, 18081)
            .unwrap_err()
            .contains("lista vazia"));
        assert!(GatewayConfig::parse(
            r#"[{"vip":"10.99.0.100","dport":70000,"backend_host":"172.23.0.9","backend_port":8481}]"#,
            18081
        )
        .is_err());
        assert!(GatewayConfig::parse(
            r#"[{"vip":"10.99.0.100","dport":8481,"backend_host":"172.23.0.9","backend_port":8481},{"vip":"10.99.0.100","dport":8481,"backend_host":"172.23.0.3","backend_port":80}]"#,
            18081
        )
        .is_err()); // par duplicado
    }

    #[test]
    fn parse_espelha_mensagens_do_parser_python() {
        assert_eq!(
            GatewayConfig::parse(r#"[{"vip":"","dport":8481,"backend_host":"h","backend_port":1}]"#, 18081)
                .unwrap_err(),
            "GATEWAY_TARGETS[0].vip ausente ou vazio"
        );
        assert_eq!(
            GatewayConfig::parse(r#"[{"vip":"10.99.0.100","dport":"x","backend_host":"h","backend_port":1}]"#, 18081)
                .unwrap_err(),
            "GATEWAY_TARGETS[0].dport nao e inteiro"
        );
        assert_eq!(
            GatewayConfig::parse(r#"[{"vip":"10.99.0.100","dport":0,"backend_host":"h","backend_port":1}]"#, 18081)
                .unwrap_err(),
            "GATEWAY_TARGETS[0].dport fora de 1..65535"
        );
        assert_eq!(
            GatewayConfig::parse(r#"[{"vip":"10.99.0.100","dport":8481,"backend_host":"","backend_port":1}]"#, 18081)
                .unwrap_err(),
            "GATEWAY_TARGETS[0].backend_host ausente ou vazio"
        );
    }

    #[test]
    fn render_gera_tproxy_por_vip_e_dnat_por_item() {
        let cfg = GatewayConfig::parse(
            r#"[{"vip":"10.99.0.100","dport":8481,"backend_host":"172.23.0.9","backend_port":8481},{"vip":"10.99.0.100","dport":9091,"backend_host":"172.23.0.7","backend_port":9091}]"#,
            18081,
        )
        .unwrap();
        let nft = render_nftables(&cfg);
        assert!(nft.contains("ip daddr 10.99.0.100 tcp dport 8481 counter tproxy to :18081"));
        assert!(nft.contains("dnat to 172.23.0.9:8481"));
        assert!(nft.contains("ct state invalid counter drop"));
        // Um drop por VIP (nao um por dport) e um DNAT por item.
        assert_eq!(nft.matches("ct state invalid counter drop").count(), 1);
        assert_eq!(nft.matches("dnat to 172.23.0.9:8481").count(), 1);
        assert_eq!(nft.matches("dnat to 172.23.0.7:9091").count(), 1);
        assert!(!nft.contains("@@GATEWAY_"));
    }
}
