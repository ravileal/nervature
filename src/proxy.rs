//! E4 — proxy transparente: a CONFIG (arquivo proprio, separado do events.json).
//!
//! Decisao do usuario: escopo = **tudo que nao sai da rede**; log = **metadados**; **sempre
//! ligado**; e a tabela de rotas mora em **arquivo separado** do `events.json` (rotear evento
//! e' uma coisa, interceptar trafego e' outra, e mudam por razoes diferentes).
//!
//! Como "tudo que nao sai da rede" e uma regra negativa, a config tem que declarar o que
//! **fica de fora** (o `bypass`). Sem isso o item 1 vira loop ou vira saida de rede:
//!
//! - `bypass.self`: o proprio hub (senao ele proxia a si mesmo)
//! - `bypass.ingress`: o nginx, que ja e' o ingress e termina TLS na borda
//! - `bypass.egress`: destinos fora da rede (internet) — o usuario excluiu de proposito
//! - `bypass.services`: nomes que nunca devem ser interceptados
//!
//! A resolucao do destino e' por NOME DE SERVICO (igual a stack ja' usa: `sonarr:8989`,
//! `vpn:9091`). O proxy nao adivinha IP: ele encaminha para o nome declarado no
//! `destinations`, e o DNS interno do Docker resolve.

use anyhow::{anyhow, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct ProxyConfig {
    /// Porta em que o proxy escuta (o hub sobe isto junto do :8095).
    #[serde(default = "porta_padrao")]
    pub listen_port: u16,

    /// O que NUNCA e' interceptado. A regra e' "tudo que nao sai da rede, MENOS isto".
    #[serde(default)]
    pub bypass: Bypass,

    /// Servicos conhecidos: nome logico -> `host:porta` real. E' o mapa que permite o
    /// log dizer "de onde veio e para onde VAI" (destino real, nao o nome do proxy).
    #[serde(default)]
    pub destinations: BTreeMap<String, String>,

    /// Portas que o proxy escuta, uma por destino: `porta -> nome do destino`.
    /// E' o que permite o cliente pedir `proxy:9090` e o proxy saber que aquilo e' o `vpn`.
    /// Sem isto, o `Host` que chega e' o endereco do proxy e nao ha' como saber o alvo.
    ///
    /// ATENCAO: a chave e' String, nao u16. JSON so' tem chave string, e o `serde_json` NAO
    /// converte string->inteiro em chave de mapa por padrao: com `BTreeMap<u16, _>` o mapa
    /// vinha VAZIO em silencio (bug encontrado no E2E — o proxy dizia "fora do escopo" com a
    /// config aparentemente correta). A conversao e' feita no `destino_por_porta`.
    #[serde(default)]
    pub ports: BTreeMap<String, String>,

    /// E13 etapa 1 — rotas que NAO entram no log, por (destino, caminho).
    ///
    /// O `bypass` acima decide por HOST/PORTA (o que nao se intercepta de jeito nenhum). Isto
    /// aqui e' mais fino: a request **e' encaminhada normalmente** (o fluxo nao muda), mas o
    /// **registro e' omitido** — porque e' ruido que nao agrega ao trace e so' infla o banco.
    ///
    /// Os dois candidatos medidos no trafego real (1.000 transacoes):
    ///   - `/transmission/rpc`: 341 requests, 207 KB de request + 419 KB de response. E' o
    ///     polling do RPC do torrent; a informacao util (hash) e' extraida na etapa 3, mas o
    ///     corpo inteiro nao precisa ser logado — e uma unica chamada carrega 44 KB de magnet
    ///     COM CREDENCIAL DE TRACKER.
    ///   - `/api/v3/qualityProfile`: config estatica do Sonarr, nunca muda depois de criada.
    ///
    /// Diferente de `bypass`: aqui a request **acontece**. So' nao vira linha no log.
    #[serde(default)]
    pub ignore_paths: Vec<RegraIgnorar>,
}

/// Uma regra de "nao registrar": casa por destino e/ou prefixo de caminho.
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct RegraIgnorar {
    /// Nome logico do destino (chave de `destinations`). Vazio = qualquer destino.
    #[serde(default)]
    pub destination: String,
    /// Prefixo do caminho (sem query). Ex.: `/transmission/rpc`. Vazio = qualquer caminho.
    #[serde(default)]
    pub path_prefix: String,
    /// Por que esta' ignorando (fica na doc e no log de boot, para nao virar misterio).
    #[serde(default)]
    pub motivo: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct Bypass {
    /// O proprio proxy/hub.
    #[serde(default = "self_padrao")]
    pub self_names: Vec<String>,
    /// O ingress (nginx) — ja' e' o ponto de entrada, nao passa pelo proxy.
    #[serde(default = "ingress_padrao")]
    pub ingress: Vec<String>,
    /// Destinos fora da rede. O usuario excluiu explicitamente do escopo.
    #[serde(default)]
    pub egress: Vec<String>,
    /// Servicos que ficam de fora por decisao.
    #[serde(default)]
    pub services: Vec<String>,
}

fn porta_padrao() -> u16 {
    8096
}
fn self_padrao() -> Vec<String> {
    vec!["bus".into(), "localhost".into(), "127.0.0.1".into()]
}
fn ingress_padrao() -> Vec<String> {
    vec!["nginx".into()]
}

impl ProxyConfig {
    pub fn carregar(caminho: &Path) -> Result<Self> {
        let texto = std::fs::read_to_string(caminho)
            .with_context(|| format!("lendo a config do proxy: {}", caminho.display()))?;
        let config: ProxyConfig = serde_json::from_str(&texto)
            .with_context(|| format!("parseando a config do proxy: {}", caminho.display()))?;
        config.validar()?;
        Ok(config)
    }

    /// Valida na subida: porta valida e destinos bem formados. Recusar subir com config
    /// quebrada e' o padrao do hub (`routes.validate()` faz o mesmo pro `/ingest`).
    pub fn validar(&self) -> Result<()> {
        if self.listen_port == 0 {
            return Err(anyhow!("listen_port nao pode ser 0"));
        }
        for (nome, alvo) in &self.destinations {
            if !alvo.contains(':') {
                return Err(anyhow!(
                    "destino '{nome}' -> '{alvo}': esperado host:porta (ex.: sonarr:8989)"
                ));
            }
            let porta = alvo.rsplit(':').next().unwrap_or("");
            porta
                .parse::<u16>()
                .map_err(|_| anyhow!("destino '{nome}' -> '{alvo}': porta invalida"))?;
        }
        Ok(())
    }

    /// Decide se um destino deve ser interceptado. Implementa "tudo que nao sai da rede,
    /// menos o bypass" — e e' aqui que o item 1 do escopo fica explicito em codigo.
    pub fn deve_interceptar(&self, host: &str) -> bool {
        let h = host.split(':').next().unwrap_or(host).to_lowercase();

        let em = |lista: &Vec<String>| lista.iter().any(|x| x.to_lowercase() == h);

        if em(&self.bypass.self_names) {
            return false; // loop consigo mesmo
        }
        if em(&self.bypass.ingress) {
            return false; // o nginx ja' e' o ingress
        }
        if em(&self.bypass.services) {
            return false; // exclusao por decisao
        }
        if em(&self.bypass.egress) {
            return false; // sai da rede: fora do escopo (decisao do usuario)
        }
        true
    }

    /// O destino real por tras de um nome (para o log dizer o alvo verdadeiro).
    pub fn destino_real(&self, host: &str) -> String {
        let h = host.split(':').next().unwrap_or(host).to_lowercase();
        self.destinations
            .get(&h)
            .cloned()
            .unwrap_or_else(|| host.to_string())
    }

    /// O nome que chega e' o do PROPRIO proxy? (entao o alvo vem do mapa `ports`).
    pub fn e_proprio(&self, host: &str) -> bool {
        let h = host.split(':').next().unwrap_or(host).to_lowercase();
        self.bypass
            .self_names
            .iter()
            .any(|x| x.to_lowercase() == h)
    }

    /// Traduz a PORTA local em que a requisicao chegou para o destino declarado.
    /// E' o que faz `proxy:9090` significar `vpn:9091`.
    pub fn destino_por_porta(&self, porta: u16) -> Option<String> {
        self.ports
            .get(&porta.to_string())
            .and_then(|nome| self.destinations.get(nome).cloned())
    }

    /// As portas que o proxy deve escutar: a `listen_port` mais todas as do mapa `ports`.
    pub fn portas(&self) -> Vec<u16> {
        let mut p: Vec<u16> = vec![self.listen_port];
        for k in self.ports.keys() {
            if let Ok(n) = k.parse::<u16>() {
                if !p.contains(&n) {
                    p.push(n);
                }
            }
        }
        p
    }

    /// E13 etapa 1 — esta' requisicao deve ser REGISTRADA?
    ///
    /// Nao confundir com `deve_interceptar`: aqui a request **e' encaminhada de qualquer jeito**
    /// (o fluxo entre servicos nao muda). Isto so' decide se ela vira **linha no log**.
    ///
    /// A comparacao usa o destino RESOLVIDO (o nome logico do alvo, ex.: `vpn`) e o caminho
    /// **sem query** (senao `?apikey=` mudaria o match a cada request).
    pub fn deve_registrar(&self, destino: &str, caminho: &str) -> bool {
        let alvo = destino.split(':').next().unwrap_or(destino).to_lowercase();
        let rota = caminho.split('?').next().unwrap_or(caminho);

        for regra in &self.ignore_paths {
            let casa_destino = regra.destination.is_empty()
                || regra.destination.to_lowercase() == alvo;
            let casa_rota = regra.path_prefix.is_empty()
                || rota.starts_with(regra.path_prefix.as_str());
            if casa_destino && casa_rota {
                return false;
            }
        }
        true
    }
}
