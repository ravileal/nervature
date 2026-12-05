use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use crate::models::{ActivityPause, ActivitySchedule};

/// Table declarativa of routes of the `POST /ingest`, lida the vez in the boot.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EventsConfig {
    #[serde(default)]
    pub producers: BTreeMap<String, Producer>,
    #[serde(default)]
    pub default_topic: Option<String>,
    /// Topics + subscribers (secao `topics`): the hub reconcilia isso in the boot.
    /// Empty = modo antigo, without provisioning.
    #[serde(default)]
    pub topics: BTreeMap<String, TopicConfig>,
    /// Scheduled activities (secção `activities`): reconciled in the boot like the topics.
    ///
    /// `#[serde(default)]` keeps every file written before this section existed valid — absent
    /// means "no scheduling declared", which is exactly today's behaviour.
    #[serde(default)]
    pub activities: Vec<ActivityConfig>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Producer {
    /// JSON Pointer in the body that decide the route (ex.: `/eventType`).
    pub selector: String,
    /// value of the selector -> list of topics.
    #[serde(default)]
    pub routes: BTreeMap<String, Vec<String>>,
    /// name of the campo of output -> JSON Pointer in the body of input.
    #[serde(default)]
    pub fields: BTreeMap<String, String>,
}

/// Um topic of the secao `topics`: the that the hub creates in the boot.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct TopicConfig {
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub subscribers: Vec<SubscriberConfig>,
}

/// Um subscriber declarado in the file. Os fields opcionais caem in the MESMO default of_the
/// `NewSubscriberRequest` (ver `db::subscribers::create_subscriber`), senao the reconcile
/// acusaria divergencia falsa in every boot.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SubscriberConfig {
    pub name: String,
    #[serde(default = "default_kind")]
    pub kind: String,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub secret: Option<String>,
    #[serde(default)]
    pub max_attempts: Option<i64>,
    #[serde(default)]
    pub backoff_ms: Option<i64>,
    #[serde(default)]
    pub timeout_ms: Option<i64>,
    /// Ferramenta de output do stdout do command (`stream`); legado — prefira `outputs`.
    #[serde(default)]
    pub output_kind: Option<String>,
    #[serde(default)]
    pub output_topic: Option<String>,
    /// Destinos declarados do stdout: `[{"kind":"event"|"stream","topic":"..."}]`.
    ///
    /// Declarar junto do par legado acima é ambíguo e recusa o boot.
    #[serde(default)]
    pub outputs: Option<Vec<crate::outputs::OutputSink>>,
    /// Gives the executor container the Docker socket (rw) and the stack dir (ro at `/stack`).
    #[serde(default)]
    pub docker: bool,
}

fn default_kind() -> String {
    String::from("webhook")
}

/// Uma activity declarada na secção `activities` do arquivo de topologia (§2.7).
///
/// It mirrors the create format (`NewActivityRequest`, §2.3) with one difference: `slug` is
/// **required**. The file names the activity it manages — deriving it from `name` on every boot
/// would collide with the row created by the previous boot and produce `name-2`, `name-3`, …
///
/// The optional fields behave like `PATCH`: absent means "do not touch what the bank has", which
/// is what keeps a second boot from rewriting every activity. `payload`, `headers`, `tags` and
/// `pauses` only count as a divergence when the file actually declares them.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ActivityConfig {
    /// `^[a-z0-9][a-z0-9-]{0,63}$`. Identidade estável: the reconcile casa por aqui.
    pub slug: String,
    pub name: String,
    pub topic: String,
    pub schedule: ActivitySchedule,
    #[serde(default)]
    pub description: Option<String>,
    /// `publish_event` when absent (the only action the scheduler implements today).
    #[serde(default)]
    pub action: Option<String>,
    #[serde(default)]
    pub payload: Option<Value>,
    #[serde(default)]
    pub headers: Option<Value>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
    #[serde(default)]
    pub pauses: Option<Vec<ActivityPause>>,
    #[serde(default)]
    pub starts_at: Option<String>,
    #[serde(default)]
    pub ends_at: Option<String>,
    #[serde(default)]
    pub max_runs: Option<i64>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ErrorRotas {
    SemProdutores,
    ProdutorDesconhecido(String),
    ProdutorAmbiguo,
    SemTopicoPadrao,
}

/// Outcome of the resolution: the topics, the origem and the payload already mapeado.
#[derive(Debug, PartialEq)]
pub struct Resolution {
    pub source: String,
    pub topics: Vec<String>,
    pub payload: Value,
}

impl EventsConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("lendo table of routes in {}", path.display()))?;
        let config: EventsConfig = serde_json::from_str(&raw)
            .with_context(|| format!("interpretando table of routes in {}", path.display()))?;
        Ok(config)
    }

    pub fn resolver(&self, origem: Option<&str>, body: &Value) -> Result<Resolution, ErrorRotas> {
        let (source, producer) = self.escolher_producer(origem)?;

        let key = body
            .pointer(&producer.selector)
            .and_then(key_do_selector);

        let topics = match key.as_deref().and_then(|k| producer.routes.get(k)) {
            Some(list) if !list.is_empty() => list.clone(),
            _ => {
                let default = self
                    .default_topic
                    .as_deref()
                    .map(str::trim)
                    .unwrap_or_default();
                if default.is_empty() {
                    return Err(ErrorRotas::SemTopicoPadrao);
                }
                vec![default.to_string()]
            }
        };

        let mut payload = Map::new();
        payload.insert("source".to_string(), json!(source));
        for (campo, ponteiro) in &producer.fields {
            let value = body
                .pointer(ponteiro)
                .cloned()
                .unwrap_or_else(|| Value::String(String::new()));
            payload.insert(campo.clone(), value);
        }
        payload.insert("raw".to_string(), body.clone());

        Ok(Resolution {
            source,
            topics,
            payload: Value::Object(payload),
        })
    }

    /// Recusa the subida when the file cita topic that not exists in the secao `topics`.
    ///
    /// O producer and fire-and-forget: publicar in topic not_found returns 404 and the event
    /// if perde. Melhor not subir of the that subir cego (foi like this that the event `Rename` if
    /// perdia before of the topic `file.renamed` existir).
    pub fn validate(&self) -> Result<(), String> {
        if self.topics.is_empty() {
            return Ok(());
        }
        let mut faltando: BTreeSet<&str> = BTreeSet::new();
        for producer in self.producers.values() {
            for topics in producer.routes.values() {
                for topic in topics {
                    if !self.topics.contains_key(topic) {
                        faltando.insert(topic);
                    }
                }
            }
        }
        // Atividade apontando para topico que nao existe agenda um slot que morre em
        // `topic_not_found` a cada tick — sem erro no boot e sem event entregue. Melhor recusar.
        for activity in &self.activities {
            if !self.topics.contains_key(&activity.topic) {
                faltando.insert(&activity.topic);
            }
        }
        if let Some(default) = self
            .default_topic
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if !self.topics.contains_key(default) {
                faltando.insert(default);
            }
        }
        if faltando.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "topics citados in the routes but ausentes of secao `topics`: {}",
                faltando.into_iter().collect::<Vec<_>>().join(", ")
            ))
        }
    }

    fn escolher_producer(&self, origem: Option<&str>) -> Result<(String, &Producer), ErrorRotas> {
        if let Some(origem) = origem.map(str::trim).filter(|s| !s.is_empty()) {
            let producer = self
                .producers
                .get(origem)
                .ok_or_else(|| ErrorRotas::ProdutorDesconhecido(origem.to_string()))?;
            return Ok((origem.to_string(), producer));
        }

        match self.producers.len() {
            0 => Err(ErrorRotas::SemProdutores),
            1 => {
                let (name, producer) = self.producers.iter().next().expect("a producer");
                Ok((name.clone(), producer))
            }
            _ => Err(ErrorRotas::ProdutorAmbiguo),
        }
    }
}

/// Converte the value apontado by the selector numa key of route.
fn key_do_selector(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Null => None,
        outro => serde_json::to_string(outro).ok(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXEMPLO: &str = r#"{
      "producers": {
        "sonarr": {
          "selector": "/eventType",
          "routes": {
            "Download":          ["media.imported"],
            "Grab":              ["episode.grabbed"],
            "SeriesAdd":         ["media.added"],
            "SeriesDelete":      ["series.removed", "cleanup"],
            "EpisodeFileDelete": ["file.removed"],
            "Rename":            ["file.renamed"]
          },
          "fields": {
            "event":      "/eventType",
            "title":      "/series/title",
            "series_id":   "/series/id",
            "path":     "/episodeFile/path",
            "season":   "/episodes/0/seasonNumber",
            "episodes":   "/episodes/0/episodeNumber",
            "download_id": "/downloadId"
          }
        }
      },
      "default_topic": "not.classified"
    }"#;

    fn config() -> EventsConfig {
        serde_json::from_str(EXEMPLO).expect("config of exemplo")
    }

    fn payload_download() -> Value {
        json!({
            "eventType": "Download",
            "series": {"id": 42, "title": "Test Hub", "tvdbId": 12345},
            "episodes": [{"seasonNumber": 1, "episodeNumber": 3}],
            "episodeFile": {"path": "/animes/Test Hub/S01And03.mkv"},
            "downloadId": "ABC123"
        })
    }

    const EXEMPLO_TOPICOS: &str = r#"{
      "topics": {
        "media.imported": {"description": "Imported", "subscribers": [
          {"name": "ptbr-subs", "kind": "webhook", "url": "http://ptbr-subs:8080/events"}]},
        "episode.grabbed": {"subscribers": []},
        "media.added": {"subscribers": []},
        "series.removed": {"subscribers": []},
        "file.removed": {"subscribers": []},
        "file.renamed": {"subscribers": []},
        "not.classified": {"subscribers": []}
      },
      "producers": {
        "sonarr": {
          "selector": "/eventType",
          "routes": {
            "Download": ["media.imported"],
            "Grab": ["episode.grabbed"],
            "SeriesAdd": ["media.added"],
            "SeriesDelete": ["series.removed"],
            "EpisodeFileDelete": ["file.removed"],
            "Rename": ["file.renamed"]
          },
          "fields": {}
        }
      },
      "default_topic": "not.classified"
    }"#;

    #[test]
    fn validar_aprova_when_todo_topic_citado_exists() {
        let c: EventsConfig = serde_json::from_str(EXEMPLO_TOPICOS).expect("config");
        assert!(c.validate().is_ok());
    }

    #[test]
    fn validar_recusa_topic_citado_in_the_routes_e_missing() {
        let mut c: EventsConfig = serde_json::from_str(EXEMPLO_TOPICOS).expect("config");
        c.topics.remove("file.renamed");
        let error = c.validate().expect_err("deveria recusar");
        assert!(error.contains("file.renamed"), "mensagem: {error}");
    }

    #[test]
    fn validar_recusa_default_topic_missing() {
        let mut c: EventsConfig = serde_json::from_str(EXEMPLO_TOPICOS).expect("config");
        c.topics.remove("not.classified");
        assert!(c.validate().is_err());
    }

    #[test]
    fn validar_recusa_atividade_apontando_para_topic_ausente() {
        let mut c: EventsConfig = serde_json::from_str(EXEMPLO_TOPICOS).expect("config");
        c.activities.push(ActivityConfig {
            slug: "tick".to_string(),
            name: "Tick".to_string(),
            topic: "nao.declarado".to_string(),
            schedule: crate::models::ActivitySchedule {
                kind: "interval".to_string(),
                interval_minutes: Some(1),
                interval_seconds: None,
                at_time: None,
                weekday: None,
                day_of_month: None,
                once_at: None,
            },
            description: None,
            action: None,
            payload: None,
            headers: None,
            tags: None,
            pauses: None,
            starts_at: None,
            ends_at: None,
            max_runs: None,
        });
        let error = c.validate().expect_err("deveria recusar");
        assert!(error.contains("nao.declarado"), "mensagem: {error}");

        // com o topico declarado a mesma atividade passa
        c.topics.insert(
            "nao.declarado".to_string(),
            TopicConfig::default(),
        );
        assert!(c.validate().is_ok());
    }

    #[test]
    fn validar_ignora_file_sem_secao_topics() {
        let c: EventsConfig = serde_json::from_str(EXEMPLO).expect("config");
        assert!(c.validate().is_ok());
    }

    #[test]
    fn selector_por_json_pointer_decide_a_route() {
        let r = config().resolver(None, &payload_download()).expect("resolve");
        assert_eq!(r.source, "sonarr");
        assert_eq!(r.topics, vec!["media.imported"]);
    }

    #[test]
    fn fields_usam_json_pointer_e_missing_vira_string_vazia() {
        let r = config().resolver(None, &payload_download()).expect("resolve");
        assert_eq!(r.payload["event"], json!("Download"));
        assert_eq!(r.payload["title"], json!("Test Hub"));
        assert_eq!(r.payload["series_id"], json!(42));
        assert_eq!(r.payload["season"], json!(1));
        assert_eq!(r.payload["episodes"], json!(3));
        assert_eq!(r.payload["path"], json!("/animes/Test Hub/S01And03.mkv"));
        assert_eq!(r.payload["download_id"], json!("ABC123"));
        assert_eq!(r.payload["source"], json!("sonarr"));
        assert_eq!(r.payload["raw"], payload_download());

        // SeriesAdd not tem episodeFile/episodes/downloadId: tudo vira "".
        let add = json!({
            "eventType": "SeriesAdd",
            "series": {"id": 42, "title": "Test Hub", "tvdbId": 12345}
        });
        let r = config().resolver(None, &add).expect("resolve");
        assert_eq!(r.topics, vec!["media.added"]);
        assert_eq!(r.payload["path"], json!(""));
        assert_eq!(r.payload["season"], json!(""));
        assert_eq!(r.payload["download_id"], json!(""));
    }

    #[test]
    fn uma_route_vira_n_topics() {
        let r = config().resolver(None, &json!({"eventType": "SeriesDelete"})).expect("resolve");
        assert_eq!(r.topics, vec!["series.removed", "cleanup"]);
    }

    #[test]
    fn nada_casou_cai_no_default_topic() {
        let r = config().resolver(None, &json!({"eventType": "Test"})).expect("resolve");
        assert_eq!(r.topics, vec!["not.classified"]);
    }

    #[test]
    fn default_topic_empty_e_error() {
        let mut c = config();
        c.default_topic = None;
        assert_eq!(
            c.resolver(None, &json!({"eventType": "Test"})),
            Err(ErrorRotas::SemTopicoPadrao)
        );
    }

    #[test]
    fn origem_escolhe_o_producer() {
        let c = config();
        assert_eq!(
            c.resolver(Some("nope"), &json!({})),
            Err(ErrorRotas::ProdutorDesconhecido("nope".to_string()))
        );
        let r = c.resolver(Some("sonarr"), &json!({"eventType": "Grab"})).expect("resolve");
        assert_eq!(r.source, "sonarr");
        assert_eq!(r.topics, vec!["episode.grabbed"]);
    }

    #[test]
    fn sem_producers_e_ambiguous() {
        let empty: EventsConfig = serde_json::from_str(r#"{"producers":{},"default_topic":"x"}"#).unwrap();
        assert_eq!(empty.resolver(None, &json!({})), Err(ErrorRotas::SemProdutores));

        let two: EventsConfig = serde_json::from_str(
            r#"{"producers":{"a":{"selector":"/e"},"b":{"selector":"/e"}},"default_topic":"x"}"#,
        )
        .unwrap();
        assert_eq!(two.resolver(None, &json!({})), Err(ErrorRotas::ProdutorAmbiguo));
    }
}
