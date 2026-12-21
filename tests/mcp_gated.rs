//! P2 gated actions: default-deny matrix, per-action plans and validation.
//! Every refusal path asserts the negative (zero transport calls) as well as
//! the explicit error; the allowed path asserts exactly one call with the
//! exact method/path/body from the hub route table.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use nervature::mcp_gated::{
    execute, plan, GateError, GateFuture, GatePolicy, GateTransport, GatedAction, GatedCall,
    GatedOutcome, PlannedRequest, TransportResponse,
};
use serde_json::{json, Value};

#[derive(Clone)]
struct FakeTransport {
    calls: Arc<Mutex<Vec<PlannedRequest>>>,
    respond: Result<TransportResponse, String>,
}

impl FakeTransport {
    fn ok() -> Self {
        Self {
            calls: Arc::new(Mutex::new(Vec::new())),
            respond: Ok(TransportResponse {
                status: 202,
                body: json!({ "run_id": 42 }),
            }),
        }
    }

    fn with(respond: Result<TransportResponse, String>) -> Self {
        Self {
            calls: Arc::new(Mutex::new(Vec::new())),
            respond,
        }
    }

    fn recorded(&self) -> Vec<PlannedRequest> {
        self.calls.lock().expect("calls lock").clone()
    }
}

impl GateTransport for FakeTransport {
    fn send<'a>(&'a self, request: &'a PlannedRequest) -> GateFuture<'a> {
        let fut: Pin<Box<dyn Future<Output = Result<TransportResponse, String>> + Send + 'a>> =
            Box::pin(async move {
                self.calls.lock().expect("calls lock").push(request.clone());
                self.respond.clone()
            });
        fut
    }
}

fn policy(enabled: bool) -> GatePolicy {
    GatePolicy::new(enabled)
}

fn trigger() -> GatedAction {
    GatedAction::PipelineTrigger {
        slug: "setup-apply".to_string(),
        input: json!({ "ref": "main" }),
    }
}

fn call(action: GatedAction, confirm: bool, dry_run: bool) -> GatedCall {
    GatedCall {
        action,
        confirm,
        dry_run,
    }
}

#[test]
fn env_so_liga_com_1_exato() {
    assert!(GatePolicy::from_env_value(Some("1")).write_actions_enabled);
    for off in [
        None,
        Some(""),
        Some("0"),
        Some("true"),
        Some(" 1"),
        Some("1 "),
    ] {
        assert!(
            !GatePolicy::from_env_value(off).write_actions_enabled,
            "valor {off:?} nao pode ligar o gate"
        );
    }
}

#[test]
fn plano_por_acao_bate_com_a_tabela_do_hub() {
    let cases: Vec<(GatedAction, &str, &str, &str, Value)> = vec![
        (
            trigger(),
            "pipeline.trigger",
            "POST",
            "/pipelines/setup-apply/run",
            json!({ "ref": "main" }),
        ),
        (
            GatedAction::PipelineDeploy {
                slug: "deploy-app".to_string(),
                input: Value::Null,
            },
            "pipeline.deploy",
            "POST",
            "/pipelines/deploy-app/run",
            json!({}),
        ),
        (
            GatedAction::PipelineApprove { run_id: 7 },
            "pipeline.approve",
            "POST",
            "/pipeline-runs/7/approve",
            json!({}),
        ),
        (
            GatedAction::PipelineReject { run_id: 9 },
            "pipeline.reject",
            "POST",
            "/pipeline-runs/9/reject",
            json!({}),
        ),
        (
            GatedAction::ConfigApply {
                namespace: "media".to_string(),
                config: "topics: []".to_string(),
                prune: true,
            },
            "config.apply",
            "POST",
            "/config/apply",
            json!({"namespace": "media", "config": "topics: []", "dry_run": false, "prune": true}),
        ),
        (
            GatedAction::ConfigPlan {
                namespace: "media".to_string(),
                config: "topics: []".to_string(),
            },
            "config.plan",
            "POST",
            "/config/plan",
            json!({"namespace": "media", "config": "topics: []"}),
        ),
        (
            GatedAction::ConfigRollback {
                namespace: "media".to_string(),
            },
            "config.rollback",
            "POST",
            "/config/rollback",
            json!({"namespace": "media"}),
        ),
        (
            GatedAction::ConfigSyncGithub {
                payload: json!({ "ref": "main" }),
            },
            "config.sync_github",
            "POST",
            "/config/sync/github",
            json!({ "ref": "main" }),
        ),
        (
            GatedAction::ExecutorRun {
                command: "pipeline-capture".to_string(),
                event: json!({ "id": 1 }),
                timeout_ms: Some(5000),
            },
            "executor.run",
            "POST",
            "/run",
            json!({"command": "pipeline-capture", "event": {"id": 1}, "timeout_ms": 5000}),
        ),
        (
            GatedAction::NginxApply { peer: None },
            "docker.nginx_apply",
            "POST",
            "/nginx/apply",
            json!({}),
        ),
        (
            GatedAction::NginxApply {
                peer: Some("edge".to_string()),
            },
            "docker.nginx_apply",
            "POST",
            "/nginx/apply",
            json!({"peer": "edge"}),
        ),
    ];

    for (action, name, method, path, body) in cases {
        let planned = plan(&action).unwrap_or_else(|e| panic!("{name} deveria planejar: {e}"));
        assert_eq!(planned.action, name, "nome da acao");
        assert_eq!(planned.method, method, "metodo de {name}");
        assert_eq!(planned.path, path, "path de {name}");
        assert_eq!(planned.body, body, "body de {name}");
    }
}

#[tokio::test]
async fn gate_sem_env_recusa_sem_enviar() {
    // ANTES: o plano existe e e valido.
    let planned = plan(&trigger()).expect("plano valido");
    assert_eq!(planned.path, "/pipelines/setup-apply/run");
    let fake = FakeTransport::ok();

    let result = execute(&policy(false), &fake, call(trigger(), true, false)).await;

    // DURANTE/DEPOIS: recusa explicita e nenhuma requisicao saiu.
    match result {
        Err(GateError::WriteActionsDisabled) => {}
        other => panic!("esperava WriteActionsDisabled, veio {other:?}"),
    }
    assert_eq!(fake.recorded().len(), 0, "transport nao pode ser chamado");
}

#[tokio::test]
async fn gate_sem_confirm_recusa_sem_enviar() {
    let fake = FakeTransport::ok();

    let result = execute(&policy(true), &fake, call(trigger(), false, false)).await;

    match result {
        Err(GateError::ConfirmRequired) => {}
        other => panic!("esperava ConfirmRequired, veio {other:?}"),
    }
    assert_eq!(fake.recorded().len(), 0, "transport nao pode ser chamado");
}

#[tokio::test]
async fn gate_com_env_e_confirm_executa_uma_vez() {
    let fake = FakeTransport::ok();

    let result = execute(&policy(true), &fake, call(trigger(), true, false)).await;

    match result {
        Ok(GatedOutcome::Executed { status, body, .. }) => {
            assert_eq!(status, 202);
            assert_eq!(body, json!({ "run_id": 42 }));
        }
        other => panic!("esperava Executed, veio {other:?}"),
    }
    let recorded = fake.recorded();
    assert_eq!(recorded.len(), 1, "exatamente um envio");
    assert_eq!(recorded[0].action, "pipeline.trigger");
    assert_eq!(recorded[0].method, "POST");
    assert_eq!(recorded[0].path, "/pipelines/setup-apply/run");
    assert_eq!(recorded[0].body, json!({ "ref": "main" }));
}

#[tokio::test]
async fn dry_run_retorna_plano_e_nao_envia_mesmo_liberado() {
    let fake = FakeTransport::ok();

    let result = execute(&policy(true), &fake, call(trigger(), true, true)).await;

    match result {
        Ok(GatedOutcome::DryRun(planned)) => {
            assert_eq!(planned.action, "pipeline.trigger");
            assert_eq!(planned.path, "/pipelines/setup-apply/run");
            assert_eq!(planned.body, json!({ "ref": "main" }));
        }
        other => panic!("esperava DryRun, veio {other:?}"),
    }
    assert_eq!(fake.recorded().len(), 0, "dry-run nunca envia");
}

#[tokio::test]
async fn validacao_rejeita_antes_de_qualquer_envio() {
    let invalid: Vec<GatedAction> = vec![
        GatedAction::PipelineTrigger {
            slug: "../etc".to_string(),
            input: json!({}),
        },
        GatedAction::PipelineTrigger {
            slug: "Upper".to_string(),
            input: json!({}),
        },
        GatedAction::PipelineTrigger {
            slug: String::new(),
            input: json!({}),
        },
        GatedAction::PipelineTrigger {
            slug: "a b".to_string(),
            input: json!({}),
        },
        GatedAction::PipelineTrigger {
            slug: "a".repeat(65),
            input: json!({}),
        },
        GatedAction::PipelineTrigger {
            slug: "ok-slug".to_string(),
            input: json!([1, 2]),
        },
        GatedAction::PipelineApprove { run_id: 0 },
        GatedAction::PipelineReject { run_id: 0 },
        GatedAction::ConfigApply {
            namespace: "  ".to_string(),
            config: "topics: []".to_string(),
            prune: false,
        },
        GatedAction::ConfigPlan {
            namespace: "media".to_string(),
            config: String::new(),
        },
        GatedAction::ExecutorRun {
            command: String::new(),
            event: json!({}),
            timeout_ms: None,
        },
        GatedAction::ExecutorRun {
            command: "/".to_string(),
            event: json!({}),
            timeout_ms: None,
        },
        GatedAction::ExecutorRun {
            command: "rm -rf /".to_string(),
            event: json!({}),
            timeout_ms: None,
        },
        GatedAction::ExecutorRun {
            command: "ok-cmd".to_string(),
            event: json!("nao-objeto"),
            timeout_ms: None,
        },
        GatedAction::ExecutorRun {
            command: "ok-cmd".to_string(),
            event: json!({}),
            timeout_ms: Some(0),
        },
    ];

    for action in invalid {
        let fake = FakeTransport::ok();
        let result = execute(&policy(true), &fake, call(action.clone(), true, false)).await;
        match result {
            Err(GateError::InvalidArgument(_)) => {}
            other => panic!("{action:?}: esperava InvalidArgument, veio {other:?}"),
        }
        assert_eq!(
            fake.recorded().len(),
            0,
            "{action:?} nao pode gerar requisicao"
        );
    }
}

#[tokio::test]
async fn hub_rejeita_vira_erro_com_status_preservado() {
    let fake = FakeTransport::with(Ok(TransportResponse {
        status: 404,
        body: json!({ "error": "pipeline_not_found" }),
    }));

    let result = execute(&policy(true), &fake, call(trigger(), true, false)).await;

    match result {
        Err(GateError::HubRejected { status, body }) => {
            assert_eq!(status, 404);
            assert_eq!(body, json!({ "error": "pipeline_not_found" }));
        }
        other => panic!("esperava HubRejected, veio {other:?}"),
    }
    assert_eq!(fake.recorded().len(), 1);
}

#[tokio::test]
async fn falha_de_transporte_vira_erro_explicito() {
    let fake = FakeTransport::with(Err("connection refused".to_string()));

    let result = execute(&policy(true), &fake, call(trigger(), true, false)).await;

    match result {
        Err(GateError::Transport(msg)) => assert!(msg.contains("connection refused")),
        other => panic!("esperava Transport, veio {other:?}"),
    }
    assert_eq!(fake.recorded().len(), 1);
}

// ---------------------------------------------------------------------------
// Lote escrita (spec/nerv-mcp-write-tools.md) — familia activities+deliveries
// ---------------------------------------------------------------------------

#[test]
fn plano_activities_deliveries_bate_com_o_hub() {
    let cases: Vec<(GatedAction, &str, &str, &str, Value)> = vec![
        (
            GatedAction::ActivityRun {
                activity: "sync-media".to_string(),
            },
            "activities.run",
            "POST",
            "/activities/sync-media/run",
            json!({}),
        ),
        (
            GatedAction::ActivityPause {
                activity: "42".to_string(),
            },
            "activities.pause",
            "POST",
            "/activities/42/pause",
            json!({}),
        ),
        (
            GatedAction::ActivityResume {
                activity: "sync-media".to_string(),
            },
            "activities.resume",
            "POST",
            "/activities/sync-media/resume",
            json!({}),
        ),
        (
            GatedAction::DeliveryRetry { delivery_id: 7 },
            "deliveries.retry",
            "POST",
            "/deliveries/7/retry",
            json!({}),
        ),
        (
            GatedAction::DeliveryRetryFailed {
                subscriber: Some("imob".to_string()),
                topic: Some("anime.torrent".to_string()),
                limite: Some(50),
            },
            "deliveries.retry_failed",
            "POST",
            "/deliveries/retry-falhas?confirmar=1&limite=50&subscriber=imob&topic=anime.torrent",
            json!({}),
        ),
        (
            GatedAction::DeliveryRetryFailed {
                subscriber: None,
                topic: None,
                limite: None,
            },
            "deliveries.retry_failed",
            "POST",
            "/deliveries/retry-falhas?confirmar=1&limite=100",
            json!({}),
        ),
    ];

    for (action, name, method, path, body) in cases {
        let planned = plan(&action).unwrap_or_else(|e| panic!("{name} deveria planejar: {e}"));
        assert_eq!(planned.action, name, "nome da acao");
        assert_eq!(planned.method, method, "metodo de {name}");
        assert_eq!(planned.path, path, "path de {name}");
        assert_eq!(planned.body, body, "body de {name}");
    }
}

#[tokio::test]
async fn validacao_activities_deliveries_rejeita_sem_envio() {
    let invalid: Vec<GatedAction> = vec![
        GatedAction::ActivityRun {
            activity: String::new(),
        },
        GatedAction::ActivityPause {
            activity: "a/b".to_string(),
        },
        GatedAction::ActivityResume {
            activity: "a b".to_string(),
        },
        GatedAction::ActivityRun {
            activity: "..".to_string(),
        },
        GatedAction::DeliveryRetry { delivery_id: 0 },
        GatedAction::DeliveryRetry { delivery_id: -3 },
        GatedAction::DeliveryRetryFailed {
            subscriber: Some("  ".to_string()),
            topic: None,
            limite: None,
        },
        GatedAction::DeliveryRetryFailed {
            subscriber: None,
            topic: None,
            limite: Some(0),
        },
    ];

    for action in invalid {
        let fake = FakeTransport::ok();
        let result = execute(&policy(true), &fake, call(action.clone(), true, false)).await;
        match result {
            Err(GateError::InvalidArgument(_)) => {}
            other => panic!("{action:?}: esperava InvalidArgument, veio {other:?}"),
        }
        assert_eq!(
            fake.recorded().len(),
            0,
            "{action:?} nao pode gerar requisicao"
        );
    }
}

#[tokio::test]
async fn activities_pause_gate_off_recusa_e_env_confirm_executa_uma_vez() {
    let pause = || GatedAction::ActivityPause {
        activity: "sync-media".to_string(),
    };

    // Sem env: recusa explicita, zero envios.
    let fake = FakeTransport::ok();
    let result = execute(&policy(false), &fake, call(pause(), true, false)).await;
    match result {
        Err(GateError::WriteActionsDisabled) => {}
        other => panic!("esperava WriteActionsDisabled, veio {other:?}"),
    }
    assert_eq!(fake.recorded().len(), 0);

    // Sem confirm: recusa explicita, zero envios.
    let fake = FakeTransport::ok();
    let result = execute(&policy(true), &fake, call(pause(), false, false)).await;
    match result {
        Err(GateError::ConfirmRequired) => {}
        other => panic!("esperava ConfirmRequired, veio {other:?}"),
    }
    assert_eq!(fake.recorded().len(), 0);

    // env+confirm: exatamente 1 envio no path exato.
    let fake = FakeTransport::ok();
    let result = execute(&policy(true), &fake, call(pause(), true, false)).await;
    match result {
        Ok(GatedOutcome::Executed { .. }) => {}
        other => panic!("esperava Executed, veio {other:?}"),
    }
    let recorded = fake.recorded();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].action, "activities.pause");
    assert_eq!(recorded[0].method, "POST");
    assert_eq!(recorded[0].path, "/activities/sync-media/pause");
    assert_eq!(recorded[0].body, json!({}));
}

// ---------------------------------------------------------------------------
// Lote escrita — familia eventos (spec/nerv-mcp-write-tools.md)
// ---------------------------------------------------------------------------

#[test]
fn plano_eventos_bate_com_o_hub() {
    let cases: Vec<(GatedAction, &str, &str, &str, Value)> = vec![
        (
            GatedAction::EventsPublish {
                payload: json!({ "id": 1 }),
                origem: Some("wiki".to_string()),
            },
            "events.publish",
            "POST",
            "/ingest?origem=wiki",
            json!({ "id": 1 }),
        ),
        (
            GatedAction::EventsPublish {
                payload: json!({ "id": 2 }),
                origem: None,
            },
            "events.publish",
            "POST",
            "/ingest",
            json!({ "id": 2 }),
        ),
        (
            GatedAction::GroupEventsPublish {
                topic: "anime.torrent".to_string(),
                payload: json!({ "hash": "abc" }),
            },
            "group.events.publish",
            "POST",
            "/group/events/anime.torrent",
            json!({ "hash": "abc" }),
        ),
    ];

    for (action, name, method, path, body) in cases {
        let planned = plan(&action).unwrap_or_else(|e| panic!("{name} deveria planejar: {e}"));
        assert_eq!(planned.action, name, "nome da acao");
        assert_eq!(planned.method, method, "metodo de {name}");
        assert_eq!(planned.path, path, "path de {name}");
        assert_eq!(planned.body, body, "body de {name}");
    }
}

#[tokio::test]
async fn validacao_eventos_rejeita_sem_envio() {
    let invalid: Vec<GatedAction> = vec![
        GatedAction::EventsPublish {
            payload: Value::Null,
            origem: None,
        },
        GatedAction::EventsPublish {
            payload: json!({}),
            origem: Some("  ".to_string()),
        },
        GatedAction::GroupEventsPublish {
            topic: String::new(),
            payload: json!({}),
        },
        GatedAction::GroupEventsPublish {
            topic: "a/b".to_string(),
            payload: json!({}),
        },
        GatedAction::GroupEventsPublish {
            topic: "anime.torrent".to_string(),
            payload: Value::Null,
        },
    ];

    for action in invalid {
        let fake = FakeTransport::ok();
        let result = execute(&policy(true), &fake, call(action.clone(), true, false)).await;
        match result {
            Err(GateError::InvalidArgument(_)) => {}
            other => panic!("{action:?}: esperava InvalidArgument, veio {other:?}"),
        }
        assert_eq!(
            fake.recorded().len(),
            0,
            "{action:?} nao pode gerar requisicao"
        );
    }
}

#[tokio::test]
async fn events_publish_dry_run_e_gate_off_nao_enviam() {
    let publish = || GatedAction::EventsPublish {
        payload: json!({ "id": 1 }),
        origem: None,
    };

    let fake = FakeTransport::ok();
    let result = execute(&policy(false), &fake, call(publish(), true, false)).await;
    match result {
        Err(GateError::WriteActionsDisabled) => {}
        other => panic!("esperava WriteActionsDisabled, veio {other:?}"),
    }
    assert_eq!(fake.recorded().len(), 0);

    let fake = FakeTransport::ok();
    let result = execute(&policy(true), &fake, call(publish(), true, true)).await;
    match result {
        Ok(GatedOutcome::DryRun(planned)) => {
            assert_eq!(planned.action, "events.publish");
            assert_eq!(planned.path, "/ingest");
        }
        other => panic!("esperava DryRun, veio {other:?}"),
    }
    assert_eq!(fake.recorded().len(), 0);

    // env+confirm: exatamente 1 envio ao /ingest.
    let fake = FakeTransport::ok();
    let result = execute(&policy(true), &fake, call(publish(), true, false)).await;
    match result {
        Ok(GatedOutcome::Executed { .. }) => {}
        other => panic!("esperava Executed, veio {other:?}"),
    }
    let recorded = fake.recorded();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].path, "/ingest");
    assert_eq!(recorded[0].body, json!({ "id": 1 }));
}

// ---------------------------------------------------------------------------
// Lote escrita — familia mesh (spec/nerv-mcp-write-tools.md)
// ---------------------------------------------------------------------------

fn heartbeat_ok() -> Value {
    json!({
        "node_id": "n1",
        "name": "hub-a",
        "namespace": "media",
        "public_url": "http://127.0.0.1:8095",
        "group_id": "g1",
        "priority": 10,
        "epoch": 3,
    })
}

#[test]
fn plano_mesh_bate_com_o_hub() {
    let cases: Vec<(GatedAction, &str, &str, &str, Value)> = vec![
        (
            GatedAction::MeshSync,
            "mesh.sync",
            "POST",
            "/mesh/sync",
            json!({}),
        ),
        (
            GatedAction::MeshGroupPromote {
                node_id: "n2".to_string(),
            },
            "mesh.group_promote",
            "POST",
            "/mesh/group/promote/n2",
            json!({}),
        ),
        (
            GatedAction::MeshGroupWake {
                epoch: 5,
                reason: Some("manual".to_string()),
                responsibility: Some("topic:anime.torrent".to_string()),
                request_id: None,
            },
            "mesh.group.wake",
            "POST",
            "/mesh/group/wake",
            json!({"epoch": 5, "reason": "manual", "responsibility": "topic:anime.torrent"}),
        ),
        (
            GatedAction::MeshGroupSleep { epoch: 5 },
            "mesh.group.sleep",
            "POST",
            "/mesh/group/sleep",
            json!({"epoch": 5}),
        ),
        (
            GatedAction::MeshGroupHeartbeat {
                heartbeat: heartbeat_ok(),
            },
            "mesh.group.heartbeat",
            "POST",
            "/mesh/group/heartbeat",
            heartbeat_ok(),
        ),
        (
            GatedAction::MeshNamespacesPropose {
                namespace: "media".to_string(),
                manifest: None,
            },
            "mesh.namespaces_propose",
            "POST",
            "/mesh/namespaces/media/propose",
            json!({}),
        ),
        (
            GatedAction::MeshNamespacesPropose {
                namespace: "media".to_string(),
                manifest: Some(json!({ "schema_version": 1 })),
            },
            "mesh.namespaces_propose",
            "POST",
            "/mesh/namespaces/media/propose",
            json!({"manifest": {"schema_version": 1}}),
        ),
        (
            GatedAction::MeshNamespacesResolve {
                namespace: "media".to_string(),
                revision_id: "rev-1".to_string(),
                action: "Accept".to_string(),
            },
            "mesh.namespaces_resolve",
            "POST",
            "/mesh/namespaces/media/resolve",
            json!({"revision_id": "rev-1", "action": "accept"}),
        ),
        (
            GatedAction::MeshRelease {
                version: "1.2.3".to_string(),
                image: "nervature:1.2.3".to_string(),
                sha256: String::new(),
                notes: String::new(),
                url: String::new(),
            },
            "mesh.release",
            "PUT",
            "/mesh/release",
            json!({"version": "1.2.3", "image": "nervature:1.2.3", "sha256": "", "notes": "", "url": ""}),
        ),
    ];

    for (action, name, method, path, body) in cases {
        let planned = plan(&action).unwrap_or_else(|e| panic!("{name} deveria planejar: {e}"));
        assert_eq!(planned.action, name, "nome da acao");
        assert_eq!(planned.method, method, "metodo de {name}");
        assert_eq!(planned.path, path, "path de {name}");
        assert_eq!(planned.body, body, "body de {name}");
    }
}

#[tokio::test]
async fn validacao_mesh_rejeita_sem_envio() {
    let mut hb_sem_group = heartbeat_ok();
    hb_sem_group
        .as_object_mut()
        .expect("obj")
        .remove("group_id");
    let mut hb_node_vazio = heartbeat_ok();
    hb_node_vazio["node_id"] = json!("");
    let mut hb_epoch_neg = heartbeat_ok();
    hb_epoch_neg["epoch"] = json!(-1);
    let mut hb_sem_priority = heartbeat_ok();
    hb_sem_priority
        .as_object_mut()
        .expect("obj")
        .remove("priority");

    let invalid: Vec<GatedAction> = vec![
        GatedAction::MeshGroupPromote {
            node_id: "a/b".to_string(),
        },
        GatedAction::MeshGroupWake {
            epoch: 1,
            reason: Some("bogus".to_string()),
            responsibility: None,
            request_id: None,
        },
        GatedAction::MeshGroupHeartbeat {
            heartbeat: json!([1, 2]),
        },
        GatedAction::MeshGroupHeartbeat {
            heartbeat: hb_sem_group,
        },
        GatedAction::MeshGroupHeartbeat {
            heartbeat: hb_node_vazio,
        },
        GatedAction::MeshGroupHeartbeat {
            heartbeat: hb_epoch_neg,
        },
        GatedAction::MeshGroupHeartbeat {
            heartbeat: hb_sem_priority,
        },
        GatedAction::MeshNamespacesPropose {
            namespace: "a/b".to_string(),
            manifest: None,
        },
        GatedAction::MeshNamespacesPropose {
            namespace: "media".to_string(),
            manifest: Some(json!([1])),
        },
        GatedAction::MeshNamespacesResolve {
            namespace: "media".to_string(),
            revision_id: "  ".to_string(),
            action: "accept".to_string(),
        },
        GatedAction::MeshNamespacesResolve {
            namespace: "media".to_string(),
            revision_id: "rev-1".to_string(),
            action: "maybe".to_string(),
        },
        GatedAction::MeshRelease {
            version: "  ".to_string(),
            image: String::new(),
            sha256: String::new(),
            notes: String::new(),
            url: String::new(),
        },
    ];

    for action in invalid {
        let fake = FakeTransport::ok();
        let result = execute(&policy(true), &fake, call(action.clone(), true, false)).await;
        match result {
            Err(GateError::InvalidArgument(_)) => {}
            other => panic!("{action:?}: esperava InvalidArgument, veio {other:?}"),
        }
        assert_eq!(
            fake.recorded().len(),
            0,
            "{action:?} nao pode gerar requisicao"
        );
    }
}

#[tokio::test]
async fn mesh_release_put_executado_uma_vez_e_gate_off_recusa() {
    let release = || GatedAction::MeshRelease {
        version: "1.2.3".to_string(),
        image: String::new(),
        sha256: String::new(),
        notes: String::new(),
        url: String::new(),
    };

    let fake = FakeTransport::ok();
    let result = execute(&policy(false), &fake, call(release(), true, false)).await;
    match result {
        Err(GateError::WriteActionsDisabled) => {}
        other => panic!("esperava WriteActionsDisabled, veio {other:?}"),
    }
    assert_eq!(fake.recorded().len(), 0);

    let fake = FakeTransport::ok();
    let result = execute(&policy(true), &fake, call(release(), true, false)).await;
    match result {
        Ok(GatedOutcome::Executed { .. }) => {}
        other => panic!("esperava Executed, veio {other:?}"),
    }
    let recorded = fake.recorded();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].method, "PUT");
    assert_eq!(recorded[0].path, "/mesh/release");
}

// ---------------------------------------------------------------------------
// Lote escrita — familia group pipeline (spec/nerv-mcp-write-tools.md)
// ---------------------------------------------------------------------------

#[test]
fn plano_group_pipeline_bate_com_o_hub() {
    let cases: Vec<(GatedAction, &str, &str, &str, Value)> = vec![
        (
            GatedAction::GroupPipelineTrigger {
                slug: "setup-apply".to_string(),
                input: json!({ "ref": "main" }),
            },
            "group.pipeline.trigger",
            "POST",
            "/group/pipelines/setup-apply/run",
            json!({ "ref": "main" }),
        ),
        (
            GatedAction::GroupPipelineTrigger {
                slug: "deploy-app".to_string(),
                input: Value::Null,
            },
            "group.pipeline.trigger",
            "POST",
            "/group/pipelines/deploy-app/run",
            json!({}),
        ),
    ];

    for (action, name, method, path, body) in cases {
        let planned = plan(&action).unwrap_or_else(|e| panic!("{name} deveria planejar: {e}"));
        assert_eq!(planned.action, name, "nome da acao");
        assert_eq!(planned.method, method, "metodo de {name}");
        assert_eq!(planned.path, path, "path de {name}");
        assert_eq!(planned.body, body, "body de {name}");
    }
}

#[tokio::test]
async fn validacao_group_pipeline_rejeita_sem_envio() {
    let invalid: Vec<GatedAction> = vec![
        GatedAction::GroupPipelineTrigger {
            slug: "BAD SLUG".to_string(),
            input: json!({}),
        },
        GatedAction::GroupPipelineTrigger {
            slug: "ok-slug".to_string(),
            input: json!([1, 2]),
        },
    ];

    for action in invalid {
        let fake = FakeTransport::ok();
        let result = execute(&policy(true), &fake, call(action.clone(), true, false)).await;
        match result {
            Err(GateError::InvalidArgument(_)) => {}
            other => panic!("{action:?}: esperava InvalidArgument, veio {other:?}"),
        }
        assert_eq!(
            fake.recorded().len(),
            0,
            "{action:?} nao pode gerar requisicao"
        );
    }
}
