# Repo Config (`.event-hub.yml`)

Versioned, repo-owned config that the hub applies into a **namespace**. The file declares only that repo/namespace scope (topics, subscribers, activities, pipelines). Secrets stay in hub env/vars — never inline in the file.

## File format

- File name: `.event-hub.yml` (default). Fallbacks tried by GitHub sync: `.event-hub/config.yml`, `.event-hub.json`.
- Formats: YAML or JSON (auto-detected; JSON parsed first).
- Max size: 512 KB.
- `version` must be `1`.
- Unknown fields are rejected.

### Example (YAML)

```yaml
version: 1
namespace: anime2

# Optional defaults/producers (same schema as hub routes config)
default_topic: anime.downloaded
producers: {}

topics:
  anime.downloaded:
    description: "Anime episode downloaded"
    subscribers:
      - name: notify-discord
        kind: webhook
        url: http://discord-bot:8080/hook
        # secret: DISCORD_WEBHOOK_SECRET   # reference name only, not a literal secret

activities:
  - slug: anime2-poll
    name: Poll anime feed
    kind: command
    topic: anime.downloaded
    schedule:
      kind: interval
      every_seconds: 900
    command:
      program: /app/poll.sh
      timeout_ms: 30000

pipelines: []
```

## Rules

- **Namespace scope:** the file's `namespace` must match the target namespace. Apply/sync refuses mismatches.
- **No inline secrets:** obvious secret literals are rejected (`password`, `token`, `api_key`, `apikey`, `secret_value`, or a `secret` value that looks like an inline bearer). Use env/var references (`${VAR}`) or secret reference names configured in the hub.
- **Refs/env:** command subscribers/activities resolve env/secret references from the hub environment, not from the repo file.
- **Validation:** structural/reference validation runs before apply (same rules as hub provision). Invalid config returns an error and does not partially apply a broken file.
- **Idempotent:** reapplying the same config is a no-op (`changed: false`).
- **Prune:** `/config/apply` accepts `prune: true` (dangerous; removes namespace-scoped items not present). Default is `false`. Plan/rollback never prune.

## Endpoints

All mutating/config endpoints require `x-mesh-token` when the hub is configured with a mesh token.

### `POST /config/apply`
Apply a config body to a namespace.

```bash
curl -sS -X POST http://hub:8080/config/apply \
  -H 'content-type: application/json' \
  -H "x-mesh-token: $TOKEN" \
  -d '{"namespace":"anime2","config":"version: 1\nnamespace: anime2\ntopics: {}\n","dry_run":false,"prune":false}'
```

Response: apply report (`namespace`, `dry_run`, `changed`, `summary`). Non-dry-run successful applies are recorded in sync-run history (body stored for rollback when <= 256 KB).

### `POST /config/plan`
Dry-run only. Same body as `/config/apply`; forces `dry_run=true` and never prunes. Returns the same summary shape showing what would change.

```bash
curl -sS -X POST http://hub:8080/config/plan \
  -H 'content-type: application/json' \
  -H "x-mesh-token: $TOKEN" \
  -d '{"namespace":"anime2","config":"version: 1\nnamespace: anime2\ntopics:\n  anime.downloaded:\n    subscribers: []\n"}'
```

### `POST /config/sync/github`
GitHub push webhook entrypoint. Resolves repo -> namespace via mapping, fetches the config at the pushed SHA, validates namespace, applies, and records a sync run. Dedupes by applied `(provider, repo, sha)`.

```bash
curl -sS -X POST http://hub:8080/config/sync/github \
  -H 'content-type: application/json' \
  -H "x-mesh-token: $TOKEN" \
  -d '{"ref":"refs/heads/main","after":"<sha>","repository":{"full_name":"Acme/anime2"}}'
```

Statuses: `applied`, `deduped`, `ignored` (`no_mapping`, `mapping_disabled`, `deleted_ref`), `error` (`fetch_failed`, `config_not_found`, `apply_failed`).

### `GET /config/mappings`
List repo -> namespace mappings.

```bash
curl -sS http://hub:8080/config/mappings -H "x-mesh-token: $TOKEN"
```

### `POST /config/mappings`
Create/update a mapping (upsert by `provider + repo`).

```bash
curl -sS -X POST http://hub:8080/config/mappings \
  -H 'content-type: application/json' \
  -H "x-mesh-token: $TOKEN" \
  -d '{"provider":"github","repo":"Acme/anime2","namespace":"anime2","config_path":".event-hub.yml","enabled":true}'
```

### `DELETE /config/mappings/{id}`
Delete a mapping.

### `GET /config/sync-runs`
List sync/apply runs, newest first. Filters: `limit` (default 50, max 500), `namespace`, `repo`.

```bash
curl -sS 'http://hub:8080/config/sync-runs?namespace=anime2&limit=20' \
  -H "x-mesh-token: $TOKEN"
```

`config_body` is stored internally for rollback (applied runs only, <= 256 KB) but is not returned in listings.

### `GET /config/status`
Summary: counts by status and the last run per `(provider, repo, namespace)`.

```bash
curl -sS http://hub:8080/config/status -H "x-mesh-token: $TOKEN"
```

### `POST /config/rollback`
Reapply the last `applied` run that has a stored `config_body` for the namespace (`dry_run=false`, `prune=false`).

```bash
curl -sS -X POST http://hub:8080/config/rollback \
  -H 'content-type: application/json' \
  -H "x-mesh-token: $TOKEN" \
  -d '{"namespace":"anime2"}'
```

Returns the source run id/sha and the apply summary. Errors with 404 when no rollbackable applied run exists for the namespace.

## GitHub sync setup

1. Create a mapping:

```bash
curl -sS -X POST http://hub:8080/config/mappings \
  -H 'content-type: application/json' \
  -H "x-mesh-token: $TOKEN" \
  -d '{"provider":"github","repo":"Acme/anime2","namespace":"anime2","config_path":".event-hub.yml","enabled":true}'
```

2. Configure a GitHub webhook (push events) pointing to `POST /config/sync/github`.
3. Add `.event-hub.yml` to the repo. Pushes apply the config for the mapped namespace; replays of the same SHA are deduped.
