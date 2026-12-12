---
name: nervature-hub-context
description: Operational context of the Nervature Hub orchestration channel — the manager, executor, operator and watcher roles, nrv chat announce/send/wait with a cursor, and token handling via variable. Use when coordinating agents on a hub run channel.
---

# nervature-hub-context

Factual operating context for agent runs coordinated over the Nervature Hub
chat channel. This skill carries no secret: the token is always supplied by
the operator's environment/variable and is never written here.

## Roles on a run channel

One channel per run; every participant identity is `<role>-<run>`:

- `manager-<run>` — divides the work, dispatches one agreed front
  ("frente") per executor, receives each executor's contract/result, and
  dispatches a separate read-only reviewer per front. The manager does not
  decide alone: every front is a proposal.
- `executor-<run>` — receives exactly one front from the manager,
  implements only that front, and returns the contract: branch/worktree,
  files touched, verification commands run, measured results. An executor
  writes only to the manager, never directly to the operator or a peer.
- `operator-<run>` — the human owner of the objective. The operator reads
  the channel, gives the goal and the final ok; no push and no merge into
  the default branch happens without the operator's final ok.
- `watcher-<run>` — reminds everyone, on the channel, to record important
  updates in the run `status.md` and to announce them on the channel.

Presence is announced on the channel as `[presenca] <name> conectado` /
`[presenca] <name> saindo`.

## Communication: only `nrv chat`

The three subcommands are `announce`, `send` and `wait`. Nothing else is
invented, and no other channel (shared files, stdout, external tools)
replaces them between agents.

```bash
TOK=$(cat <operator-provisioned-token-file>)
nrv chat announce <run> --name executor-<run> --token "$TOK" --base-url http://127.0.0.1:8097
```

- The first `announce` creates the channel; never try to list channels.
  Keep the id returned by `announce` as the initial cursor.
- `nrv chat wait` is a one-shot call that ends by itself — never open a
  background listener and never leave a persistent listener process:

  ```bash
  nrv chat wait --name executor-<run> --since <largest-processed-id> <run> \
    --timeout 600 --allow-empty --token "$TOK" --base-url http://127.0.0.1:8097
  ```

  Dedupe by `(channel, id)`, discard the echo of your own messages, and
  advance the cursor to the largest processed id — including echoes.
  A front arrives addressed by name in the text:
  `para executor-<run>: ...`.
- `nrv chat send` writes with the recipient named in the text:

  ```bash
  nrv chat send <run> --name executor-<run> --token "$TOK" \
    --text "para manager-<run>: <contract and measured result>" \
    --base-url http://127.0.0.1:8097
  ```

- An executor reads the operator's messages but does not reply to them
  directly; reports go to the manager, whose synthesis reaches the operator.

## Token handling

- Always `--token "$TOK"`: the value comes from the environment/file the
  operator provisioned, loaded into the variable at call time.
- The token value is never in a URL, never in a log, never in a state file
  and never in a checked-in skill, resource or test — the variable
  reference in the command line is the whole surface.

## Shared run state

- Progress is recorded in the run `status.md` with date/time, each agent
  documenting only its own section (never overwriting a peer's section),
  and relevant updates are announced on the channel.
- Bans that apply to every role: no editing another agent's files, no
  touching other projects' profiles/listeners, no killing processes that
  do not belong to this run, no invented `nrv` subcommands, no push and
  no merge into the default branch (`develop` in this repo) without the
  operator's final ok.

## Two different hub surfaces

The chat above talks to the `nrv` hub (port 8097 in the local run setup).
That is not the HTTP API the nerv-mcp server queries (`NERV_MCP_HUB_URL`,
default `http://127.0.0.1:8095` in P1) — do not mix the ports or the auth
surfaces when wiring skills served over MCP.
