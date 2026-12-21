# Report — frente `provision-image-only` (engine só com imagens publicadas)

Base `3832654`, branch `feat/provision-image-only`, worktree
`.worktrees/nervature-provision-image-only`. Um escritor, sem push/merge/
publish/deploy, sem tocar media-stack, `/opt/stacks`, `.env` de produção ou
imagens `hub-executor:*`.

## Resultado medido

Cinco suítes focadas, um comando, EXIT=0 — **125 passed, 0 failed**:

| suite | passed | failed |
|---|---|---|
| `provision_engine` | 66 | 0 |
| `provision_spec` | 24 | 0 |
| `provision_e2e_sim` | 10 | 0 |
| `run_workspace` | 12 | 0 |
| `docker_adapter` | 13 | 0 |

Contagens da base (`#[test]`/`#[tokio::test]` em HEAD) para o mesmo conjunto:
engine 67, spec 23, e2e 10, run_workspace 12, docker_adapter 13 = 125. Delta
líquido zero: removidos 4 testes do clone/credencial, adicionados 3 no engine
e 1 no parser.

`git diff --check` EXIT=0. `rustfmt --edition 2021 --check` nos seis arquivos
tocados: 29 hunks de diff no `src/provision_engine.rs` e 29 em
`tests/provision_engine.rs`, idênticos ao HEAD (arquivos já não-formatados na
base); nenhum diff novo nas regiões escritas nesta frente.

## Contrato implementado

**Campo `image` por perfil (owner: `ProvisionSpec`).** `Profile.image:
Option<String>` em `src/provision_spec.rs`, validado no parse: não-vazio,
trimado e sem espaço interno (referência de registry, nunca path/build
context). Perfis plex/jellyfin podem omitir; o campo só é consumido pelo
bloco anime.

**Precedência única (owner: `build_anideck_env`).** `EVENT_HUB_INPUT_ANIME_IMAGE`
> `ANIME_IMAGE` do contexto > `image` do manifesto > recusa nomeada
`profile anideck requires an image: declare `image` in the manifest or set
ANIME_IMAGE`. Sem fallback de build local. `ProfileExecution.image` carrega a
declaração (resolução em `resolve_profile_execution`, exposta por
`AniDeckPlan::image()`), então o plano e o `.env` leem a mesma decisão.

**Checkout/clone removidos do act.** Deletados `AniDeckCloner`,
`GitAniDeckCloner`, `checkout_anideck`, `remove_path_if_exists`,
`build_git_credential_env`, `repo_host`, `EXPECTED_REPO_HOST`,
`ANIDECK_REPO_DEFAULT`, `ANIDECK_DIR_NAME`, o campo `BuiltinCtx.cloner` e
`AniDeckPlan.checkout_dir`; o seam (`src/pipelines.rs`) não monta mais o
cloner. O `.env` gerado não escreve `ANIME_DIR` nem `ANIME_REPO`, e
`ANIME_IMAGE` não cai mais no default `anideck-api:local`. O `up` continua
`["up", "-d"]` — nunca `--build`.

O clone que resta no repo é o do `src/executor_bootstrap.rs` (scripts do
executor a partir do hub, SHA resolvido), previsto no contrato como
bootstrap do stack, não como fonte de app.

## Prova por item de aceite

- **(a) cloner nunca invocado / sem artefato de checkout.** Seam extinto;
  `provision_uses_the_published_image_and_creates_no_app_checkout` mede
  antes (`sem anideck/`, `sem .env`), durante/depois (positivo `ANIME_IMAGE` do
  manifesto) e negativo (`!anideck`, `!anideck.cloning`, `!ANIME_DIR`,
  `!ANIME_REPO`, `!output.contains("checkout")`, `up -d` e nenhum `--build`).
  `tests/provision_e2e_sim.rs`: `assert_no_checkout` no fluxo anideck e no
  fluxo de falha do `up` (que antes afirmava o clone).
- **(b) `.env` com `ANIME_IMAGE` do manifesto e sem `ANIME_DIR`.**
  `provision_writes_structured_env_with_allocated_ports`,
  `missing_optional_vars_do_not_break_env_generation` e o sim E2E
  (`ANIME_IMAGE == ghcr.io/ravileal/anideck-api:latest`,
  `!ANIME_DIR`, `!ANIME_REPO`); o manifesto do sim declara `image`.
- **(c) override do contexto vence.** `context_image_override_wins_over_the_manifest_image`
  mede `ANIME_IMAGE=...pin-1` sobre o manifesto e `EVENT_HUB_INPUT_ANIME_IMAGE=...pin-2`
  sobre o direto, mantendo `plan.image()` no valor do manifesto.
- **(d) sem imagem declarada nem override falha nomeado antes de compose.**
  `anideck_without_image_or_override_fails_named_before_any_compose`:
  erro contém `profile anideck requires an image`, `requests` vazio, sem
  `.env`, sem `anideck/`, summary com `provision_stack` e a causa.
- **Regressão dos demais perfis intacta:** plex/jellyfin seguem verdes no
  engine (fileset/flavor/nginx próprios, sem bloco anime) e no sim.

## Grep final — runtime sem repo do AniDeck como fonte de build

```
$ grep -rn "AniDeck\.git\|ANIDECK_REPO_DEFAULT\|ANIME_REPO\|ANIME_DIR" src/
(sem saída, EXIT=1)
$ grep -rn "checkout_anideck\|AniDeckCloner\|GitAniDeckCloner\|anideck\.cloning\|ANIDECK_DIR_NAME" src/
(sem saída, EXIT=1)
$ grep -rn -- "--build\|\"clone\"" src/provision_engine.rs src/pipelines.rs src/docker_adapter.rs
(sem saída, EXIT=1)
$ grep -rn "git\b" src/provision_engine.rs
(sem saída, EXIT=1)
```

O engine não referencia URL, diretório, repo nem token git do app; o único
`git clone` do repo é o bootstrap do executor (`src/executor_bootstrap.rs`),
fora do caminho de app.

## Arquivos

- `src/provision_spec.rs`, `src/provision_engine.rs`, `src/pipelines.rs`
- `tests/provision_engine.rs`, `tests/provision_spec.rs`, `tests/provision_e2e_sim.rs`
- `TODO.md`, este report

## Pendências / concerns

- A declaração `image: ghcr.io/ravileal/anideck-api:latest` no perfil
  anideck do `provision.yaml` do media-stack é da frente irmã; até ela
  mergear, um run real com manifesto sem `image` e sem override falha
  nomeado (comportamento pretendido, sem fallback).
- Reviewer separado ainda não rodou (por desenho, fora deste despacho).
