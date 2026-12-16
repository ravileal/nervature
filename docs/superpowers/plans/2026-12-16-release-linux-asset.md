# Release Linux asset Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task.

**Goal:** A release do nervature publica também um tarball Linux x86_64 (`nervature`, `nrv`, `nerv_mcp`) com checksum, para que um usuário Linux (ex.: Arch) obtenha o CLI sem toolchain Rust.

**Architecture:** Um job `publish-linux` no `.github/workflows/release.yml`, análogo ao `publish-macos` existente (mesmo checkout da tag, mesmo "Apply release version", mesmo empacotamento/checksum/upload), rodando em `ubuntu-latest` com `sed -i` GNU e `sha256sum`. Nenhuma mudança de runtime no hub.

**Tech Stack:** GitHub Actions YAML, bash.

**Spec:** lacuna medida em 2026-12-16: release `v1.14.0` publica só `nerv-macos-arm64.tar.gz` + SDKs; a imagem GHCR não contém o CLI `nrv` (`Dockerfile:29-33`).

## Global Constraints

- Espelhar o job `publish-macos` (`release.yml:361-397`) linha a linha; diferir só no que a plataforma exige (runner, `sed -i` sem `''`, `sha256sum` em vez de `shasum -a 256` quando disponível, nomes `linux-x86_64`).
- `needs: [release]`, `if: needs.release.outputs.published == 'true'`, `permissions: contents: write` iguais ao macOS.
- Não tocar nos demais jobs (release, publish-pypi/npm, bump-homebrew-tap mantém `needs: [release, publish-macos]`).
- Worktree `~/projects/.worktrees/nervature-release-linux`, branch `feat/release-linux`; sem merge/push/deploy nesta frente até gate.
- Executor escreve; NÃO roda build/teste (gate do gestor roda validação de YAML e o empacotamento local).

## Review Focus

1. **Versão aplicada ao Cargo.toml** no job Linux: o `sed -i` GNU sem sufixo pode falhar se a linha não casar — o teste com grep que já existe (`n != 1`) deve permanecer; verificar que a substituição funciona com o mesmo padrão do macOS.
2. **Checksum verificável**: o arquivo `SHA256SUMS-linux-x86_64.txt` precisa conter o nome do tarball e o hash correto do arquivo gerado.
3. **Binários presentes**: o tarball deve conter exatamente `nervature`, `nrv`, `nerv_mcp` (o `nrv` é o ponto da frente).
4. **YAML válido**: `python3 -c 'import yaml; yaml.safe_load(open(...))'` sem erro e jobs preservados (contagem de jobs antes/depois +1).
5. **Sem regressão no macOS/tap**: diff restrito ao bloco novo.

---

### Task 1: Job `publish-linux` no release.yml

**Files:**
- Modify: `.github/workflows/release.yml`
- Modify: `TODO.md`

**Interfaces:**
- Consumes: `needs.release.outputs.version`/`published` (já usados pelo `publish-macos`).
- Produces: assets `nerv-linux-x86_64.tar.gz` e `SHA256SUMS-linux-x86_64.txt` na release da tag.

- [ ] **Step 1: Adicionar o job** logo após `publish-macos` (antes de `bump-homebrew-tap`):
  `publish-linux:` com `name: Publish Linux x86_64 binaries`, `needs: [release]`, `if:` igual, `runs-on: ubuntu-latest`, `permissions: contents: write`; steps espelhados: `actions/checkout@v4` com `ref: v${{ needs.release.outputs.version }}`; `dtolnay/rust-toolchain@stable`; `Swatinem/rust-cache@v2`; "Apply release version" com `sed -i 's/^version = ".*"/version = "${{ needs.release.outputs.version }}"/' Cargo.toml` (sem `''`) e o mesmo guard `n != 1`; `cargo build --release --locked`; empacotamento `STAGE="$RUNNER_TEMP/nerv-linux-x86_64"`, `cp target/release/nervature target/release/nrv target/release/nerv_mcp "$STAGE/"`, `tar -czf "$RUNNER_TEMP/nerv-linux-x86_64.tar.gz" -C "$STAGE" nervature nrv nerv_mcp`, `(cd "$RUNNER_TEMP" && sha256sum nerv-linux-x86_64.tar.gz > SHA256SUMS-linux-x86_64.txt)`; upload com `GH_TOKEN: ${{ secrets.GITHUB_TOKEN }}` e `gh release upload "v$V" ... --clobber`.
- [ ] **Step 2: TODO.md** do repo registra a frente (status, prova pendente do gate, BAN-LIST).
- [ ] **Step 3: Commit local** `feat(release): publish linux x86_64 binaries` com caminhos explícitos.

## TODO da frente

- [ ] RELLINUX-1 — job `publish-linux` no release.yml (Task 1). Prova: YAML válido, jobs preservados, empacotamento local reproduzível pelo gestor.
