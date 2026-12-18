# 42 — Ajustes de release/workflows/docs do nervature para a pipeline (F1.1/F1.2)

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar. Contexto:
`/home/ravi/projects/specs/media-stack/pipeline-rollout-plan.md` (rev. 6) e
`/home/ravi/projects/specs/media-stack/pipeline-publish-contract.md` (seções
3.2 e 3.3). Nesta worktree/branch `feat/pipeline-release` do nervature:
- `.github/workflows/release.yml`: corrigir o job `publish-linux` duplicado
  (dois blocos no mesmo YAML), marcar/limpar referências de publicação
  automática que contrariem a política (build comum local; publish só
  release/pré-release pela pipeline; `latest` promovida em passo separado após
  smoke; sem depender de Actions como deploy/publish), mantendo o arquivo YAML
  válido e documentação clara;
- `.github/workflows/publish-packages-repo.yml`: alinhar como referência
  histórica/desligada em vez de caminho de publish (pacotes vão pela pipeline
  `gh-pages` com `GITHUB_TOKEN`, SHA256 e rollback; `force_orphan` não é o
  caminho); se manter lógica, não contradizer o contrato;
- `packaging/README.md` e docs relacionadas: atualizar geração/publicação dos 4
  pacotes para o caminho da pipeline (`pipeline-package-build/publish/prune` do
  media-stack), política de canais/poda, SHA256 obrigatório/assinatura separada;
- verificar/ajustar `Cargo.toml`/release version injection docs se necessário
  (sem bump de versão real se não for pedido).
Rodar validação YAML (`python3 -c`/yaml), testes/docs possíveis, `bash -n` se
houver; commit caminhos explícitos na branch, sem push/merge/deploy. BAN-LIST:
`git add -A`, publicar release, mexer em código de runtime/scripts de outra
frente.
