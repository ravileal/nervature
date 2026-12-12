Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de comecar.

# Spec — skill de contexto do Nervature Hub servida pelo MCP (executor-2-nerv-mcp2, Frente 2)

Base: `65b7353` (HEAD de `feat/nerv-mcp-p2`, inclui `8d6ec6e`). Branch
`feat/nerv-mcp-hub-skill`, worktree `~/projects/.worktrees/nervature-mcp-hub-skill`.
Sem push/merge em develop ate ok final do operador. Reviewer separado em uma
passada apos o contrato, despachado pelo manager.

## Padrao existente reutilizado (descoberta medida, nenhuma API nova inventada)

- P1 (`c797620`, `src/mcp_hub.rs:202-252` na worktree `nervature-mcp-p1`): o MCP
  ja serve skills pelas tools `skills.list` e `skills.get{name}`, com fallback
  filesystem read-only sobre `NERV_MCP_SKILLS_DIR` (padrao
  `~/.config/opencode/skills`): lista os diretorios filhos com `SKILL.md` e le
  `<dir>/<nome>/SKILL.md`, devolvendo `{"name", "source":
  "filesystem_fallback", "content"}`. Nome invalido (vazio, `.`, `..`, `/`,
  `\`, NUL, mais de um componente de path) = erro explicito
  `invalid_arguments` ANTES de tocar o filesystem; ausente =
  `skill_not_found`. Nao ha tool de skill nova nenhuma a criar.
- P2 (`8d6ec6e`, `src/mcp_gated.rs`): modulo puro com `plan()` testavel sem
  rede, wiring no binario P1 apenas documentado ("ponto exato de integracao",
  nao executado pelo dono do modulo). Esta frente segue o mesmo corte: o
  binario e o `mcp_hub.rs` sao do P1/executor-1 e esta branch nem contem esses
  arquivos; a integracao e passo da Frente 1 apos o merge P1+P2.

## Contrato

Dono dos paths: `src/mcp_hub_skill.rs`, `skills/nervature-hub-context/SKILL.md`,
`tests/mcp_hub_skill.rs`, `spec/nerv-mcp-hub-skill.md`, secao propria em
`TODO.md`, +1 linha `pub mod mcp_hub_skill;` em `src/lib.rs` (apos `pub mod
ingest;`, mesma ancora do conflito P1xP2 ja registrado em
`spec/nerv-mcp-p2.md:124-141` — na integracao ficam as tres linhas).
Ban-list: `src/mcp_hub.rs`, `src/bin/nerv_mcp.rs`, `src/mcp_gated.rs`,
`Cargo.toml` (zero dep nova), `~/.config/opencode/skills/`, arvore principal,
push/merge em develop, hub de chat 8097 (nenhum listener novo).

A skill `nervature-hub-context` e servida embutida no binario (o conteudo e o
proprio `SKILL.md` do repositorio, via `include_str!`), nao por leitura de
diretorio do operador:

- `HUB_CONTEXT_SKILL_NAME = "nervature-hub-context"`, `HUB_CONTEXT_SKILL_SOURCE =
  "mcp_embedded"` (distinto do `filesystem_fallback` do P1: quem consome sabe a
  origem sem adivinhar).
- `list_hub_skills() -> Vec<HubSkillDescriptor>`: exatamente 1 descritor
  `{name, description, source}`; a `description` e a mesma do frontmatter do
  `SKILL.md` (dono unico do texto: o arquivo da skill).
- `serve_hub_skill(name) -> Result<ServedSkill, HubSkillError>` com
  `ServedSkill {name, source, content}` espelhando o payload do `skills.get`
  do P1. Erros: `InvalidName` → code `invalid_arguments` (mesma regra
  `valid_skill_name` do P1: vazio, `.`, `..`, contem `/`, `\` ou NUL, ou mais
  de um componente de path — traversal rejeitado antes de qualquer match);
  nome valido porem desconhecido → `NotFound` → code `skill_not_found`. Erro
  explicito sempre; nunca sucesso vazio nem conteudo parcial.
- Determinismo: modulo puro, sem estado mutavel, sem rede, sem filesystem,
  sem env. Chamadas repetidas dao o mesmo resultado e nao alteram a lista
  (antes/durante/depois): antes = lista/catalogo visivel; durante = nenhuma
  mutacao entre chamadas; depois = mesmo catalogo, mesmo conteudo.

Conteudo factual do `SKILL.md` (contexto operacional do hub, sem segredo):
papeis `manager-<run>`, `executor-<run>`, `operator-<run>` e `watcher-<run>`
no canal do run; comunicacao somente via `nrv chat announce` (cria o canal no
primeiro announce; nao listar canais), `nrv chat send` com destinatario no
texto e `nrv chat wait` pontual com cursor `--since <maior-id>` (dedupe por
`(canal, id)`, descarte de eco proprio, avanco inclusive nos ecos), nunca
listener em background; token sempre via variavel (`--token "$TOK"`), nunca
em URL, log ou arquivo — e nenhum valor de token no texto; registro do
progresso em `status.md` do run com secoes separadas por agente; proibicoes:
push/merge sem ok final do operador, tocar arquivo de outro agente, matar
processo de outro agente ou fora do run. O hub de chat e o `nrv` (8097); a
API do hub que o nerv-mcp consulta e outra superficie
(`NERV_MCP_HUB_URL`, padrao 8095 no P1) — a skill nao mistura as duas.

## Ponto exato de integracao no binario P1 (dono executor-1/F1, nao executado aqui)

Em `call_tool` (`src/mcp_hub.rs:322-402` no P1), nos arms existentes:

1. `"skills.list"`: compor o resultado do fallback com o nome embutido —
   `names` ordenados + `HUB_CONTEXT_SKILL_NAME` sem duplicar (se o diretorio
   existir no `NERV_MCP_SKILLS_DIR`, o embutido tem precedencia e a lista
   continua sem repeticao); `source` segue `"filesystem_fallback"` para a
   lista composta ou ganha campo proprio — decisao do integrador, nomeada no
   contrato dele, nunca silenciosa.
2. `"skills.get"`: depois de `req_str(arguments, "name")` e ANTES do
   `get_skill` de filesystem, tentar `serve_hub_skill(&name)`; em `Ok`,
   devolver `{"name", "source": "mcp_embedded", "content"}` no mesmo formato
   do P1; em `Err(e)`, mapear `HubSkillError::code()` para
   `ToolError::new(code, e.to_string())` SOMENTE quando o nome for exatamente
   `HUB_CONTEXT_SKILL_NAME` (nome embutido nao pode falhar) — para qualquer
   outro nome, manter exatamente o comportamento atual do P1 (a validacao
   anti-traversal continua dona unica no `get_skill`; o `serve_hub_skill`
   rejeita traversal por defesa propria, sem substituir o dono da regra).
3. `tools_list()`: descricoes de `skills.list`/`skills.get` passam a mencionar
   a skill embutida `nervature-hub-context` alem do fallback.

## Aceite (verificavel, antes/durante/depois, assercao positiva+negativa)

1. Lista: `list_hub_skills()` antes de qualquer chamada = exatamente
   `[nervature-hub-context]`; depois de servir e de rejeitar nomes, a lista e
   identica (negativo: nenhum nome novo/removido). Descritor traz nome,
   descricao nao-vazia e `source == "mcp_embedded"`.
2. Serve exato: `serve_hub_skill("nervature-hub-context")` devolve conteudo
   que contem, literalmente: os quatro papeis (`manager-`, `executor-`,
   `operator-`, `watcher-`), `nrv chat announce`, `nrv chat send`,
   `nrv chat wait`, `--since`, `--token "$TOK"`, `status.md`, a proibicao de
   token em URL/log, a proibicao de listener em background e a proibicao de
   push/merge sem ok do operador.
3. Nome invalido (antes: catalogo intacto; durante: rejeitado; depois:
   catalogo intacto e nenhum conteudo devolvido): `""`, `"."`, `".."`,
   `"../x"`, `"a/b"`, `"a\\b"`, `"/abs"`, nome com NUL → `InvalidName` com
   code `invalid_arguments` (assercao negativa: nao e `Ok`, nao vaza conteudo).
4. Nome valido desconhecido (`"nao-existe"`): `NotFound` com code
   `skill_not_found` (negativo: nao e sucesso vazio).
5. Sem segredo: o conteudo servido nao contem `?token`, `token=` em URL nem
   valor literal atribuido a `TOK` — so a instrucao `--token "$TOK"` e o
   carregamento `TOK=$(cat <arquivo provisionado pelo operador>)`. Nenhum
   arquivo desta frente contem token real (verificavel por grep no diff).
6. TDD: RED medido (teste escrito, modulo ausente) antes do GREEN; suite
   focada verde com numeros; `cargo test` completo 1 passada registrado com
   EXIT (falha alheia pre-existente, se houver, nomeada com isolamento);
   rustfmt nos paths tocados; `git diff --check` EXIT=0.
7. Reviewer separado read-only em uma passada, veredito por item citando
   `arquivo:linha`; executor corrige a lista e re-review.
8. Sem `Cargo.toml`, sem `mcp_hub.rs`/`nerv_mcp.rs`/`mcp_gated.rs`, sem
   `~/.config/opencode/skills/`, sem push/merge.
