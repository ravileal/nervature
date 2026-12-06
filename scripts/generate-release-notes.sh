#!/usr/bin/env bash
set -uo pipefail

LAST_TAG="${1:-}"
NEXT_VERSION="${2:-}"
RANGE="HEAD"
if [ -n "$LAST_TAG" ] && git rev-parse -q --verify "refs/tags/$LAST_TAG" >/dev/null 2>&1; then
  RANGE="${LAST_TAG}..HEAD"
fi

COMMITS_CLEAN=$(git log "$RANGE" --no-merges --max-count=20 --pretty=format:'* %s (%h)')
COMMITS_WITH_FILES=$(git log "$RANGE" --no-merges --max-count=20 --pretty=format:'COMMIT:%s (%h)' --name-only | awk '
  /^COMMIT:/ { if (msg!="") print "* " msg "\n  Arquivos: " files; msg=substr($0,8); files=""; next }
  NF>0 { files = (files ? files ", " $0 : $0) }
  END { if (msg!="") print "* " msg "\n  Arquivos: " (files?files:"(sem arquivos)") }
')

if [ -z "$(printf '%s' "$COMMITS_CLEAN" | tr -d '[:space:]')" ]; then
  echo "## ${NEXT_VERSION:-Release}"
  echo
  echo "- Sem mudanças relevantes desde a última release."
  exit 0
fi

PROMPT_FILE=$(mktemp /tmp/semrel-notes.XXXXXX.txt)
cleanup() { rm -f "$PROMPT_FILE"; }
trap cleanup EXIT

cat > "$PROMPT_FILE" <<EOF
<|im_start|>system
Você é um assistente técnico que resume commits Git para release notes em português do Brasil.
Regras:
- Seja conciso, claro e não prolixo. Não invente informações que não estejam nos commits.
- Comece com um resumo executivo em prosa de 1 a 2 frases curtas descrevendo os destaques da release (o que mudou de mais importante), sem contar quantidades de itens.
- Depois agrupe APENAS nas categorias que tiverem itens: ✨ Novidades, 🐛 Correções, ♻️ Refatoração, 🔧 Infra/CI.
- Omita categorias vazias.
- Use no máximo 1 linha curta por item (máximo 8 itens no total).
- Ignore commits triviais (ex: "wip", "typo", "lint", "merge") a menos que sejam os únicos.
- Não inclua saudações.<|im_end|>
<|im_start|>user
Resuma os commits abaixo desta release:

$COMMITS_WITH_FILES<|im_end|>
<|im_start|>assistant
EOF

generate_with_llama() {
  local model="${LLAMA_MODEL:-$HOME/.local/models/model.gguf}"
  [ -x "${LLAMA_BIN:-$HOME/.local/bin/llama-cli}" ] || command -v llama-cli >/dev/null 2>&1 || return 1
  [ -f "$model" ] || return 1
  local bin="${LLAMA_BIN:-$(command -v llama-cli)}"
  "$bin" -m "$model" -f "$PROMPT_FILE" -t 4 --temp 0.1 --reasoning-budget 0 -n 300 --no-display-prompt 2>/dev/null
}

generate_with_ollama() {
  command -v ollama >/dev/null 2>&1 || return 1
  local model="${OLLAMA_MODEL:-}"
  if [ -z "$model" ]; then
    model=$(ollama list 2>/dev/null | awk 'NR>1{print $1; exit}')
  fi
  [ -n "$model" ] || return 1
  ollama list 2>/dev/null | awk 'NR>1{print $1}' | grep -q "${model%%:*}" || return 1
  local prompt
  prompt=$(cat <<EOP
Você é um assistente técnico que resume commits Git para release notes em português do Brasil.
Regras:
- Seja conciso, claro e não prolixo. Não invente informações que não estejam nos commits.
- Comece com um resumo executivo em prosa de 1 a 2 frases curtas descrevendo os destaques da release (o que mudou de mais importante), sem contar quantidades de itens.
- Depois agrupe APENAS nas categorias que tiverem itens: ✨ Novidades, 🐛 Correções, ♻️ Refatoração, 🔧 Infra/CI.
- Omita categorias vazias.
- Use no máximo 1 linha curta por item (máximo 8 itens no total).
- Ignore commits triviais (ex: "wip", "typo", "lint", "merge") a menos que sejam os únicos.
- Não inclua saudações.

Resuma os commits abaixo desta release:

$COMMITS_WITH_FILES
EOP
)
  ollama run "$model" "$prompt" 2>/dev/null | sed -E $'s/\x1B\[[0-9;?]*[A-Za-z]//g; s/\r//g' | grep -vE '^[[:space:]]*(Arquivos?:|$)' | grep -vE '^\s+-\s+[A-Za-z0-9_./-]+\.(yml|yaml|json|sh|py|mjs|js|ts|md|toml|conf|txt)(,)?\s*$' | grep -vE '^\s+[A-Za-z0-9_./-]+\.(yml|yaml|json|sh|py|mjs|js|ts|md|toml|conf|txt)' | awk 'NF{print}'
}

generate_deterministic() {
  local feats fixes refactors infra others
  local nfeat nfix nref ninfra nother parts=()
  feats=$(printf '%s\n' "$COMMITS_CLEAN" | sed -n 's/^\* feat[^:]*: \{0,1\}\(.*\)/- \1/p')
  fixes=$(printf '%s\n' "$COMMITS_CLEAN" | sed -n 's/^\* fix[^:]*: \{0,1\}\(.*\)/- \1/p')
  refactors=$(printf '%s\n' "$COMMITS_CLEAN" | sed -n 's/^\* refactor[^:]*: \{0,1\}\(.*\)/- \1/p')
  infra=$(printf '%s\n' "$COMMITS_CLEAN" | sed -n 's/^\* \(ci\|build\|chore\)[^:]*: \{0,1\}\(.*\)/- \2/p')
  others=$(printf '%s\n' "$COMMITS_CLEAN" | grep -vE '^\* (feat|fix|refactor|ci|build|chore)(\(|:|!)' | sed -n 's/^\* \(.*\)/- \1/p' || true)
  nfeat=$(printf '%s\n' "$feats" | sed '/^$/d' | wc -l | tr -d ' ')
  nfix=$(printf '%s\n' "$fixes" | sed '/^$/d' | wc -l | tr -d ' ')
  nref=$(printf '%s\n' "$refactors" | sed '/^$/d' | wc -l | tr -d ' ')
  ninfra=$(printf '%s\n' "$infra" | sed '/^$/d' | wc -l | tr -d ' ')
  nother=$(printf '%s\n' "$others" | sed '/^$/d' | wc -l | tr -d ' ')
  local summary="Esta release"
  [ "$nfeat" -gt 0 ] && parts+=("$nfeat novidade(s)")
  [ "$nfix" -gt 0 ] && parts+=("$nfix correção(ões)")
  [ "$nref" -gt 0 ] && parts+=("$nref refatoração(ões)")
  [ "$ninfra" -gt 0 ] && parts+=("$ninfra ajuste(s) de infra/CI")
  [ "$nother" -gt 0 ] && parts+=("$nother outra(s) mudança(s)")
  if [ ${#parts[@]} -gt 0 ]; then
    local feat_main fix_main
    feat_main=$(printf '%s\n' "$COMMITS_CLEAN" | sed -n 's/^\* feat[^:]*: \{0,1\}\(.*\)/\1/p' | head -1)
    fix_main=$(printf '%s\n' "$COMMITS_CLEAN" | sed -n 's/^\* fix[^:]*: \{0,1\}\(.*\)/\1/p' | head -1)
    if [ -n "$feat_main" ] && [ -n "$fix_main" ]; then
      echo "Esta release destaca ${feat_main} e inclui correções como ${fix_main}."
    elif [ -n "$feat_main" ]; then
      echo "Esta release destaca ${feat_main}."
    elif [ -n "$fix_main" ]; then
      echo "Esta release destaca correções como ${fix_main}."
    else
      local main
      main=$(printf '%s\n' "$COMMITS_CLEAN" | sed -n 's/^\* [a-z]*[^:]*: \{0,1\}\(.*\)/\1/p' | head -1)
      echo "Esta release destaca ${main}."
    fi
    echo
  fi
  [ -n "$feats" ] && { echo "### ✨ Novidades"; echo "$feats"; echo; }
  [ -n "$fixes" ] && { echo "### 🐛 Correções"; echo "$fixes"; echo; }
  [ -n "$refactors" ] && { echo "### ♻️ Refatoração"; echo "$refactors"; echo; }
  [ -n "$infra" ] && { echo "### 🔧 Infra/CI"; echo "$infra"; echo; }
  [ -n "$others" ] && { echo "### Outras mudanças"; echo "$others"; echo; }
}

NOTES=""
if NOTES=$(generate_with_llama) && [ -n "$(printf '%s' "$NOTES" | tr -d '[:space:]')" ]; then
  :
elif NOTES=$(generate_with_ollama) && [ -n "$(printf '%s' "$NOTES" | tr -d '[:space:]')" ]; then
  :
else
  NOTES=$(generate_deterministic)
fi

printf '%s\n' "$NOTES"
