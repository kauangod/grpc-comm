#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"

demo_init '02 · Eleição automática após a queda do líder'
former_leader=$leader
former_term=$term

step 'Confirmar uma escrita com o líder original e aguardar as quatro cópias'
client "$former_leader" status
write_commit "$former_leader" SET antes 10
for id in "${nodes[@]}"; do
  wait_read "$id" antes 10 1
done

step "Derrubar o líder $former_leader e aguardar a eleição automática com três nós"
crash_node "$former_leader"
if client "$former_leader" status > /dev/null 2>&1; then
  fail "$former_leader ainda responde após a queda"
fi
wait_leader "$((former_term + 1))"
[[ "$leader" != "$former_leader" && "$term" -gt "$former_term" ]] ||
  fail "a eleição não produziu outro líder em termo maior que $former_term"
wait_followers
printf 'Líder anterior %s (termo %s) → novo líder %s (termo %s)\n' \
  "$former_leader" "$former_term" "$leader" "$term"
client "$leader" status

step "Confirmar outra escrita em $leader e verificar as duas chaves nos três nós ativos"
write_commit "$leader" SET depois 20
for id in "${nodes[@]}"; do
  [[ "$id" != "$former_leader" ]] || continue
  wait_read "$id" antes 10 2
  wait_read "$id" depois 20 2
done

printf '\nPASSOU · O cluster elegeu outro líder em termo maior e continuou confirmando escritas.\n'
