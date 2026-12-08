#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"

demo_init '04 · Recuperação de uma réplica desatualizada via FetchRequest'

step 'Confirmar uma escrita inicial nos quatro nós'
write_commit "$leader" SET estoque 10
replica=''
for id in "${nodes[@]}"; do
  wait_read "$id" estoque 10 1
  if [[ "$id" != "$leader" ]]; then
    replica=$id
  fi
done
replica_log="$data_dir/$replica/log.json"
replica_db="$data_dir/$replica/committed.json"
cp -- "$replica_log" "$data_dir/log-antes.json"
cp -- "$replica_db" "$data_dir/committed-antes.json"

step "Desligar o seguidor $replica no commit 1 e gravar duas operações com três nós ativos"
stop_node "$replica"
if client "$replica" status > /dev/null 2>&1; then
  fail "$replica ainda responde após o desligamento"
fi
write_commit "$leader" ADD estoque 5
write_commit "$leader" SET recuperado 7
for id in "${nodes[@]}"; do
  [[ "$id" != "$replica" ]] || continue
  wait_read "$id" estoque 15 3
  wait_read "$id" recuperado 7 3
done
cmp -s -- "$replica_log" "$data_dir/log-antes.json" || fail "o log de $replica mudou com o processo desligado"
cmp -s -- "$replica_db" "$data_dir/committed-antes.json" || fail "o banco final de $replica mudou com o processo desligado"
printf '%s desligado · log.json = ' "$replica"
cat -- "$replica_log"
printf '%s desligado · committed.json = ' "$replica"
cat -- "$replica_db"

step "Religar $replica com o mesmo diretório e aguardar o seguidor buscar as entradas 2 e 3 via FetchRequest"
start_node "$replica"
wait_followers
wait_read "$replica" estoque 15 3
wait_read "$replica" recuperado 7 3
cmp -s -- "$replica_log" "$data_dir/$leader/log.json" || fail "o log de $replica diverge do líder"
cmp -s -- "$replica_db" "$data_dir/$leader/committed.json" || fail "o banco final de $replica diverge do líder"
client "$replica" status
printf '%s recuperado · log.json = ' "$replica"
cat -- "$replica_log"
printf '%s recuperado · committed.json = ' "$replica"
cat -- "$replica_db"

printf '\nPASSOU · A réplica voltou no mesmo diretório, alcançou o commit 3 e convergiu com o líder.\n'
