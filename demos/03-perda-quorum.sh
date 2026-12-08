#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"

demo_init '03 · Bloqueio de escrita por perda de quórum'

step 'Confirmar o SET inicial com quórum e aguardar o commit 1 nos quatro nós'
write_commit "$leader" SET existente 10
followers=()
for id in "${nodes[@]}"; do
  wait_read "$id" existente 10 1
  if [[ "$id" != "$leader" ]]; then
    followers+=("$id")
  fi
done
survivor=${followers[2]}
leader_log="$data_dir/$leader/log.json"
leader_db="$data_dir/$leader/committed.json"
cp -- "$leader_log" "$data_dir/log-antes.json"
cp -- "$leader_db" "$data_dir/committed-antes.json"

step "Desligar ${followers[0]} e ${followers[1]} para deixar apenas $leader e $survivor ativos"
for id in "${followers[@]:0:2}"; do
  stop_node "$id"
  if client "$id" status > /dev/null 2>&1; then
    fail "$id ainda responde após o desligamento"
  fi
done
printf 'Nós ativos: 2. Quórum exigido: 3.\n'
# A última atividade de um seguidor expira no líder após 450 ms.
sleep 0.6
reply=$(client "$leader" status)
printf '%s\n' "$reply"
[[ "$reply" == "id=$leader role=leader term=$term commit=1 leader=$leader" ]] ||
  fail "$leader deveria continuar líder no commit 1"
client "$survivor" status

step "Enviar SET recusada 99 ao líder $leader"
if reply=$(client "$leader" SET recusada 99 2>&1); then
  fail "o líder confirmou uma escrita com dois nós ativos: $reply"
fi
printf '%s\n' "$reply"
[[ "$reply" == *'code = Unavailable desc = sem quórum ativo, comando não gravado'* ]] ||
  fail 'o cliente deveria receber a recusa explícita por falta de quórum'

step 'Verificar que a escrita recusada ficou ausente e que o commit permaneceu em 1'
wait_missing "$leader" recusada 1
wait_missing "$survivor" recusada 1
cmp -s -- "$leader_log" "$data_dir/log-antes.json" || fail 'o log do líder mudou'
cmp -s -- "$leader_db" "$data_dir/committed-antes.json" || fail 'o banco final do líder mudou'
printf 'Log e banco final do líder mantiveram o estado anterior.\n'

printf '\nPASSOU · Com dois nós ativos, o líder recusou a escrita por falta de quórum.\n'
