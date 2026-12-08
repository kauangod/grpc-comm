#!/usr/bin/env bash
set -euo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"

demo_init '06 · Isolamento de dados sem commit (cenário 5)'

followers=()
for id in "${nodes[@]}"; do
  if [[ "$id" != "$leader" ]]; then
    followers+=("$id")
  fi
done
observer=${followers[0]}
returning=${followers[1]}
offline=${followers[2]}

step 'Gravar e confirmar um valor inicial nos quatro nós'
write_reply=$(client "$leader" SET saldo 10)
printf '%s\n' "$write_reply"
[[ "$write_reply" == "op=SET leader=$leader commit=1" ]] ||
  fail 'a operação inicial precisa confirmar no índice 1'
for id in "${nodes[@]}"; do
  wait_read "$id" saldo 10 1
done

step "Manter apenas o líder $leader e o seguidor $observer ativos"
# A escrita entra na janela de 450 ms desde os últimos Fetch dos dois nós
# desligados. Dois nós conseguem trocar a entrada, mas o commit exige três.
crash_node "$returning"
crash_node "$offline"
client_log="$data_dir/escrita-pendente.log"
(exec "$bin" client -node "$leader" -timeout 10s ADD saldo 7) >"$client_log" 2>&1 &
write_pid=$!
track_client "$write_pid"

replica_log="$data_dir/$observer/log.json"
replica_committed="$data_dir/$observer/committed.json"
entry="{\"index\":2,\"term\":$term,\"op\":\"ADD\",\"key\":\"saldo\",\"value\":7}"
step "Conferir no seguidor $observer a entrada recebida via FetchRequest sem commit"
wait_until 'a entrada do índice 2 aparecer no log do seguidor' grep -Fq -- "$entry" "$replica_log"
printf '  log.json        %s\n' "$(<"$replica_log")"
printf '  committed.json  %s\n' "$(<"$replica_committed")"
grep -Fxq -- "{\"index\":1,\"term\":$term,\"values\":{\"saldo\":10}}" "$replica_committed" ||
  fail 'o banco final do seguidor avançou sem quórum'
wait_read "$observer" saldo 10 1
kill -0 "$write_pid" 2>/dev/null || fail 'a escrita precisa continuar em espera antes de recuperar o quórum'

step "Religar $returning e verificar quando a mesma escrita se torna visível"
start_node "$returning"
if ! wait_client "$write_pid"; then
  cat -- "$client_log" >&2
  fail 'a escrita pendente não confirmou após a recuperação do quórum'
fi
write_reply=$(<"$client_log")
printf '%s\n' "$write_reply"
[[ "$write_reply" == "op=ADD leader=$leader commit=2" ]] ||
  fail 'o cliente precisa receber a confirmação do índice 2'
wait_read "$observer" saldo 17 2
printf '  committed.json  %s\n' "$(<"$replica_committed")"
grep -Fxq -- "{\"index\":2,\"term\":$term,\"values\":{\"saldo\":17}}" "$replica_committed" ||
  fail 'o banco final precisa aplicar o incremento confirmado'
printf '\nPASSOU · O seguidor leu saldo=10 com commit=1 e saldo=17 depois do commit=2.\n'
