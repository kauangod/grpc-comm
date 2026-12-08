#!/usr/bin/env bash
set -euo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"

demo_init '05 · Truncamento por divergência (cenário 4B)'

old_leader=$leader
old_term=$term
followers=()
for id in "${nodes[@]}"; do
  if [[ "$id" != "$old_leader" ]]; then
    followers+=("$id")
  fi
done

step 'Criar o mesmo prefixo confirmado nos quatro nós'
write_reply=$(client "$old_leader" SET base 10)
printf '%s\n' "$write_reply"
[[ "$write_reply" == "op=SET leader=$old_leader commit=1" ]] ||
  fail 'a operação inicial precisa confirmar no índice 1'
for id in "${nodes[@]}"; do
  wait_read "$id" base 10 1
done

step "Interromper os FetchRequest e gravar no líder $old_leader (termo $old_term)"
# O líder ainda considera ativos os seguidores vistos nos últimos 450 ms.
# Seguem desligados até o crash do líder, o que impede a replicação da escrita.
for id in "${followers[@]}"; do
  crash_node "$id"
done
client_log="$data_dir/escrita-divergente.log"
(exec "$bin" client -node "$old_leader" -timeout 5s SET divergente 99) >"$client_log" 2>&1 &
write_pid=$!
track_client "$write_pid"

old_log="$data_dir/$old_leader/log.json"
old_committed="$data_dir/$old_leader/committed.json"
entry="{\"index\":2,\"term\":$old_term,\"op\":\"SET\",\"key\":\"divergente\",\"value\":99}"
wait_until 'o líder gravar a entrada divergente no índice 2' grep -Fq -- "$entry" "$old_log"
crash_node "$old_leader"

printf '\n%s após o crash\n' "$old_leader"
printf '  log.json        %s\n' "$(<"$old_log")"
printf '  committed.json  %s\n' "$(<"$old_committed")"
grep -Fq -- "$entry" "$old_log" || fail 'o log do líder perdeu a entrada antes do reinício'
grep -Fxq -- "{\"index\":1,\"term\":$old_term,\"values\":{\"base\":10}}" "$old_committed" ||
  fail 'o banco final do líder precisa permanecer no índice 1'
if wait_client "$write_pid"; then
  fail 'o cliente recebeu confirmação de uma entrada sem quórum'
fi
printf '  cliente         %s\n' "$(<"$client_log")"
for id in "${followers[@]}"; do
  replica_log="$data_dir/$id/log.json"
  printf '  log de %s       %s\n' "$id" "$(<"$replica_log")"
  if grep -Fq -- '"key":"divergente"' "$replica_log"; then
    fail "a entrada divergente chegou a $id antes do crash"
  fi
done

step 'Religar os três seguidores e confirmar outra entrada no mesmo índice'
for id in "${followers[@]}"; do
  start_node "$id"
done
wait_leader "$((old_term + 1))"
wait_followers
[[ "$leader" != "$old_leader" && "$term" -gt "$old_term" ]] ||
  fail 'a eleição precisa produzir outro líder em termo maior'
status "$leader"
write_reply=$(client "$leader" SET correta 42)
printf '%s\n' "$write_reply"
[[ "$write_reply" == "op=SET leader=$leader commit=2" ]] ||
  fail 'a nova entrada precisa confirmar no índice que estava em disputa'
for id in "${followers[@]}"; do
  wait_read "$id" correta 42 2
done

step "Religar $old_leader com seu diretório original e conferir a correção via FetchRequest"
start_node "$old_leader"
wait_followers
recovered=$(status "$old_leader")
printf '%s\n' "$recovered"
[[ "$recovered" == "id=$old_leader role=follower term=$term commit="*" leader=$leader" ]] ||
  fail 'o antigo líder precisa retornar como seguidor do novo termo'
wait_read "$old_leader" correta 42 2
wait_missing "$old_leader" divergente 2
cmp -s -- "$old_log" "$data_dir/$leader/log.json" ||
  fail 'os logs do novo líder e do antigo líder ainda divergem'
if grep -Fq -- '"key":"divergente"' "$old_log"; then
  fail 'a entrada divergente continuou no log do antigo líder'
fi
printf '  log.json        %s\n' "$(<"$old_log")"
printf '  committed.json  %s\n' "$(<"$old_committed")"
printf '\nPASSOU · A entrada do termo %s foi substituída pela entrada confirmada no termo %s.\n' \
  "$old_term" "$term"
