#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

data_dir="$PWD/data"
build_dir=$(mktemp -d /tmp/grpc-comm-demo.XXXXXX)
bin="$build_dir/grpc-comm"
peers='n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003,n4=127.0.0.1:7004'
nodes=(n1 n2 n3 n4)
pids=()

cleanup() {
  local pid
  for pid in "${pids[@]}"; do
    kill "$pid" 2>/dev/null || true
  done
  for pid in "${pids[@]}"; do
    wait "$pid" 2>/dev/null || true
  done
  rm -f -- "$bin"
  rmdir -- "$build_dir"
  printf '\nArquivos da demonstração em %s\n' "$data_dir"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

go build -o "$bin" .

for id in "${nodes[@]}"; do
  mkdir -p -- "$data_dir/$id"
  "$bin" node -id "$id" -port "700${id#n}" -data "$data_dir/$id" -peers "$peers" \
    >>"$data_dir/$id/node.log" 2>&1 &
  pids+=("$!")
done

check_nodes() {
  local i
  for i in "${!pids[@]}"; do
    if ! kill -0 "${pids[i]}" 2>/dev/null; then
      printf '\nO nó %s encerrou durante a demonstração.\n' "${nodes[i]}" >&2
      tail -n 20 "$data_dir/${nodes[i]}/node.log" >&2
      return 1
    fi
  done
}

status() {
  "$bin" client -timeout 400ms -node "$1" status
}

leader=''
for attempt in {1..25}; do
  check_nodes
  for id in "${nodes[@]}"; do
    reply=$(status "$id" 2>/dev/null) || continue
    if [[ "$reply" == *' role=leader '* ]]; then
      leader=$id
      break 2
    fi
  done
  sleep 0.2
done

if [[ -z "$leader" ]]; then
  echo 'Nenhum líder eleito. Confira os logs dos nós.' >&2
  exit 1
fi

wait_state() {
  local id=$1 index=$2 attempt reply
  for attempt in {1..25}; do
    check_nodes
    if reply=$(status "$id" 2>/dev/null) &&
       [[ "$reply" == *" leader=$leader" ]] &&
       [[ -z "$index" || "$reply" == *" commit=$index "* ]]; then
      return 0
    fi
    sleep 0.2
  done
  if [[ -z "$index" ]]; then
    printf '%s não reconheceu o líder %s\n' "$id" "$leader" >&2
  else
    printf '%s não chegou a commit=%s com líder %s\n' "$id" "$index" "$leader" >&2
  fi
  return 1
}

show_state() {
  local label=$1 index=${2-} id file
  printf '\n=== %s ===\n' "$label"
  for id in "${nodes[@]}"; do
    wait_state "$id" "$index"
    status "$id"
    for file in meta.json log.json committed.json; do
      printf '  %s  ' "$file"
      cat "$data_dir/$id/$file"
    done
  done
}

write_and_show() {
  local op=$1 value=$2 reply
  reply=$("$bin" client -node "$leader" "$op" a "$value")
  printf '%s\n' "$reply"
  if [[ "$reply" =~ [[:space:]]commit=([1-9][0-9]*)$ ]]; then
    show_state "Depois de $op a $value" "${BASH_REMATCH[1]}"
  else
    printf 'Índice de commit ausente na resposta de %s\n' "$op" >&2
    return 1
  fi
}

show_state 'Cluster eleito, antes das escritas'
sleep 0.3

write_and_show SET 1
write_and_show ADD 2

printf '\n=== GET a nos quatro nós ===\n'
for id in "${nodes[@]}"; do
  printf '%s  ' "$id"
  "$bin" client -node "$id" GET a
done

printf '\n=== Log do processo líder (%s) ===\n' "$leader"
tail -n 20 "$data_dir/$leader/node.log"
