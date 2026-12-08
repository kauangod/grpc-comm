# Funções compartilhadas pelos seis cenários de demonstração.

demo_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
nodes=(n1 n2 n3 n4)
peers='n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003,n4=127.0.0.1:7004'
declare -A pids=() client_pids=()
leader=''
term=0

step() {
  printf '\n=== %s ===\n' "$*"
}

fail() {
  printf '\nFALHA · %s\n' "$*" >&2
  exit 1
}

demo_cleanup() {
  local result=$? id pid
  # O EXIT também pode ocorrer enquanto um filho ainda está iniciando.
  for pid in "${pids[@]}" "${!client_pids[@]}"; do
    kill -KILL "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  rm -f -- "$bin"

  if (( result != 0 )); then
    for id in "${nodes[@]}"; do
      if [[ -s "$data_dir/$id/node.log" ]]; then
        printf '\nÚltimas linhas de %s\n' "$id" >&2
        tail -n 8 "$data_dir/$id/node.log" >&2
      fi
    done
  fi
  printf '\nEstados e logs da demonstração em %s\n' "$data_dir"
}

demo_init() {
  local title=$1 id port
  step "$title"
  data_dir=$(mktemp -d "${TMPDIR:-/tmp}/grpc-comm-demo.XXXXXX")
  bin="$data_dir/grpc-comm"
  trap demo_cleanup EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
  trap 'exit 129' HUP

  for id in "${nodes[@]}"; do
    port="700${id#n}"
    if ( : >"/dev/tcp/127.0.0.1/$port" ) 2>/dev/null; then
      fail "porta $port ocupada. Execute um cenário por vez com as quatro portas livres."
    fi
  done

  (cd -- "$demo_root" && go build -o "$bin" .) || fail 'a compilação do grpc-comm falhou'
  for id in "${nodes[@]}"; do
    start_node "$id"
  done
  wait_leader
  wait_followers
}

start_node() {
  local id=$1 port="700${1#n}"
  local log_file="$data_dir/$id/node.log" first_line
  [[ ! ${pids[$id]+sim} ]] || fail "$id já está em execução"
  mkdir -p -- "$data_dir/$id"
  touch -- "$log_file"
  first_line=$(( $(wc -l <"$log_file") + 1 ))
  "$bin" node -id "$id" -port "$port" -data "$data_dir/$id" -peers "$peers" \
    >>"$log_file" 2>&1 &
  pids[$id]=$!
  wait_until "$id iniciar e abrir a porta $port" node_listening "$id" "$log_file" "$first_line"
  printf '  %s iniciou (PID %s, porta %s)\n' "$id" "${pids[$id]}" "$port"
}

node_listening() {
  local id=$1 log_file=$2 first_line=$3
  kill -0 "${pids[$id]}" 2>/dev/null || fail "$id encerrou durante a inicialização"
  tail -n "+$first_line" "$log_file" | grep -F "nó $id ouvindo em " >/dev/null
}

end_node() {
  local id=$1 signal=$2 pid=${pids[$1]}
  kill "-$signal" "$pid" || fail "não foi possível enviar SIG$signal para $id"
  wait "$pid" 2>/dev/null || true
  unset 'pids[$id]'
  printf '  %s encerrou (SIG%s)\n' "$id" "$signal"
}

stop_node() {
  end_node "$1" TERM
}

crash_node() {
  end_node "$1" KILL
}

track_client() {
  client_pids[$1]=1
}

wait_client() {
  local pid=$1 result=0
  wait "$pid" || result=$?
  unset 'client_pids[$pid]'
  return "$result"
}

client() {
  local id=$1
  shift
  "$bin" client -node "$id" -timeout "${CLIENT_TIMEOUT:-3s}" "$@"
}

status() {
  CLIENT_TIMEOUT=350ms client "$1" status
}

wait_until() {
  local description=$1 deadline=$((SECONDS + 12))
  shift
  until "$@"; do
    (( SECONDS < deadline )) || fail "tempo esgotado ao aguardar $description"
    sleep 0.05
  done
}

wait_leader() {
  wait_until 'eleição de um líder' find_leader "${1:-1}"
}

find_leader() {
  local min_term=$1 id reply
  for id in "${nodes[@]}"; do
    [[ ${pids[$id]+sim} ]] || continue
    reply=$(status "$id" 2>/dev/null) || continue
    if [[ $reply =~ ^id=$id\ role=leader\ term=([0-9]+)\ commit=[0-9]+\ leader=$id$ ]] &&
       (( BASH_REMATCH[1] >= min_term )); then
      leader=$id
      term=${BASH_REMATCH[1]}
      printf '  %s\n' "$reply"
      return 0
    fi
  done
  return 1
}

wait_followers() {
  local id
  for id in "${nodes[@]}"; do
    [[ $id != "$leader" && ${pids[$id]+sim} ]] || continue
    wait_until "$id reconhecer $leader no termo $term" follows_leader "$id"
  done
  # O primeiro Fetch que revela o termo pode não contar como atividade.
  sleep 0.2
}

follows_leader() {
  local id=$1 reply
  reply=$(status "$id" 2>/dev/null) || return 1
  [[ $reply == "id=$id role=follower term=$term commit="*" leader=$leader" ]] || return 1
  printf '  %s\n' "$reply"
}

write_commit() {
  local reply
  reply=$(client "$@") || fail "escrita sem confirmação em $1"
  [[ $reply =~ \ commit=([1-9][0-9]*)$ ]] || fail "índice de commit ausente em $reply"
  printf '  %s\n' "$reply"
}

wait_read() {
  local id=$1 key=$2 value=$3 index=$4
  wait_until "$id ler $key=$value em commit=$index" read_matches "$id" "$key" "$value" true "$index"
}

wait_missing() {
  local id=$1 key=$2 index=$3
  wait_until "$id reportar $key ausente em commit=$index" read_matches "$id" "$key" 0 false "$index"
}

read_matches() {
  local id=$1 key=$2 value=$3 found=$4 index=$5 reply
  reply=$(CLIENT_TIMEOUT=350ms client "$id" GET "$key" 2>/dev/null) || return 1
  [[ $reply == "key=$key value=$value found=$found commit=$index" ]] || return 1
  printf '  %s  %s\n' "$id" "$reply"
}
