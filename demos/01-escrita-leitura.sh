#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"

demo_init '01 · Escrita normal e leitura distribuída'

step "Enviar SET saldo 42 ao líder $leader"
write_commit "$leader" SET saldo 42

step 'Consultar saldo em cada nó e exigir valor 42 no commit 1'
for id in "${nodes[@]}"; do
  wait_read "$id" saldo 42 1
done

printf '\nPASSOU · O SET foi confirmado pelo líder e o GET retornou o mesmo valor nos quatro nós.\n'
