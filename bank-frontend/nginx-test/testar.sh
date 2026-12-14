#!/usr/bin/env bash
# Monta a imagem do frontend e confere o nginx contra servicos falsos. Precisa so do Docker.
set -euo pipefail
export MSYS_NO_PATHCONV=1 # Git Bash no Windows converteria os caminhos passados ao container
cd "$(dirname "$0")/.."

ID="nginx-test-$$"
limpar() {
  docker rm -f "$ID-web" "$ID-account" "$ID-transfer" "$ID-notification" "$ID-ocupa-ip" >/dev/null 2>&1 || true
  docker network rm "$ID" >/dev/null 2>&1 || true
  docker rmi "$ID" >/dev/null 2>&1 || true
}
trap limpar EXIT

FALHAS=0
conferir() { # descricao, texto esperado, texto obtido
  if [[ "$3" == *"$2"* ]]; then echo "ok    $1"; else echo "FALHA $1: esperado '$2', obtido '$3'"; FALHAS=1; fi
}
subir_servico() {
  docker create --name "$ID-$1" --network "$ID" --network-alias "$1" node:22-alpine node /servico.mjs "$1" >/dev/null
  docker cp -q nginx-test/servico-falso.mjs "$ID-$1:/servico.mjs"
  docker start "$ID-$1" >/dev/null
}
pedir() { docker exec "$ID-web" curl -s -m 10 "$@" || true; }
esperar() { # caminho, texto esperado na resposta
  for _ in $(seq 1 30); do [[ "$(pedir "http://localhost$1")" == *"$2"* ]] && return; sleep 1; done
}

docker build -q -t "$ID" . >/dev/null
docker network create "$ID" >/dev/null
subir_servico account
subir_servico transfer
# notification fica fora do ar de proposito: o nginx tem que subir assim mesmo
docker run -d --name "$ID-web" --network "$ID" -e ACCOUNT_SERVICE_URL=http://account:8080 \
  -e TRANSFER_SERVICE_URL=http://transfer:8080 -e NOTIFICATION_SERVICE_URL=http://notification:8080 "$ID" >/dev/null
esperar /api/accounts/1 account
esperar /api/transfers/1 transfer

conferir "configuracao valida" "successful" "$(docker exec "$ID-web" nginx -t 2>&1)"
conferir "login vai ao account-service" '"servico":"account","url":"/api/auth/login"' "$(pedir -X POST http://localhost/api/auth/login)"
conferir "query string preservada" '"url":"/api/accounts/1/statement?page=2&size=5"' "$(pedir 'http://localhost/api/accounts/1/statement?page=2&size=5')"
conferir "transferencias vao ao transfer-service" '"servico":"transfer","url":"/api/transfers/1"' "$(pedir http://localhost/api/transfers/1)"
conferir "token repassado" '"authorization":"Bearer abc"' "$(pedir -H 'Authorization: Bearer abc' http://localhost/api/transfers/1)"
conferir "IP acrescentado ao X-Forwarded-For" '"forwardedFor":"203.0.113.7, 127.0.0.1"' "$(pedir -H 'X-Forwarded-For: 203.0.113.7' http://127.0.0.1/api/accounts/1)"
conferir "protocolo original mantido" '"forwardedProto":"https"' "$(pedir -H 'X-Forwarded-Proto: https' http://localhost/api/accounts/1)"
conferir "WebSocket vai ao transfer-service" 'X-Servico: transfer/ws' "$(pedir -i -H 'Connection: Upgrade' -H 'Upgrade: websocket' http://localhost/ws)"
conferir "rota do Angular devolve o index.html" '<app-root>' "$(pedir http://localhost/transferencia/123/status)"
conferir "servico fora do ar da 502, sem derrubar o resto" 'HTTP/1.1 502' "$(pedir -i http://localhost/api/notifications/1)"
subir_servico notification
esperar /api/notifications/1 notification
conferir "servico que volta e encontrado sem reiniciar o nginx" '"servico":"notification"' "$(pedir http://localhost/api/notifications/1)"

# Um deploy troca o IP do servico.
ip() { docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$1"; }
IP_ANTIGO="$(ip "$ID-account")"
docker rm -f "$ID-account" >/dev/null
docker run -d --name "$ID-ocupa-ip" --network "$ID" node:22-alpine sleep 300 >/dev/null
subir_servico account
[[ "$(ip "$ID-account")" != "$IP_ANTIGO" ]] || { echo "FALHA o teste nao conseguiu trocar o IP"; FALHAS=1; }
esperar /api/accounts/1 account
conferir "servico com IP novo e encontrado" '"servico":"account"' "$(pedir http://localhost/api/accounts/1)"

exit "$FALHAS"
