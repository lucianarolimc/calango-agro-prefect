#!/usr/bin/env bash
# =====================================================================
# Calango Agro - atalhos para subir e operar o projeto
# Uso: ./calango.sh <comando>
# =====================================================================
set -euo pipefail
cd "$(dirname "$0")"

SERVER="docker compose -f docker-compose.server.yaml"
WORKERS="docker compose -f docker-compose.workers.yaml"

checar_env() {
  if [ ! -f .env ]; then
    cp .env.example .env
    echo "Criei o arquivo .env a partir do .env.example."
    echo "Abra o .env, troque 'troque-esta-senha' nas DUAS linhas e rode o comando de novo."
    exit 1
  fi
  if grep -q "troque-esta-senha" .env; then
    echo "O .env ainda tem 'troque-esta-senha'. Troque a senha nas DUAS linhas e rode de novo."
    exit 1
  fi
}

subir() {
  checar_env
  echo "==> Subindo o servidor (Prefect + bancos) e esperando ficar healthy..."
  $SERVER up -d --wait
  echo "==> Subindo 2 workers..."
  $WORKERS up -d --build --scale worker=2
  echo "==> Servidor e workers no ar. Interface: http://localhost:4200"
}

testes() { $WORKERS run --rm deploy python -m pytest -q -p no:anyio; }
secret() { $WORKERS run --rm deploy python scripts/criar_secret.py; }
deploy() { $WORKERS run --rm deploy; }

case "${1:-}" in
  iniciar)
    subir
    echo "==> Rodando os testes da regra de negócio..."
    testes
    echo "==> Cadastrando a API key do OpenWeatherMap no Secret Block..."
    secret
    echo "==> Criando deployments, agendamento e Automation..."
    deploy
    echo
    echo "Pronto. Para rodar a coleta agora: ./calango.sh coletar"
    ;;
  subir)     subir ;;
  testes)    testes ;;
  secret)    secret ;;
  deploy)    deploy ;;
  coletar)
    $WORKERS run --rm deploy prefect deployment run coleta-climatica/diaria
    echo "Acompanhe a coleta e a indenização em Runs: http://localhost:4200/runs"
    ;;
  auditoria) shift; ./scripts/auditoria.sh "$@" ;;
  status)    $SERVER ps; $WORKERS ps ;;
  parar)     $WORKERS down; $SERVER down ;;
  limpar)
    read -r -p "Isso apaga os bancos (Prefect e auditoria) e a imagem dos workers. Continuar? [s/N] " r
    [ "$r" = "s" ] || [ "$r" = "S" ] || { echo "Cancelado."; exit 0; }
    $WORKERS down
    $SERVER down -v
    docker image rm calango-agro-worker:latest 2>/dev/null || true
    echo "Tudo apagado."
    ;;
  *)
    cat <<'AJUDA'
Uso: ./calango.sh <comando>

  iniciar     sobe tudo, roda os testes, cadastra a API key e faz o deploy
  coletar     roda a coleta agora (a indenização é disparada sozinha)
  auditoria   mostra o resultado gravado de um dia: ./calango.sh auditoria 2026-12-18
  status      mostra os containers do servidor e dos workers
  parar       para tudo (mantém os dados)
  limpar      para tudo e apaga os bancos e a imagem dos workers

Comandos avulsos: subir, testes, secret, deploy
AJUDA
    ;;
esac
