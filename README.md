# Calango Agro — Monitoramento climático com Prefect (Atividade 03)

Pipeline orquestrado no **Prefect 3.7.6** que, todo dia às 06:00 (America/Sao_Paulo), coleta para cada
município da carteira a chuva acumulada (30 dias), a chuva prevista (7 dias) e a temperatura atual em duas
fontes independentes (Open-Meteo e OpenWeatherMap). Quando a coleta termina com sucesso, uma **Automation**
dispara o pipeline de indenização, que decide para cada apólice entre indenização, alerta, conferência
manual ou nada a fazer. Tudo fica gravado por data num banco de auditoria.

## Estrutura

```
atividade03/
├── docker-compose.server.yaml   # Prefect server + Postgres do Prefect + Postgres de auditoria
├── docker-compose.workers.yaml  # workers (imagem própria) + serviço "deploy"
├── Dockerfile                   # imagem dos workers: Prefect 3.7.6 + flows + carteira
├── requirements.txt
├── .env.example                 # modelo do .env (o .env não vai para o Git)
├── deploy.py                    # work pool, 2 deployments, agendamento e Automation
├── dados/carteira.csv           # 40 apólices em 20 municípios
├── flows/
│   ├── comum.py                 # carteira, datas, conexão com o banco
│   ├── coleta.py                # flow coleta-climatica
│   └── indenizacao.py           # flow indenizacao
├── init-agro/01_schema.sql      # tabelas de auditoria
├── scripts/
│   ├── criar_secret.py          # cria o Secret Block sem a chave passar por arquivo
│   └── auditoria.sh             # mostra o resultado gravado de um dia
├── tests/test_regras.py         # testes da regra de indenização/alerta
└── evidencias/                  # prints e evidencias.pdf
```

## Como subir e executar

Pré-requisitos: Docker com Compose v2 (no Windows, use o terminal do Ubuntu no WSL2) e uma API key do
OpenWeatherMap (chaves novas podem levar até 2 horas para ativar).

```bash
cp .env.example .env            # e troque a senha do banco de auditoria nas DUAS linhas
alias dcs='docker compose -f docker-compose.server.yaml'
alias dcw='docker compose -f docker-compose.workers.yaml'

# 1) servidor
dcs up -d && dcs ps                                  # UI em http://localhost:4200

# 2) workers (2 réplicas no work pool calango-agro)
dcw up -d --build --scale worker=2

# 3) Secret Block com a API key (digitada, não fica em arquivo)
dcw run --rm deploy python scripts/criar_secret.py

# 4) deployments + agendamento + Automation
dcw run --rm deploy

# 5) rodar a coleta agora (a indenização é disparada sozinha)
dcw run --rm deploy prefect deployment run coleta-climatica/diaria

# 6) auditoria de um dia
./scripts/auditoria.sh 2026-12-11
```

Testes da regra de negócio: `dcw run --rm deploy python -m pytest -q`.

## Arquitetura

```
                 ┌──────────────── docker-compose.server.yaml ────────────────┐
  navegador ───► │ prefect-server :4200  ──►  postgres (metadados do Prefect) │
                 │   API + UI + scheduler + Automations                        │
                 │ postgres-agro :5433  (auditoria: coleta e decisões por dia) │
                 └───────────▲───────────────────────────────▲─────────────────┘
                             │ pede trabalho ao work pool    │ grava / lê
                 ┌───────────┴──── docker-compose.workers.yaml ───────────────┐
                 │ worker 1 … N  (imagem com flows + carteira.csv)            │
                 │   coleta-climatica:  .map() por município ─► Open-Meteo     │
                 │                                           ─► OpenWeatherMap │
                 │   indenizacao:       lê a coleta e grava as decisões        │
                 └────────────────────────────────────────────────────────────┘

 06:00 SP ─► coleta-climatica ──Completed──► Automation ──► indenizacao(coleta_run_id)
                       └──Failed (>20% de falhas)──► nada é disparado
```

* **Prefect server** guarda deployments, agendamentos, runs, logs, Secret Block e Automations.
* **Work pool `calango-agro`** (tipo process): os workers da imagem própria buscam runs nele. Qualquer
  worker pode executar qualquer flow, em qualquer máquina que alcance o server.
* **postgres-agro** é o armazenamento compartilhado: a coleta grava, a indenização lê, mesmo rodando em
  containers diferentes. Entre os dois flows trafega apenas o ID da run de coleta.

## Problema → decisão

| Problema | Decisão | Por quê |
|---|---|---|
| Não termina a tempo (consultas em série; meta de 400 municípios) | Uma task por município com `.map()`, rodando em paralelo no `ThreadPoolTaskRunner(max_workers=16)`; as duas fontes são consultadas ao mesmo tempo | As capturas passam o tempo esperando rede: rodar 16 de cada vez reduz o tempo total em ~16×, e o número é configurável |
| Um erro para tudo | Cada município é uma task isolada, com 3 retries para erros temporários. O flow avalia o estado de cada future: município que falhou vira "falha" e segue. Só se mais de 20% falharem a coleta termina em Failed | Falha pontual não derruba o dia; falha geral (API fora, chave inválida) aparece como erro e não gera pagamento |
| Dados perdidos (notebook desligado) | Agendamento no Prefect server (cron 06:00, America/Sao_Paulo); workers em containers com `restart: always`, podendo rodar em várias máquinas | O agendamento não depende de uma máquina específica, e qualquer worker do pool executa |
| Pagamento indevido (estação com 0 mm) | Duas fontes independentes; diferença de temperatura > 3 °C marca o município como suspeito; suspeitos e falhas vão para conferência manual, sem indenização | Um sensor com defeito não gera pagamento automático |
| Sem prova | Banco de auditoria com a resposta original das duas APIs, os valores calculados, os parâmetros da apólice e a decisão, tudo por data e ligado ao ID da run do Prefect | É possível mostrar exatamente quais dados foram usados em qualquer dia |
| Chave exposta | Secret Block no Prefect (criado com `getpass`, nunca em arquivo); `.env` no `.gitignore` e no `.dockerignore`; erros HTTP tratados sem `raise_for_status()` e com `from None`, para a URL com a chave nunca aparecer em log | A chave só existe no server e na memória da task |

## Evidências

Os prints estão em `evidencias/evidencias.pdf`.

> ⚠️ Nunca coloque a API key em arquivo do repositório.
