#!/usr/bin/env bash
# Mostra o resultado gravado de um dia: a coleta (por município) e a decisão de cada apólice.
# Uso: ./scripts/auditoria.sh 2026-12-11      (sem data = hoje em São Paulo)
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a
DATA=${1:-$(TZ=America/Sao_Paulo date +%F)}

docker compose -f docker-compose.server.yaml exec -T postgres-agro \
  psql -U "$AGRO_DB_USER" -d calango_agro -v data="$DATA" <<'SQL'
\echo '===== Execuções da coleta no dia'
SELECT flow_run_id, status, municipios, ok, suspeitos, falhas,
       to_char(fim AT TIME ZONE 'America/Sao_Paulo', 'HH24:MI:SS') AS fim_sp
FROM coleta_execucao WHERE data_ref = :'data' ORDER BY fim;

\echo '===== Dados coletados por município (última coleta com sucesso)'
SELECT municipio, status, chuva_30d_mm, chuva_prevista_7d_mm,
       temp_open_meteo_c AS t_om, temp_openweather_c AS t_owm, diferenca_c, erro
FROM coleta_municipio
WHERE flow_run_id = (SELECT flow_run_id FROM coleta_execucao
                     WHERE data_ref = :'data' AND status = 'sucesso' ORDER BY fim DESC LIMIT 1)
ORDER BY CASE status WHEN 'falha' THEN 0 WHEN 'suspeito' THEN 1 ELSE 2 END, municipio;

\echo '===== Decisão sobre cada apólice'
SELECT apolice, municipio, decisao, valor_indenizacao, chuva_30d_mm, limite_chuva_mm, motivo
FROM decisao_apolice WHERE data_ref = :'data'
ORDER BY decisao, apolice;

\echo '===== Totais'
SELECT decisao, count(*) AS apolices, sum(valor_indenizacao) AS total_r$
FROM decisao_apolice WHERE data_ref = :'data' GROUP BY decisao ORDER BY decisao;
SQL
