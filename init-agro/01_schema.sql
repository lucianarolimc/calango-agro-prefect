-- Executado automaticamente na PRIMEIRA vez que o container postgres-agro sobe.
-- Banco "calango_agro": o resultado de cada dia, identificado pela data, para auditoria.

-- Uma linha por execução da coleta (sucesso ou falha)
CREATE TABLE IF NOT EXISTS coleta_execucao (
    flow_run_id  UUID PRIMARY KEY,           -- liga a linha à run do Prefect
    data_ref     DATE        NOT NULL,
    inicio       TIMESTAMPTZ NOT NULL,
    fim          TIMESTAMPTZ NOT NULL,
    municipios   INTEGER     NOT NULL,
    ok           INTEGER     NOT NULL,
    suspeitos    INTEGER     NOT NULL,
    falhas       INTEGER     NOT NULL,
    status       TEXT        NOT NULL CHECK (status IN ('sucesso', 'falha'))
);
CREATE INDEX IF NOT EXISTS ix_coleta_execucao_data ON coleta_execucao (data_ref);

-- Os dados coletados de cada município, incluindo a resposta ORIGINAL das duas APIs
CREATE TABLE IF NOT EXISTS coleta_municipio (
    flow_run_id           UUID NOT NULL REFERENCES coleta_execucao (flow_run_id),
    data_ref              DATE NOT NULL,
    municipio             TEXT NOT NULL,
    status                TEXT NOT NULL CHECK (status IN ('ok', 'suspeito', 'falha')),
    erro                  TEXT,
    chuva_30d_mm          NUMERIC(7, 1),
    chuva_prevista_7d_mm  NUMERIC(7, 1),
    temp_open_meteo_c     NUMERIC(5, 1),
    temp_openweather_c    NUMERIC(5, 1),
    diferenca_c           NUMERIC(5, 1),
    bruto_open_meteo      JSONB,
    bruto_openweather     JSONB,
    PRIMARY KEY (flow_run_id, municipio)
);
CREATE INDEX IF NOT EXISTS ix_coleta_municipio_data ON coleta_municipio (data_ref);

-- A decisão sobre cada apólice no dia, com os parâmetros usados no cálculo
CREATE TABLE IF NOT EXISTS decisao_apolice (
    data_ref              DATE    NOT NULL,
    apolice               TEXT    NOT NULL,
    municipio             TEXT    NOT NULL,
    decisao               TEXT    NOT NULL
        CHECK (decisao IN ('indenizacao', 'alerta', 'conferencia_manual', 'sem_evento')),
    valor_indenizacao     NUMERIC(14, 2) NOT NULL DEFAULT 0,
    motivo                TEXT,
    chuva_30d_mm          NUMERIC(7, 1),
    chuva_prevista_7d_mm  NUMERIC(7, 1),
    limite_chuva_mm       NUMERIC(7, 1)  NOT NULL,
    valor_segurado        NUMERIC(14, 2) NOT NULL,
    fator                 NUMERIC(5, 3)  NOT NULL,
    coleta_run_id         UUID NOT NULL REFERENCES coleta_execucao (flow_run_id),
    indenizacao_run_id    UUID NOT NULL,
    decidido_em           TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (data_ref, apolice)
);
