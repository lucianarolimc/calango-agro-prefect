"""
Atividade 03 - Prefect (Calango Agro)
Pipeline de INDENIZAÇÃO: lê a coleta gravada e decide, para cada apólice, entre
indenização, alerta, conferência manual ou nada a fazer.
Não tem agendamento: é disparado por uma Automation quando a coleta termina com sucesso.
"""
from __future__ import annotations

from prefect import flow, get_run_logger, task
from prefect.runtime import flow_run

try:
    from flows.comum import chave_municipio, conectar, ler_carteira, normalizar_data
except ImportError:  # pragma: no cover
    from comum import chave_municipio, conectar, ler_carteira, normalizar_data

def brl(valor: float) -> str:
    """Formata no padrão brasileiro: 72000.0 -> 'R$ 72.000,00'."""
    return "R$ " + f"{valor:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


MARGEM_ALERTA = 1.20      # alerta: limite <= acumulado <= 1,2 x limite
PREVISAO_SECA_MM = 5.0    # ... e previsão de menos de 5 mm nos 7 dias


# ---------------------------------------------------------------------------
# 1. A regra de negócio: função pura, sem Prefect, fácil de testar
# ---------------------------------------------------------------------------
def decidir(apolice: dict, coleta: dict | None) -> dict:
    """Devolve a decisão de UMA apólice a partir da coleta do município dela."""
    limite = apolice["limite_chuva_mm"]
    decisao = {"apolice": apolice["apolice"], "municipio": chave_municipio(apolice),
               "limite_chuva_mm": limite, "valor_segurado": apolice["valor_segurado"],
               "fator": apolice["fator"], "chuva_30d_mm": None, "chuva_prevista_7d_mm": None,
               "decisao": "sem_evento", "valor_indenizacao": 0.0, "motivo": ""}

    # Item 8: município suspeito ou com falha -> conferência manual (sem indenização nem alerta)
    if coleta is None or coleta["status"] != "ok":
        status = coleta["status"] if coleta else "sem coleta"
        decisao.update(decisao="conferencia_manual",
                       motivo=f"município {status}: {coleta['erro'] if coleta else 'sem dados'}")
        return decisao

    acumulado = float(coleta["chuva_30d_mm"])
    previsto = float(coleta["chuva_prevista_7d_mm"])
    decisao.update(chuva_30d_mm=acumulado, chuva_prevista_7d_mm=previsto)

    if acumulado < limite:  # Item 6: gatilho atingido
        valor = round(apolice["valor_segurado"] * apolice["fator"], 2)
        decisao.update(decisao="indenizacao", valor_indenizacao=valor,
                       motivo=f"{acumulado} mm < limite {limite:g} mm")
    elif acumulado <= MARGEM_ALERTA * limite and previsto < PREVISAO_SECA_MM:  # Item 7
        decisao.update(decisao="alerta",
                       motivo=f"{acumulado} mm está a menos de 20% do limite e previsão de {previsto} mm")
    else:
        decisao["motivo"] = f"{acumulado} mm acima do gatilho"
    return decisao


# ---------------------------------------------------------------------------
# 2. Tasks de leitura e gravação no banco de auditoria
# ---------------------------------------------------------------------------
@task(name="carregar-coleta", retries=2, retry_delay_seconds=10)
def carregar_coleta(coleta_run_id: str | None, data_ref: str | None) -> tuple[str, str, dict]:
    """Acha a coleta de referência (a que disparou, ou a última com sucesso da data)."""
    with conectar() as conn, conn.cursor() as cur:
        if coleta_run_id:
            cur.execute("SELECT flow_run_id, data_ref, status FROM coleta_execucao WHERE flow_run_id = %s",
                        (coleta_run_id,))
        else:
            cur.execute("""SELECT flow_run_id, data_ref, status FROM coleta_execucao
                           WHERE data_ref = %s AND status = 'sucesso' ORDER BY fim DESC LIMIT 1""",
                        (normalizar_data(data_ref),))
        execucao = cur.fetchone()
        if execucao is None:
            raise ValueError(f"Nenhuma coleta encontrada (run={coleta_run_id}, data={data_ref})")
        run_id, data, status = str(execucao[0]), execucao[1].isoformat(), execucao[2]
        if status != "sucesso":
            raise ValueError(f"A coleta {run_id} terminou com '{status}': indenização não pode rodar")

        cur.execute("""SELECT municipio, status, erro, chuva_30d_mm, chuva_prevista_7d_mm
                       FROM coleta_municipio WHERE flow_run_id = %s""", (run_id,))
        colunas = [c.name for c in cur.description]
        por_municipio = {linha[0]: dict(zip(colunas, linha)) for linha in cur.fetchall()}
    return run_id, data, por_municipio


@task(name="gravar-decisoes", retries=2, retry_delay_seconds=10)
def gravar_decisoes(data_ref: str, coleta_run_id: str, decisoes: list[dict]) -> None:
    with conectar() as conn, conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO decisao_apolice
                   (data_ref, apolice, municipio, decisao, valor_indenizacao, motivo, chuva_30d_mm,
                    chuva_prevista_7d_mm, limite_chuva_mm, valor_segurado, fator,
                    coleta_run_id, indenizacao_run_id, decidido_em)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, now())
               ON CONFLICT (data_ref, apolice) DO UPDATE SET
                   decisao = EXCLUDED.decisao, valor_indenizacao = EXCLUDED.valor_indenizacao,
                   motivo = EXCLUDED.motivo, chuva_30d_mm = EXCLUDED.chuva_30d_mm,
                   chuva_prevista_7d_mm = EXCLUDED.chuva_prevista_7d_mm,
                   coleta_run_id = EXCLUDED.coleta_run_id,
                   indenizacao_run_id = EXCLUDED.indenizacao_run_id, decidido_em = now()""",
            [(data_ref, d["apolice"], d["municipio"], d["decisao"], d["valor_indenizacao"], d["motivo"],
              d["chuva_30d_mm"], d["chuva_prevista_7d_mm"], d["limite_chuva_mm"], d["valor_segurado"],
              d["fator"], coleta_run_id, str(flow_run.id)) for d in decisoes],
        )


# ---------------------------------------------------------------------------
# 3. O flow
# ---------------------------------------------------------------------------
@flow(name="indenizacao", description="Calcula indenizações, alertas e a lista de conferência manual")
def indenizacao(coleta_run_id: str | None = None, data_ref: str | None = None) -> dict:
    logger = get_run_logger()
    run_coleta, data, coleta = carregar_coleta(coleta_run_id, data_ref)
    logger.info("Data de referência %s | coleta %s | %d municípios", data, run_coleta, len(coleta))

    decisoes = [decidir(a, coleta.get(chave_municipio(a))) for a in ler_carteira()]
    gravar_decisoes(data, run_coleta, decisoes)

    grupos = {k: [d for d in decisoes if d["decisao"] == k]
              for k in ("indenizacao", "alerta", "conferencia_manual", "sem_evento")}
    for d in grupos["indenizacao"]:
        logger.info("INDENIZAÇÃO %s %-24s %15s  (%s)", d["apolice"], d["municipio"],
                    brl(d["valor_indenizacao"]), d["motivo"])
    for d in grupos["alerta"]:
        logger.warning("ALERTA      %s %-24s %s", d["apolice"], d["municipio"], d["motivo"])
    for d in grupos["conferencia_manual"]:
        logger.warning("CONFERIR    %s %-24s %s", d["apolice"], d["municipio"], d["motivo"])

    total = sum(d["valor_indenizacao"] for d in grupos["indenizacao"])
    logger.info("Resumo %s: %d indenizações (%s), %d alertas, %d para conferência, %d sem evento",
                data, len(grupos["indenizacao"]), brl(total), len(grupos["alerta"]),
                len(grupos["conferencia_manual"]), len(grupos["sem_evento"]))
    return {"data_ref": data, "total_indenizacoes": total, **{k: len(v) for k, v in grupos.items()}}


if __name__ == "__main__":
    indenizacao()
