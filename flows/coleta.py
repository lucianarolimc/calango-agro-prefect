"""
Atividade 03 - Prefect (Calango Agro)
Pipeline de COLETA: para cada município da carteira, busca a chuva (Open-Meteo) e a
temperatura atual nas duas fontes (Open-Meteo e OpenWeatherMap), em paralelo.
Agendado todo dia às 06:00 (America/Sao_Paulo).
"""
from __future__ import annotations

import os
from datetime import date, datetime

import requests
from psycopg.types.json import Jsonb
from prefect import flow, get_run_logger, task, unmapped
from prefect.blocks.system import Secret
from prefect.runtime import flow_run
from prefect.task_runners import ThreadPoolTaskRunner

try:  # rodando como pacote (python -m) ou pelo worker (entrypoint flows/coleta.py)
    from flows.comum import TZ, conectar, hoje_sp, ler_carteira, municipios_da_carteira
except ImportError:  # pragma: no cover
    from comum import TZ, conectar, hoje_sp, ler_carteira, municipios_da_carteira

OPEN_METEO_URL = os.getenv("OPEN_METEO_URL", "https://api.open-meteo.com/v1/forecast")
OPENWEATHER_URL = os.getenv("OPENWEATHER_URL", "https://api.openweathermap.org/data/2.5/weather")
SECRET_OPENWEATHER = "openweather-api-key"  # nome do Secret Block (o VALOR fica só no Prefect)
DIFERENCA_MAX_C = 3.0  # acima disso as duas fontes discordam -> município suspeito


# ---------------------------------------------------------------------------
# 1. Chamada HTTP segura: a mensagem de erro NUNCA contém a URL (que teria a chave)
# ---------------------------------------------------------------------------
class ErroAPI(Exception):
    """Falha temporária (timeout, HTTP 5xx, 429): vale a pena tentar de novo."""


class ErroPermanente(ErroAPI):
    """Chave inválida, recurso inexistente ou dado incompleto: tentar de novo não resolve."""


def _get_json(url: str, params: dict, fonte: str, municipio: str) -> dict:
    try:
        resposta = requests.get(url, params=params, timeout=20)
    except requests.RequestException as exc:
        # A mensagem original do requests traz a URL completa (com a appid).
        # "from None" descarta a exceção original, e com ela a URL, do traceback.
        raise ErroAPI(f"{fonte}: falha de conexão em {municipio} ({type(exc).__name__})") from None

    if resposta.status_code in (400, 401, 403, 404):
        raise ErroPermanente(f"{fonte}: HTTP {resposta.status_code} em {municipio} (chave ou parâmetros inválidos)")
    if resposta.status_code >= 400:
        raise ErroAPI(f"{fonte}: HTTP {resposta.status_code} em {municipio}")
    return resposta.json()  # sem raise_for_status(): ele colocaria a URL na mensagem


def _tentar_de_novo(task, task_run, state) -> bool:
    """retry_condition_fn: só repete a task se o erro for temporário."""
    try:
        state.result()
    except ErroPermanente:
        return False
    except Exception:
        return True
    return False


# ---------------------------------------------------------------------------
# 2. Tasks de captura (uma chamada por município, com retries automáticos)
# ---------------------------------------------------------------------------
@task(
    name="capturar-open-meteo",
    task_run_name="open-meteo | {municipio[id]}",
    retries=3,
    retry_delay_seconds=[5, 15, 30],
    retry_condition_fn=_tentar_de_novo,
)
def capturar_open_meteo(municipio: dict, data_ref: str) -> dict:
    """Chuva dos 30 dias anteriores, chuva prevista para 7 dias e temperatura atual."""
    dados = _get_json(
        OPEN_METEO_URL,
        {
            "latitude": municipio["latitude"],
            "longitude": municipio["longitude"],
            "daily": "precipitation_sum",
            "current": "temperature_2m",
            "past_days": 30,
            "forecast_days": 7,
            "timezone": "America/Sao_Paulo",
        },
        fonte="Open-Meteo",
        municipio=municipio["id"],
    )
    hoje = date.fromisoformat(data_ref)
    dias = list(zip(dados["daily"]["time"], dados["daily"]["precipitation_sum"]))
    passado = [mm for dia, mm in dias if date.fromisoformat(dia) < hoje]   # 30 dias antes de hoje
    previsto = [mm for dia, mm in dias if date.fromisoformat(dia) >= hoje]  # hoje + 6 dias

    if len(passado) != 30 or len(previsto) != 7 or None in passado + previsto:
        raise ErroPermanente(f"Open-Meteo: série de chuva incompleta em {municipio['id']}")

    return {
        "chuva_30d_mm": round(sum(passado), 1),
        "chuva_prevista_7d_mm": round(sum(previsto), 1),
        "temp_open_meteo_c": dados["current"]["temperature_2m"],
        "bruto": dados,  # resposta original, guardada para auditoria
    }


@task(
    name="capturar-openweather",
    task_run_name="openweather | {municipio[id]}",
    retries=3,
    retry_delay_seconds=[5, 15, 30],
    retry_condition_fn=_tentar_de_novo,
)
def capturar_openweather(municipio: dict) -> dict:
    """Temperatura atual na segunda fonte. A chave vem do Secret Block, dentro da task."""
    chave = Secret.load(SECRET_OPENWEATHER).get()
    dados = _get_json(
        OPENWEATHER_URL,
        {"lat": municipio["latitude"], "lon": municipio["longitude"], "appid": chave, "units": "metric"},
        fonte="OpenWeatherMap",
        municipio=municipio["id"],
    )
    return {"temp_openweather_c": dados["main"]["temp"], "bruto": dados}


# ---------------------------------------------------------------------------
# 3. Consolidação: junta as duas fontes e classifica o município
# ---------------------------------------------------------------------------
def _erro_da_future(future) -> str | None:
    """None se a task terminou bem; senão, a mensagem do erro (já sem URL)."""
    future.wait()
    if future.state.is_completed():
        return None
    erro = future.state.result(raise_on_failure=False)
    return str(erro) if isinstance(erro, BaseException) else (future.state.message or "falha")


def consolidar(municipio: dict, f_om, f_owm) -> dict:
    linha = {"municipio": municipio["id"], "status": "ok", "erro": None,
             "chuva_30d_mm": None, "chuva_prevista_7d_mm": None,
             "temp_open_meteo_c": None, "temp_openweather_c": None, "diferenca_c": None,
             "bruto_open_meteo": None, "bruto_openweather": None}

    erros = [e for e in (_erro_da_future(f_om), _erro_da_future(f_owm)) if e]
    if f_om.state.is_completed():
        om = f_om.result()
        linha.update(chuva_30d_mm=om["chuva_30d_mm"], chuva_prevista_7d_mm=om["chuva_prevista_7d_mm"],
                     temp_open_meteo_c=om["temp_open_meteo_c"], bruto_open_meteo=om["bruto"])
    if f_owm.state.is_completed():
        owm = f_owm.result()
        linha.update(temp_openweather_c=owm["temp_openweather_c"], bruto_openweather=owm["bruto"])

    if erros:  # sem as duas fontes não dá para conferir uma com a outra
        linha.update(status="falha", erro=" | ".join(erros))
        return linha

    linha["diferenca_c"] = round(abs(linha["temp_open_meteo_c"] - linha["temp_openweather_c"]), 1)
    if linha["diferenca_c"] > DIFERENCA_MAX_C:
        linha.update(status="suspeito", erro=f"temperaturas divergem {linha['diferenca_c']} °C")
    return linha


# ---------------------------------------------------------------------------
# 4. Gravação para auditoria (banco postgres-agro, acessível a qualquer worker)
# ---------------------------------------------------------------------------
@task(name="gravar-coleta", retries=2, retry_delay_seconds=10)
def gravar_coleta(run_id: str, data_ref: str, inicio: datetime, linhas: list[dict], status: str) -> None:
    with conectar() as conn, conn.cursor() as cur:
        cur.execute(
            """INSERT INTO coleta_execucao
                   (flow_run_id, data_ref, inicio, fim, municipios, ok, suspeitos, falhas, status)
               VALUES (%s, %s, %s, now(), %s, %s, %s, %s, %s)
               ON CONFLICT (flow_run_id) DO UPDATE SET fim = now(), ok = EXCLUDED.ok,
                   suspeitos = EXCLUDED.suspeitos, falhas = EXCLUDED.falhas, status = EXCLUDED.status""",
            (run_id, data_ref, inicio, len(linhas),
             sum(l["status"] == "ok" for l in linhas),
             sum(l["status"] == "suspeito" for l in linhas),
             sum(l["status"] == "falha" for l in linhas), status),
        )
        cur.executemany(
            """INSERT INTO coleta_municipio
                   (flow_run_id, data_ref, municipio, status, erro, chuva_30d_mm, chuva_prevista_7d_mm,
                    temp_open_meteo_c, temp_openweather_c, diferenca_c, bruto_open_meteo, bruto_openweather)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (flow_run_id, municipio) DO NOTHING""",
            [(run_id, data_ref, l["municipio"], l["status"], l["erro"], l["chuva_30d_mm"],
              l["chuva_prevista_7d_mm"], l["temp_open_meteo_c"], l["temp_openweather_c"], l["diferenca_c"],
              Jsonb(l["bruto_open_meteo"]) if l["bruto_open_meteo"] else None,
              Jsonb(l["bruto_openweather"]) if l["bruto_openweather"] else None) for l in linhas],
        )


# ---------------------------------------------------------------------------
# 5. O flow
# ---------------------------------------------------------------------------
@flow(
    name="coleta-climatica",
    description="Coleta diária de chuva e temperatura por município (Open-Meteo + OpenWeatherMap)",
    task_runner=ThreadPoolTaskRunner(max_workers=16),  # até 16 capturas ao mesmo tempo
)
def coleta_climatica(limite_falhas: float = 0.20) -> dict:
    logger = get_run_logger()
    inicio = datetime.now(TZ)
    data_ref = hoje_sp()
    run_id = str(flow_run.id)

    municipios = municipios_da_carteira(ler_carteira())
    logger.info("Data de referência %s | %d municípios para coletar", data_ref, len(municipios))

    # Paralelismo do Prefect: .map() cria uma task por município, e as duas fontes
    # rodam ao mesmo tempo. Nada de threads escritas à mão.
    futuros_om = capturar_open_meteo.map(municipios, data_ref=unmapped(data_ref))
    futuros_owm = capturar_openweather.map(municipios)

    linhas = [consolidar(m, om, owm) for m, om, owm in zip(municipios, futuros_om, futuros_owm)]

    falhas = [l for l in linhas if l["status"] == "falha"]
    suspeitos = [l for l in linhas if l["status"] == "suspeito"]
    taxa_falha = len(falhas) / len(linhas)
    status = "falha" if taxa_falha > limite_falhas else "sucesso"

    gravar_coleta(run_id, data_ref, inicio, linhas, status)

    for l in suspeitos:
        logger.warning("SUSPEITO  %-28s OM=%.1f °C  OWM=%.1f °C  (dif. %.1f °C)", l["municipio"],
                       l["temp_open_meteo_c"], l["temp_openweather_c"], l["diferenca_c"])
    for l in falhas:
        logger.error("FALHA     %-28s %s", l["municipio"], l["erro"])
    logger.info("Resumo: %d ok, %d suspeitos, %d com falha (%.0f%%)",
                len(linhas) - len(falhas) - len(suspeitos), len(suspeitos), len(falhas), taxa_falha * 100)

    if status == "falha":
        # Exceção -> flow run termina em Failed -> a Automation NÃO dispara a indenização
        raise RuntimeError(
            f"{len(falhas)} de {len(linhas)} municípios falharam ({taxa_falha:.0%} > {limite_falhas:.0%}). "
            "Problema geral (API fora do ar ou chave inválida?): coleta abortada."
        )
    return {"data_ref": data_ref, "municipios": len(linhas), "suspeitos": len(suspeitos), "falhas": len(falhas)}


if __name__ == "__main__":
    coleta_climatica()
