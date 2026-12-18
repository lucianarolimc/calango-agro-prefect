"""
Atividade 03 - Prefect (Calango Agro)
Funções comuns aos dois pipelines: carteira, datas e acesso ao banco de auditoria.
"""
from __future__ import annotations

import csv
import os
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg

TZ = ZoneInfo("America/Sao_Paulo")

# A carteira vai DENTRO da imagem dos workers (COPY no Dockerfile)
PASTA_PROJETO = Path(__file__).resolve().parent.parent
CARTEIRA_CSV = Path(os.getenv("CARTEIRA_CSV", PASTA_PROJETO / "dados" / "carteira.csv"))



def hoje_sp() -> str:
    """Data de hoje no fuso de São Paulo, no formato AAAA-MM-DD."""
    return datetime.now(TZ).date().isoformat()


def normalizar_data(valor: str | None) -> str:
    """Aceita None (hoje), '2026-12-11' ou um datetime ISO e devolve AAAA-MM-DD em São Paulo."""
    if not valor:
        return hoje_sp()
    try:
        return date.fromisoformat(valor).isoformat()
    except ValueError:
        return datetime.fromisoformat(valor).astimezone(TZ).date().isoformat()


def ler_carteira() -> list[dict]:
    """Lê o carteira.csv e converte os campos numéricos."""
    with open(CARTEIRA_CSV, encoding="utf-8") as f:
        apolices = list(csv.DictReader(f))
    for a in apolices:
        a["latitude"] = float(a["latitude"])
        a["longitude"] = float(a["longitude"])
        a["limite_chuva_mm"] = float(a["limite_chuva_mm"])
        a["valor_segurado"] = float(a["valor_segurado"])
        a["fator"] = float(a["fator"])
    return apolices


def chave_municipio(registro: dict) -> str:
    """Identificador único do município: 'Uberlândia/MG'."""
    return f"{registro['municipio']}/{registro['uf']}"


def municipios_da_carteira(apolices: list[dict]) -> list[dict]:
    """Um item por município, mesmo que ele tenha várias apólices (consulta única)."""
    unicos: dict[str, dict] = {}
    for a in apolices:
        unicos.setdefault(
            chave_municipio(a),
            {
                "id": chave_municipio(a),
                "nome": a["municipio"],
                "uf": a["uf"],
                "latitude": a["latitude"],
                "longitude": a["longitude"],
            },
        )
    return list(unicos.values())


def conectar() -> psycopg.Connection:
    """Abre conexão com o banco de auditoria (postgres-agro).
    A URL, com usuário e senha, vem da variável de ambiente AGRO_DB_URL (definida no .env),
    nunca do código."""
    url = os.getenv("AGRO_DB_URL")
    if not url:
        raise RuntimeError("Variável AGRO_DB_URL não definida no ambiente do worker")
    return psycopg.connect(url)
