"""Testes da regra de decisão (não precisam de Prefect no ar nem de banco).
Rode com:  python -m pytest -q   (na raiz do projeto)"""
from flows.indenizacao import decidir

APOLICE = {"apolice": "AGR-TESTE", "municipio": "Teste", "uf": "MG",
           "limite_chuva_mm": 150.0, "valor_segurado": 100000.0, "fator": 0.4}


def coleta(acumulado, previsto=0.0, status="ok"):
    return {"status": status, "erro": None if status == "ok" else "x",
            "chuva_30d_mm": acumulado, "chuva_prevista_7d_mm": previsto}


def test_abaixo_do_limite_gera_indenizacao():
    d = decidir(APOLICE, coleta(149.9))
    assert d["decisao"] == "indenizacao" and d["valor_indenizacao"] == 40000.0


def test_exatamente_no_limite_nao_indeniza_mas_alerta():
    assert decidir(APOLICE, coleta(150.0, previsto=1))["decisao"] == "alerta"


def test_ate_20_por_cento_acima_com_previsao_seca_gera_alerta():
    assert decidir(APOLICE, coleta(180.0, previsto=4.9))["decisao"] == "alerta"


def test_previsao_de_chuva_cancela_o_alerta():
    assert decidir(APOLICE, coleta(170.0, previsto=5.0))["decisao"] == "sem_evento"


def test_acima_de_20_por_cento_sem_evento():
    assert decidir(APOLICE, coleta(180.1, previsto=0))["decisao"] == "sem_evento"


def test_municipio_suspeito_vai_para_conferencia_sem_indenizar():
    d = decidir(APOLICE, coleta(0.0, status="suspeito"))
    assert d["decisao"] == "conferencia_manual" and d["valor_indenizacao"] == 0


def test_municipio_sem_coleta_vai_para_conferencia():
    assert decidir(APOLICE, None)["decisao"] == "conferencia_manual"
