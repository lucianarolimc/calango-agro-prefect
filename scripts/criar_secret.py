"""
Cria (ou substitui) o Secret Block com a API key do OpenWeatherMap.
A chave é digitada no terminal (getpass não mostra o que você digita):
ela nunca passa por arquivo, repositório ou histórico do shell.
    docker compose -f docker-compose.workers.yaml run --rm deploy python scripts/criar_secret.py
"""
from getpass import getpass

from prefect.blocks.system import Secret

NOME = "openweather-api-key"

chave = getpass("API key do OpenWeatherMap (não aparece na tela): ").strip()
if not chave:
    raise SystemExit("Nenhuma chave informada.")

Secret(value=chave).save(NOME, overwrite=True)
print(f"Secret Block '{NOME}' salvo ({len(chave)} caracteres). Confira em Blocks na UI: o valor fica mascarado.")
