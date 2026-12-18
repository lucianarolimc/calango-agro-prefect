# Imagem dos WORKERS: Prefect 3.7.6 + o código dos flows + a carteira.
FROM prefecthq/prefect:3.7.6-python3.12

WORKDIR /app

# 1) dependências primeiro (camada reaproveitada enquanto o requirements não mudar)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 2) o código e os dados vão DENTRO da imagem
COPY flows/ ./flows/
COPY dados/ ./dados/
COPY tests/ ./tests/
COPY scripts/criar_secret.py ./scripts/
COPY deploy.py .

ENV PYTHONPATH=/app \
    PYTHONUNBUFFERED=1
