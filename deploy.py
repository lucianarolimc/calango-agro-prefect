"""
Atividade 03 - Prefect (Calango Agro)
Script de deploy: cria o work pool, os 2 deployments e a Automation que liga um ao outro.
Roda dentro da imagem dos workers (o código já está lá):
    docker compose -f docker-compose.workers.yaml run --rm deploy
Pode ser executado várias vezes: tudo é atualizado, nada é duplicado.
"""
from __future__ import annotations

import asyncio
from pathlib import Path

from prefect import flow
from prefect.automations import Automation
from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import WorkPoolCreate
from prefect.events.actions import RunDeployment
from prefect.events.schemas.automations import EventTrigger, Posture
from prefect.exceptions import ObjectAlreadyExists, ObjectNotFound
from prefect.schedules import Cron

WORK_POOL = "calango-agro"
PASTA = str(Path(__file__).resolve().parent)  # /app dentro da imagem
AUTOMATION = "indenizacao-apos-coleta"


async def garantir_work_pool() -> None:
    async with get_client() as client:
        try:
            await client.create_work_pool(WorkPoolCreate(name=WORK_POOL, type="process"))
            print(f"work pool '{WORK_POOL}' criado")
        except ObjectAlreadyExists:
            print(f"work pool '{WORK_POOL}' já existe")


def main() -> None:
    asyncio.run(garantir_work_pool())

    # 1) Coleta: agendada todo dia às 06:00 no horário de São Paulo.
    #    from_source(PASTA): o worker executa o código que JÁ está dentro da imagem (/app).
    coleta_id = flow.from_source(source=PASTA, entrypoint="flows/coleta.py:coleta_climatica").deploy(
        name="diaria",
        work_pool_name=WORK_POOL,
        schedule=Cron("0 6 * * *", timezone="America/Sao_Paulo"),
        tags=["calango-agro", "coleta"],
        description="Coleta diária às 06:00 (America/Sao_Paulo)",
    )

    # 2) Indenização: SEM agendamento próprio.
    indenizacao_id = flow.from_source(source=PASTA, entrypoint="flows/indenizacao.py:indenizacao").deploy(
        name="automatica",
        work_pool_name=WORK_POOL,
        tags=["calango-agro", "indenizacao"],
        description="Disparada pela Automation quando a coleta termina com sucesso",
    )

    # 3) Automation: quando uma run do deployment de coleta entra em Completed,
    #    roda o deployment de indenização passando só o ID da run (dado pequeno).
    try:
        Automation.read(name=AUTOMATION).delete()  # recria do zero a cada deploy
    except (ValueError, ObjectNotFound):
        pass

    automation = Automation(
        name=AUTOMATION,
        description="Dispara a indenização somente quando a coleta termina com sucesso",
        trigger=EventTrigger(
            expect={"prefect.flow-run.Completed"},
            match_related={"prefect.resource.id": f"prefect.deployment.{coleta_id}"},
            posture=Posture.Reactive,
            threshold=1,
        ),
        actions=[
            RunDeployment(
                source="selected",
                deployment_id=indenizacao_id,
                parameters={"coleta_run_id": "{{ flow_run.id | string }}"},
            )
        ],
    ).create()

    print(f"deployment coleta-climatica/diaria   -> {coleta_id}")
    print(f"deployment indenizacao/automatica    -> {indenizacao_id}")
    print(f"automation {AUTOMATION} -> {automation.id}")


if __name__ == "__main__":
    main()
