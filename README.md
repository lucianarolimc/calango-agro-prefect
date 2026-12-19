# Calango Agro — Monitoramento climático com Prefect (Atividade 03)

Pipeline orquestrado no **Prefect 3.7.6** que, todo dia às 06:00 (America/Sao_Paulo), coleta para cada
município da carteira a chuva acumulada (30 dias), a chuva prevista (7 dias) e a temperatura atual em duas
fontes independentes (Open-Meteo e OpenWeatherMap). Quando a coleta termina com sucesso, uma **Automation**
dispara o pipeline de indenização, que decide para cada apólice entre indenização, alerta, conferência
manual ou nada a fazer. Tudo fica gravado por data num banco de auditoria.

## Estrutura

```
calango-agro-monitoramento-climatico/
├── docker-compose.server.yaml   # Prefect server + Postgres do Prefect + Postgres de auditoria
├── docker-compose.workers.yaml  # workers (imagem própria) + serviço "deploy"
├── Dockerfile                   # imagem dos workers: Prefect 3.7.6 + flows + carteira
├── requirements.txt
├── .env.example                 # modelo do .env (o .env não vai para o Git)
├── calango.sh                   # atalhos: iniciar, coletar, auditoria, parar, limpar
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
├── imgs/arquitetura.png         # diagrama da arquitetura
└── evidencias/evidencias.pdf    # evidências da execução
```

## Como subir e executar

### Pré-requisitos

- Git e Docker com Docker Compose v2. No Windows, use o terminal do Ubuntu no WSL2.
- Uma API key do OpenWeatherMap (veja o passo 3).

### 1. Baixar o repositório

Por HTTPS:

```bash
git clone https://github.com/lucianarolimc/calango-agro-prefect.git
cd calango-agro-prefect
```

Ou por SSH, se você tiver uma chave SSH cadastrada no GitHub:

```bash
git clone git@github.com:lucianarolimc/calango-agro-prefect.git
cd calango-agro-prefect
```

### 2. Criar o `.env`

```bash
cp .env.example .env
```

Abra o `.env` e troque `troque-esta-senha` pela senha que quiser para o banco
de auditoria, nas **duas** linhas (`AGRO_DB_PASSWORD` e `AGRO_DB_URL`). Use só
letras e números.

### 3. Obter a API key do OpenWeatherMap

1. Crie uma conta grátis em [openweathermap.org](https://home.openweathermap.org/users/sign_up)
   e confirme o cadastro pelo e-mail.
2. Entre na conta e abra **My API keys**. Copie a chave "Default" (32 caracteres).
3. Chaves novas podem levar **até 2 horas** para ativar.

A chave **não vai em nenhum arquivo** do projeto, nem no `.env`. Ela é pedida
no terminal pelo `./calango.sh iniciar` e guardada no Secret Block
`openweather-api-key` do Prefect. Para trocá-la depois, use
`./calango.sh secret`.

### 4. Subir e configurar tudo

```bash
./calango.sh iniciar
```

Esse comando sobe o servidor e espera ele ficar pronto, sobe 2 workers, roda os
testes da regra de negócio, pede a API key do OpenWeatherMap (cole quando for
pedida; ela não aparece na tela) e cria os deployments, o agendamento e a
Automation. A interface do Prefect fica em http://localhost:4200.

### 5. Rodar a coleta

```bash
./calango.sh coletar
```

A coleta também roda sozinha todo dia às 06:00 (America/Sao_Paulo). Quando ela
termina com sucesso, a indenização é disparada automaticamente. Acompanhe as
duas em **Runs**, na interface do Prefect.

### 6. Consultar o resultado gravado

```bash
./calango.sh auditoria                 # hoje
./calango.sh auditoria 2026-12-18      # um dia específico
```

### Outros comandos

| Comando | O que faz |
|---|---|
| `./calango.sh status` | Mostra os containers do servidor e dos workers |
| `./calango.sh secret` | Troca a API key no Secret Block |
| `./calango.sh testes` | Roda só os testes |
| `./calango.sh parar` | Para tudo e mantém os dados |
| `./calango.sh limpar` | Para tudo e apaga os bancos e a imagem dos workers (pede confirmação) |

<details>
<summary>Comandos equivalentes sem o script</summary>

```bash
alias dcs='docker compose -f docker-compose.server.yaml'
alias dcw='docker compose -f docker-compose.workers.yaml'

dcs up -d --wait                                     # servidor
dcw up -d --build --scale worker=2                   # 2 workers
dcw run --rm deploy python -m pytest -q              # testes
dcw run --rm deploy python scripts/criar_secret.py   # API key no Secret Block
dcw run --rm deploy                                  # deployments + agendamento + Automation
dcw run --rm deploy prefect deployment run coleta-climatica/diaria   # coleta agora
./scripts/auditoria.sh 2026-12-18                    # resultado de um dia
dcw down && dcs down                                 # parar (dcs down -v apaga os bancos)
```

</details>

## Descrição do problema

O piloto da Calango Agro era um script Python agendado no notebook de um
analista. Essa abordagem apresentava os problemas listados a seguir:

- A consulta era realizada um município por vez, o que fazia a coleta
  **não terminar a tempo**, principalmente com a meta de chegar a 400
  municípios.
- Um erro em qualquer município interrompia a execução inteira, ou seja,
  **um erro parava tudo**.
- O script só rodava com o notebook ligado, o que causava **dados perdidos**
  nos dias em que ele ficava desligado.
- Os dados vinham de uma única fonte, então uma estação com defeito podia
  levar a um **pagamento indevido**.
- Os dados usados em cada dia não eram guardados, o que deixava a empresa
  **sem prova** em caso de contestação.
- A API key ficava escrita no código, ou seja, a **chave ficava exposta**.

## Arquitetura da Solução Proposta

![Arquitetura da solução](imgs/arquitetura.png)

A arquitetura da solução é dividida em dois arquivos Docker Compose. O
`docker-compose.server.yaml` sobe três containers: o **Prefect server** (API,
interface web na porta 4200, agendamento, Automation e Secret Block) e dois
bancos PostgreSQL. O banco `postgres` guarda os metadados do Prefect (runs,
logs, blocks), e o banco `postgres-agro` guarda os dados de negócio para
auditoria (coleta e decisões por data). O `docker-compose.workers.yaml` sobe os
**workers**, que usam uma imagem própria com o código dos flows e o
`carteira.csv`. Eles ficam ligados ao work pool `calango-agro` e são os únicos
que acessam as duas APIs externas, **Open-Meteo** e **OpenWeatherMap**.

As etapas abaixo descrevem o funcionamento da solução e qual dos problemas
descritos acima cada uma resolve.

**1. Agendamento no Prefect server**

Todo dia às 06:00 (America/Sao_Paulo), o Prefect server cria uma run do
pipeline `coleta-climatica` e a coloca no work pool `calango-agro`.

<table><tr><td>

**Problema resolvido: dados perdidos.** O agendamento fica no server, não num notebook. Se nenhum worker estiver disponível na hora, a run espera na fila e é executada assim que um worker voltar.

</td></tr></table>

**2. Execução pelos workers**

Os workers consultam o work pool e executam as runs pendentes. O código dos
flows e o `carteira.csv` estão dentro da imagem Docker dos workers.

<table><tr><td>

**Problema resolvido: dados perdidos.** A execução não depende de uma máquina específica: qualquer worker pode executar qualquer run, e os workers podem estar em máquinas diferentes. Se um cair, outro assume.

</td></tr></table>

**3. Coleta em paralelo**

O flow lê o `carteira.csv` e extrai os 20 municípios únicos (uma consulta por
município, não por apólice). Com `.map()`, cria uma task por município em cada
fonte, 40 no total, com até 16 executando ao mesmo tempo:

- **Open-Meteo:** chuva dos 30 dias anteriores, previsão de 7 dias e
  temperatura atual;
- **OpenWeatherMap:** temperatura atual, para conferência.

<table><tr><td>

**Problema resolvido: não termina a tempo.** Consultas em paralelo em vez de uma por vez. A coleta dos 20 municípios levou 4 segundos, e para chegar a 400 municípios basta aumentar o número de tasks simultâneas.

</td></tr></table>

**4. Tolerância a falhas**

Cada task tem até 3 retries para erros temporários (timeout, HTTP 5xx). Se um
município ainda assim falhar, ele é marcado como **falha** e os outros seguem.

<table><tr><td>

**Problema resolvido: um erro para tudo.** A falha fica isolada no município. Só quando mais de 20% falham, o que indica um problema geral (API fora do ar, chave inválida), a coleta inteira termina em **Failed**.

</td></tr></table>

**5. Conferência entre duas fontes**

Para cada município, as temperaturas das duas fontes são comparadas. Diferença
maior que 3 °C marca o município como **suspeito**.

<table><tr><td>

**Problema resolvido: pagamento indevido.** Uma estação com defeito (por exemplo, registrando 0 mm de chuva) tende a discordar da outra fonte. Município suspeito não gera indenização automática: vai para conferência manual.

</td></tr></table>

**6. Gravação para auditoria**

O resultado de cada município, incluindo a resposta original das duas APIs, é
gravado por data no banco `postgres-agro`, junto com o ID da run do Prefect.

<table><tr><td>

**Problema resolvido: sem prova.** Para qualquer dia, dá para mostrar exatamente quais dados as APIs devolveram e como cada decisão foi tomada. Como o banco fica fora dos workers, qualquer worker lê o que outro gravou.

</td></tr></table>

**7. Disparo da indenização pela Automation**

Se a coleta termina em **Completed**, o Prefect emite o evento
`prefect.flow-run.Completed`. A Automation recebe esse evento e cria uma run
do pipeline `indenizacao`, passando só o `coleta_run_id`. Se a coleta termina
em **Failed**, nada é disparado.

<table><tr><td>

**Problema resolvido: pagamento indevido.** A indenização só roda sobre uma coleta válida. Os dois pipelines não se chamam diretamente: os dados ficam no banco e só o ID da coleta passa de um para o outro.

</td></tr></table>

**8. Decisão sobre cada apólice**

Um worker executa a indenização, lê a coleta no `postgres-agro` e decide cada
uma das 40 apólices, nesta ordem:

- **conferência manual:** município suspeito ou com falha;
- **indenização:** chuva de 30 dias abaixo do limite da apólice
  (valor = valor segurado × fator);
- **alerta:** chuva entre o limite e 1,2 × o limite, com previsão menor que
  5 mm em 7 dias;
- **sem evento:** nenhum dos casos anteriores.

As decisões são gravadas no `postgres-agro` e listadas no log da run, cada uma
com o motivo. Isso substitui o cálculo manual que o analista fazia na planilha.

**Segurança da API key**

A chave do OpenWeatherMap fica num Secret Block do Prefect e só é lida dentro
da task que chama a API. Ela não aparece no código, no repositório nem nos
logs: os erros HTTP são tratados sem mostrar a URL, que contém a chave.

<table><tr><td>

**Problema resolvido: chave exposta.**

</td></tr></table>

## Decisões tomadas para cada problema

| Problema | Decisão | Por quê |
|---|---|---|
| **Não termina a tempo** | Uma task por município com `.map()`, até 16 em paralelo (`ThreadPoolTaskRunner`) | As consultas passam o tempo esperando a rede; em paralelo, o tempo total cai na mesma proporção |
| **Um erro para tudo** | 3 retries por task; município com falha é marcado e os demais seguem; coleta falha só acima de 20% | Falha pontual não derruba o dia; falha geral não gera indenização |
| **Dados perdidos** | Agendamento no Prefect server; workers em containers com `restart: always` | A execução não depende de uma máquina ligada |
| **Pagamento indevido** | Duas fontes; diferença > 3 °C = suspeito, que vai para conferência manual; indenização só após coleta `Completed` | Estação com defeito não gera pagamento automático |
| **Sem prova** | Banco `postgres-agro` com a resposta original das APIs e cada decisão, por data | Qualquer dia pode ser auditado |
| **Chave exposta** | Secret Block; `.env` fora do Git e da imagem; erros HTTP sem a URL | A chave não aparece no código, no repositório nem nos logs |

## Evidências

As evidências da execução estão em [`evidencias/evidencias.pdf`](evidencias/evidencias.pdf).