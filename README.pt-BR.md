<div align="center">

# CRAWLOS

**Execução durável em Python. Sem orquestrador, sem broker de mensagens, sem infraestrutura extra.**

[![Testes](https://github.com/miguellzzz72-source/CrawlOS/actions/workflows/unit-test.yml/badge.svg)](https://github.com/miguellzzz72-source/CrawlOS/actions/workflows/unit-test.yml)
![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
[![Licença: MIT](https://img.shields.io/badge/License-MIT-green.svg)](./LICENSE)

[English](./README.md) · **Português**

[Início rápido](#início-rápido) · [Recursos](#recursos) · [Como funciona](#como-funciona) · [CLI](#cli) · [Contribuindo](./CONTRIBUTING.md)

</div>

---

## O que é o CRAWLOS?

CRAWLOS é uma biblioteca Python que torna funções comuns **reiniciáveis**. Você marca uma função como workflow e seus efeitos colaterais como steps. O CRAWLOS registra cada step em um banco de dados e, após uma falha, reaplica o workflow a partir do último step concluído — em vez de executar tudo de novo.

A única infraestrutura necessária é um banco: **Postgres** em produção, **SQLite** para testar localmente. Não há servidor de orquestração, cluster de workers ou serviço de filas separado para implantar.

> Quando um processo morre no meio de um pagamento, o difícil não é repetir a requisição — é saber quais requisições já deram certo. O CRAWLOS dá essa memória ao seu programa.

## Por que CRAWLOS?

- **Confiabilidade sem rearquitetura.** Adicione dois decorators ao código Python existente; workflows continuam sendo funções comuns.
- **Um primitivo durável para várias necessidades.** Workflows, filas, agendamentos, esperas, notificações e eventos exatamente-uma-vez usam o mesmo log de checkpoints.
- **Seus dados ficam no seu banco.** O estado dos workflows está em tabelas que você pode consultar com SQL e gerenciar pela API `CRAWLOSClient`.
- **Pouca superfície operacional.** `pip install`, uma URL de banco e `CRAWLOS.launch()` — é todo o runtime.

## Recursos

- [x] **Workflows e steps duráveis** — recuperação automática a partir do último step concluído após qualquer falha ou reinício.
- [x] **Filas duráveis** — tarefas em background com limites de concorrência, rate limit, timeouts, deduplicação e prioridades.
- [x] **Processamento de eventos exatamente-uma-vez** — use o ID do evento como chave de idempotência para iniciar um workflow uma única vez.
- [x] **Agendamento e sleep duráveis** — expressões cron e esperas que sobrevivem a reinícios, mesmo de dias ou semanas.
- [x] **Notificações** — `send()` / `recv()` com durabilidade e timeout para esperar por sistemas externos.
- [x] **Gerenciamento programático** — liste, inspecione, cancele, retome e faça fork de execuções pelo código ou pela CLI.
- [x] **Async, validação e observabilidade** — workflows assíncronos, validação com Pydantic, OpenTelemetry, consumidores Kafka e Durable Objects.

## Início rápido

### 1. Instale

É necessário Python 3.10 ou superior.

```bash
git clone https://github.com/miguellzzz72-source/CrawlOS.git
cd CrawlOS
python -m pip install -e .
```

### 2. Escreva um workflow

Crie `hello.py`:

```python
from crawlos import CRAWLOS

# Sem URL de banco? O CRAWLOS usa um arquivo SQLite local.
# Para Postgres: {"name": "hello-crawlos", "system_database_url": "postgresql+psycopg://user:pass@localhost:5432/mydb"}
CRAWLOS(config={"name": "hello-crawlos"})


@CRAWLOS.step()
def charge(card: str, amount: int) -> str:
    print(f"Cobrando {card} em {amount}")
    return f"payment-{amount}"


@CRAWLOS.workflow()
def checkout(card: str) -> str:
    return charge(card, 42)


if __name__ == "__main__":
    CRAWLOS.launch()
    handle = CRAWLOS.start_workflow(checkout, "4111-1111")
    print("Resultado:", handle.get_result())
```

### 3. Execute

```bash
python hello.py
```

```text
Cobrando 4111-1111 em 42
Resultado: payment-42
```

Se o processo for interrompido depois que `charge()` é gravado — durante um deploy ou reinício de servidor, por exemplo — a próxima execução reaplica o workflow e reutiliza o resultado salvo, sem cobrar duas vezes. Falhas também são gravadas, então um workflow que quebrou não desaparece silenciosamente. Isso é execução durável em um arquivo.

### 4. Use Postgres em produção

Defina `system_database_url` na configuração ou exporte `CRAWLOS_SYSTEM_DATABASE_URL`. Com Docker, a CLI pode iniciar um Postgres local:

```bash
export PGPASSWORD=crawlos
crawlos postgres start
crawlos migrate
```

## Conceitos-chave

| Conceito | O que é |
| --- | --- |
| **Workflow** | Uma função `@CRAWLOS.workflow()`. O corpo é orquestração determinística e pode ser reaplicado. |
| **Step** | Uma função `@CRAWLOS.step()`. Efeitos colaterais ficam aqui; cada retorno ou erro é gravado no banco. |
| **Handle** | Retornado por `start_workflow()` / `enqueue_workflow()`; use para esperar resultados ou cancelar uma execução. |
| **Queue** | Uma lista durável de workflows mantida em linhas do banco, com controles de fluxo. |
| **Banco de sistema** | O banco Postgres (ou SQLite) que guarda checkpoints, filas, agendamentos e notificações. |
| **Client** | `CRAWLOSClient` lê e gerencia execuções de workflow de fora da aplicação. |

## Além do básico

### Filas duráveis

Enfileire tarefas a partir de um workflow e espere todos os resultados. Se o workflow pai quebrar, o CRAWLOS lembra de cada filho.

```python
CRAWLOS.register_queue("emails", worker_concurrency=8)


@CRAWLOS.step()
def send_email(address: str) -> str:
    return f"enviado para {address}"


@CRAWLOS.workflow()
def send_many(addresses: list[str]) -> list[str]:
    handles = [
        CRAWLOS.enqueue_workflow("emails", send_email, address)
        for address in addresses
    ]
    return [handle.get_result() for handle in handles]
```

### Agendamento e sleep durável

```python
from datetime import datetime
from typing import Any


@CRAWLOS.workflow()
def report(scheduled_time: datetime, context: Any) -> None:
    print("Executando relatório", scheduled_time)


@CRAWLOS.workflow()
def reminder(email: str) -> None:
    send_email(email)
    CRAWLOS.sleep(86400)  # sobrevive a reinícios
    send_email(email)


CRAWLOS.launch()
CRAWLOS.apply_schedules([
    {
        "schedule_name": "daily-report",
        "workflow_fn": report,
        "schedule": "0 9 * * *",
    }
])
```

### Eventos exatamente-uma-vez e notificações

```python
from crawlos import SetWorkflowID


def handle_webhook(event_id: str, payload: dict) -> None:
    with SetWorkflowID(event_id):
        CRAWLOS.start_workflow(process_event, payload)


@CRAWLOS.workflow()
def billing() -> str:
    status = CRAWLOS.recv("payment-status", timeout_seconds=3600)
    return status or "timeout"
```

### Gerenciando workflows pelo código

```python
from crawlos import CRAWLOSClient

client = CRAWLOSClient(
    system_database_url="postgresql+psycopg://user:pass@localhost:5432/mydb"
)
for workflow in client.list_workflows(status="ERROR"):
    print(workflow.workflow_id, workflow.status)
```

## Como funciona

1. **Launch.** `CRAWLOS.launch()` conecta ao banco de sistema, aplica migrações e inicia os workers em background.
2. **Registro.** Antes de um step rodar, o CRAWLOS grava a intenção no banco. Quando termina, grava o resultado (ou o erro).
3. **Replay.** Após um reinício, o corpo do workflow é executado de novo, mas steps já registrados retornam seus resultados salvos em vez de rodar outra vez. Por isso, trabalho não determinístico fica nos steps, não no corpo do workflow.
4. **Coordenação.** Filas, agendamentos, notificações e eventos usam o mesmo estado do banco — nenhum broker externo é necessário.

O schema do banco de sistema está em `crawlos/_schemas/`. Use `run_migrations=False` se as mudanças de schema devem ser aplicadas separadamente com `crawlos migrate`.

## CLI

| Comando | Finalidade |
| --- | --- |
| `crawlos init <name>` | Cria uma aplicação a partir de um template. |
| `crawlos start` | Executa os comandos de start do `crawlos-config.yaml`. |
| `crawlos migrate` | Cria ou migra as tabelas de sistema. |
| `crawlos workflow list` | Lista execuções de workflow. |
| `crawlos workflow get <id>` | Mostra o status de uma execução. |
| `crawlos workflow steps <id>` | Inspeciona os steps de uma execução. |
| `crawlos workflow queue list` | Lista workflows enfileirados. |
| `crawlos postgres start` / `stop` | Gerencia um container local de Postgres via Docker. |

Execute `crawlos --help` para ver todos os comandos e opções.

## Configuração

```yaml
# crawlos-config.yaml
name: my-app
language: python
system_database_url: ${CRAWLOS_SYSTEM_DATABASE_URL}
runtimeConfig:
  start:
    - "python main.py"
```

Variáveis de ambiente em `${...}` são substituídas na leitura do arquivo. O schema completo está em [`crawlos-config.schema.json`](./crawlos/crawlos-config.schema.json).

## Comparações

<details>
<summary><strong>CRAWLOS vs. Temporal</strong></summary>

Ambos oferecem execução durável. O Temporal é um servidor orquestrado externamente com workers; o CRAWLOS é uma biblioteca que usa seu Postgres como log de checkpoints.

Use **CRAWLOS** quando quer durabilidade com o mínimo de rearquitetura e já usa Postgres. Use **Temporal** quando não quer Postgres no stack ou precisa de uma linguagem que o CRAWLOS ainda não suporta.

</details>

<details>
<summary><strong>CRAWLOS vs. Celery / BullMQ</strong></summary>

Celery e BullMQ são ótimas filas baseadas em Redis, mas não dão ao chamador um workflow durável que enfileira tarefas e espera pelos resultados. As filas do CRAWLOS ficam no banco e se integram aos checkpoints do workflow.

Use **CRAWLOS** quando confiabilidade entre falhas importa mais que vazão bruta. Use **Celery / BullMQ** para vazão muito alta quando durabilidade não é necessária.

</details>

<details>
<summary><strong>CRAWLOS vs. Airflow</strong></summary>

Airflow é uma plataforma voltada a batch, com muitos conectores e DAGs explícitos. Workflows no CRAWLOS são código Python comum executado pela própria aplicação, sem cluster para operar.

Use **CRAWLOS** para workflows de aplicação e pipelines em tempo real. Use **Airflow** quando o ecossistema de conectores for o que você precisa.

</details>

## Contribuindo

Bug reports, feature requests e pull requests são bem-vindos. Comece por [CONTRIBUTING.md](./CONTRIBUTING.md), [DEVELOPING.md](./DEVELOPING.md) para montar o ambiente de testes e [CODE_OF_CONDUCT.md](./CODE_OF_CONDUCT.md).

Abra uma issue em [github.com/miguellzzz72-source/CrawlOS/issues](https://github.com/miguellzzz72-source/CrawlOS/issues).

## Licença

MIT — veja [LICENSE](./LICENSE).
