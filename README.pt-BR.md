<div align="center">

# CRAWLOS

**Execução durável para agentes de IA e workflows em Python. Sem orquestrador, sem broker de mensagens, sem infraestrutura extra.**

[![Testes](https://github.com/miguellzzz72-source/CrawlOS/actions/workflows/unit-test.yml/badge.svg)](https://github.com/miguellzzz72-source/CrawlOS/actions/workflows/unit-test.yml)
![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
[![Licença: MIT](https://img.shields.io/badge/License-MIT-green.svg)](./LICENSE)

[English](./README.md) · **Português**

[Início rápido](#início-rápido) · [Recursos](#recursos) · [Como funciona](#como-funciona) · [CLI](#cli) · [Contribuindo](./CONTRIBUTING.md)

</div>

---

<p align="center">
  <a href="https://github.com/miguellzzz72-source/CrawlOS/blob/main/docs/media/crawlos-premium.mp4">
    <img src="https://raw.githubusercontent.com/miguellzzz72-source/CrawlOS/main/docs/media/crawlos-premium-poster.png" alt="Vídeo demonstrativo do CRAWLOS — Seu agente pode parar. O progresso, não." width="80%">
  </a>
</p>
<p align="center">
  <sub><a href="https://github.com/miguellzzz72-source/CrawlOS/blob/main/docs/media/crawlos-premium.mp4">▶ Assistir ao vídeo demonstrativo de 30 segundos do CRAWLOS</a> (MP4)</sub>
</p>

## O que é o CRAWLOS?

CRAWLOS é a **camada de execução durável para agentes de IA e workflows em Python**. As tool calls do seu agente viram steps com checkpoint: se o processo morrer no meio da execução, o agente retoma do último passo concluído em vez de repetir efeitos colaterais — sem pagamento duplicado, sem e-mail duplicado, sem token cobrado duas vezes.

Agentes não são o único caso de uso: qualquer função Python pode ficar reiniciável com os mesmos primitivos. A única infraestrutura necessária é um banco: **Postgres** em produção, **SQLite** para testar localmente. Não há servidor de orquestração, cluster de workers ou serviço de filas separado para implantar.

> Seu agente pode cair no meio. O CRAWLOS garante que ele continua de onde parou — sem repetir tool call, sem cobrar duas vezes, sem operar um orquestrador.

## Por que CRAWLOS?

- **Feito para agentes que tocam sistemas reais.** Tool calls duráveis, orçamento por execução, aprovação humana e replay de execuções são primitivos de primeira classe, não cola.
- **Agnóstico de framework.** Funciona com LangGraph, OpenAI Agents SDK, PydanticAI ou Python puro. O CRAWLOS é a camada de execução embaixo do seu agente, não mais um framework.
- **Confiabilidade sem rearquitetura.** Adicione dois decorators ao código Python existente; workflows continuam sendo funções comuns.
- **Um primitivo durável para várias necessidades.** Workflows, filas, agendamentos, esperas, notificações e eventos exatamente-uma-vez usam o mesmo log de checkpoints.
- **Pouca superfície operacional.** `pip install`, uma URL de banco e `CRAWLOS.launch()` — é todo o runtime.

## Recursos

- [x] **Tool calls duráveis** — `@CRAWLOS.tool()` grava cada chamada uma vez por execução; replays reutilizam o resultado registrado, e `CRAWLOS.idempotency_key` dá a cada chamada uma chave de idempotência estável para o provedor, inclusive entre tentativas com `durable_retries=True`.
- [x] **Chamadas de LLM duráveis** — `@CRAWLOS.llm()` e `CRAWLOS.call_llm()` / `call_llm_async()` gravam respostas do modelo (inclusive chunks de streaming) e cobram tokens e custo no orçamento da execução, com detecção automática de provedor para OpenAI, Anthropic, Google e Bedrock.
- [x] **Loop de agente durável** — `CRAWLOS.run_agent()` / `run_agent_async()` executa um loop de tool calling agnóstico de modelo dentro de um workflow: cada turno do modelo e cada tool call são gravados e orçados, `max_steps` limita o loop e `approve_tools` coloca chamadas sensíveis atrás de aprovação humana. Passe `history` para continuar uma conversa multi-turno entre execuções. Respostas OpenAI, Anthropic e dicts simples são normalizadas automaticamente; `parallel_tool_calls=True` executa várias tool calls de um turno em paralelo em workflows async, e os adapters `openai_model` / `anthropic_model` conectam os SDKs oficiais direto ao loop.
- [x] **Orçamentos duráveis** — limite tokens, custo, tool calls e duração por execução, com `on_exceed="fail"`, `"pause"` (retome com `CRAWLOSClient.extend_budget`, opcionalmente estacionado com `pause_suspend=True`) ou `"cancel"`.
- [x] **Human-in-the-loop** — `CRAWLOS.await_approval()` / `await_approval_async()` pausa até `CRAWLOSClient.approve()` / `reject()`; no timeout pode negar ou falhar, e `suspend=True` estaciona o workflow em vez de segurar uma thread.
- [x] **Time travel** — faça fork de uma execução a partir de qualquer step para reaplicá-la depois de um fix, opcionalmente com input substituído (`fork --input`).
- [x] **Adapters de framework** — exponha tools duráveis ao OpenAI Agents SDK com `crawlos.integrations.openai_agents.crawlos_tools()`, ao LangGraph/LangChain com `crawlos.integrations.langgraph.crawlos_tools()`, ao PydanticAI com `crawlos.integrations.pydantic_ai.crawlos_tools()`, ou exporte schemas crus para qualquer API de LLM.
- [x] **Tools MCP** — conecte a servidores Model Context Protocol com `crawlos.integrations.mcp.mcp_session()` (stdio ou streamable HTTP/SSE) e registre as tools deles como tools duráveis e orçadas com `mcp_tools()`.
- [x] **Workflows e steps duráveis** — recuperação automática a partir do último step concluído após qualquer falha ou reinício.
- [x] **Filas duráveis** — tarefas em background com limites de concorrência, rate limit, timeouts, deduplicação e prioridades.
- [x] **Processamento de eventos exatamente-uma-vez** — use o ID do evento como chave de idempotência para iniciar um workflow uma única vez.
- [x] **Agendamento e sleep duráveis** — expressões cron e esperas que sobrevivem a reinícios, mesmo de dias ou semanas.
- [x] **Notificações** — `send()` / `recv()` com durabilidade e timeout para esperar por sistemas externos.
- [x] **Gerenciamento programático** — liste, inspecione, cancele, retome e faça fork de execuções pelo código ou pela CLI.
- [x] **Async, validação e observabilidade** — workflows assíncronos, validação com Pydantic, OpenTelemetry, consumidores Kafka e Durable Objects.

## Agentes duráveis

Alguns primitivos transformam um workflow em uma execução de agente confiável em produção:

```python
from crawlos import CRAWLOS

@CRAWLOS.tool(
    description="Look up an order by ID",
    parameters={
        "type": "object",
        "properties": {"order_id": {"type": "string"}},
        "required": ["order_id"],
    },
)
def lookup_order(order_id: str) -> dict:
    return {"order_id": order_id, "amount": 149.90}

@CRAWLOS.tool(description="Issue a refund for an order")
def issue_refund(order_id: str, amount: float) -> str:
    return f"refund-{order_id}"

@CRAWLOS.workflow(budget={"max_tool_calls": 5, "max_cost_usd": 0.10, "max_tokens": 4000})
def refund_agent(order_id: str) -> str:
    order = CRAWLOS.call_tool("lookup_order", {"order_id": order_id})
    CRAWLOS.record_usage(tokens=120, cost_usd=0.002)
    if not CRAWLOS.await_approval(
        f"refund-{order_id}", timeout_seconds=3600, prompt="Approve refund?"
    ):
        return "rejected"
    return CRAWLOS.call_tool(
        "issue_refund", {"order_id": order_id, "amount": order["amount"]}
    )
```

- **Tools duráveis:** cada chamada é gravada; se o processo cair depois da chamada, ela não executa de novo. `CRAWLOS.call_tool(name, arguments)` despacha chamadas pedidas pelo modelo pelo nome. Dentro de um tool ou step, `CRAWLOS.tool_call_id` (alias `CRAWLOS.idempotency_key`) é uma chave estável `"<workflow_id>:<step_id>"` para enviar a provedores externos; ela sobrevive a replays e a tentativas com `@CRAWLOS.tool(durable_retries=True)`.
- **Schemas de tool:** `@CRAWLOS.tool(description=..., parameters=...)` e `CRAWLOS.tool_schemas("openai" | "anthropic")` entregam as definições de função para o modelo.
- **Chamadas de LLM duráveis:** `@CRAWLOS.llm(provider="auto")` ou `CRAWLOS.call_llm(fn, ...)` / `await CRAWLOS.call_llm_async(fn, ...)` executa a chamada ao modelo dentro de um step com checkpoint, então um replay ou uma execução recuperada retorna a resposta gravada em vez de chamar o modelo (e pagar) de novo. Com um orçamento ativo, o uso é extraído de respostas OpenAI, Anthropic, Google (Gemini) ou Bedrock — `provider="auto"` detecta o formato, e listas de chunks de streaming são suportadas — e cobrado em tokens; passe `input_cost_per_1m` / `output_cost_per_1m` para cobrar também o custo em USD. Funções sync, async e generators funcionam; generators são materializados no step e reproduzidos chunk a chunk. Use `record_usage=False` para não cobrar; uma resposta sem informação de uso só levanta erro quando há orçamento ativo. Em corpos de workflow async com orçamento, defina a função de LLM como `async def` ou use `call_llm_async` (chamadas sync levantam um erro claro). Veja [`examples/durable_llm_agent.py`](./examples/durable_llm_agent.py).
- **Budget guard:** defina um padrão por execução com `@CRAWLOS.workflow(budget={...})` ou sobrescreva com `CRAWLOS.set_budget(...)`; `record_usage(...)` e cada chamada de tool persistem o uso e aplicam `max_tokens`, `max_cost_usd`, `max_tool_calls` e `max_duration_seconds` (com relógio seguro para replay). `on_exceed` escolhe `"fail"` (padrão, levanta `CRAWLOSBudgetExceededError`), `"pause"` (espera de forma durável até `pause_timeout_seconds` por um operador; use `pause_suspend=True` para estacionar o workflow em vez de segurar uma thread) ou `"cancel"` (cancela o workflow). Workflows filhos iniciados a partir de uma execução com budget herdam o budget e somam no mesmo contador compartilhado de uso, então limites, pause e cancel valem para a execução inteira; um filho que declara budget próprio (decorator ou `set_budget`) ganha um budget independente para si e seus descendentes. `CRAWLOS.record_llm_usage(response, input_cost_per_1m=..., output_cost_per_1m=...)` extrai o uso de tokens de respostas OpenAI/Anthropic. Retome uma execução pausada com `CRAWLOSClient.extend_budget(id, add={"max_cost_usd": 0.25}, approver="...", note="...")` ou `crawlos workflow budget <id> --extend max_cost_usd=0.25 --approver ... --note ...`; inspecione com `CRAWLOSClient.get_budget(id)` ou `crawlos workflow budget <id>` (funciona para um workflow filho também, resolvendo o budget compartilhado). Corpos de workflow async usam as variantes `_async` (`set_budget_async`, `record_usage_async`, `record_llm_usage_async`, `get_budget_async`, `await_approval_async`) e precisam definir tools como `async def` e usar `await`; chamar uma tool síncrona ou a API de budget síncrona ali levanta um erro claro em vez de bloquear o event loop. Um pedido `pause` disparado de dentro de um step (e não do corpo do workflow) não consegue esperar de forma durável e falha a execução.
- **Aprovações:** `await_approval(topic, prompt=..., details=..., suspend=False)` registra um pedido pendente e espera de forma durável; use `suspend=True` para estacionar o workflow no banco enquanto espera (requer suspend mode), ou `await_approval_async` em corpos async. Resolva com `CRAWLOSClient.approve(workflow_id, topic)` / `reject(...)` e inspecione com `CRAWLOSClient.list_approvals(id)` ou `crawlos workflow approvals <id>`.
- **Loop de agente durável:** `CRAWLOS.run_agent(model, prompt, ...)` (ou `await CRAWLOS.run_agent_async(...)`) conduz o loop de tool calling por você dentro de um `@CRAWLOS.workflow()`: `model(messages, tools)` é gravado como um step de LLM durável (então replays nunca chamam o modelo duas vezes), cada tool pedida roda via `CRAWLOS.call_tool` e `max_steps` limita o loop. Passe `approve_tools=["issue_refund"]` para pausar em `CRAWLOS.await_approval` antes de chamadas sensíveis — uma chamada rejeitada é devolvida ao modelo como resultado de erro em vez de executar. `parse_agent_turn` normaliza dicts simples (`{"tool_calls": [...]}` / `{"final": ...}`), OpenAI Chat Completions, OpenAI Responses API e Anthropic Messages; exceções de tool são devolvidas ao modelo por padrão (`on_tool_error="return"`), enquanto erros de orçamento sempre propagam. Em workflows async, `parallel_tool_calls=True` executa várias tool calls de um turno em paralelo e devolve os resultados na ordem original (aprovações continuam sendo pedidas em sequência). Use `return_transcript=True` para receber um `AgentResult` com a transcrição completa de mensagens, número de turnos e de tool calls. Para continuar uma conversa entre execuções, passe o `messages` do resultado anterior de volta como `history` (é validado e copiado, nunca mutado; os ids de tool call continuam únicos entre turnos, e um `system_prompt` informado substitui uma mensagem `system` no início do `history`). Veja [`examples/durable_agent.py`](./examples/durable_agent.py) e [`examples/durable_chat_agent.py`](./examples/durable_chat_agent.py).
- **Adapters de provedores de modelo:** `crawlos.integrations.openai` (`openai_model` / `openai_model_async`) e `crawlos.integrations.anthropic` (`anthropic_model` / `anthropic_model_async`) transformam os clientes oficiais da OpenAI e Anthropic em callables `model(messages, tools)` para o loop de agente: passe um client configurado ou deixe o adapter criar um a partir das variáveis de ambiente padrão, e ele converte os schemas de tools e a transcrição no formato OpenAI para o formato do provedor (blocos `tool_use` / `tool_result` e `system` no topo, no caso da Anthropic). As chamadas ao modelo continuam gravadas e orçadas. Veja [`examples/durable_agent_providers.py`](./examples/durable_agent_providers.py) (`pip install 'crawlos[openai]'` / `pip install 'crawlos[anthropic]'`).
- **Time travel:** `crawlos workflow fork <id> --step N` reinicia uma execução a partir de um step escolhido depois de publicar um fix. Passe `--input '{"args": [...], "kwargs": {...}}'` (ou uma lista JSON para args posicionais / objeto JSON para kwargs) para reexecutar com outro input; steps antes de `--step` mantêm seus checkpoints, steps a partir de `--step` rodam com o novo input. O mesmo override existe como `input=` em `CRAWLOS.fork_workflow` / `CRAWLOSClient.fork_workflow` (e nas variantes `_async`).
- **OpenAI Agents SDK:** `from crawlos.integrations.openai_agents import crawlos_tools` envolve suas funções `@CRAWLOS.tool` como `FunctionTool`s para `agents.Agent(tools=crawlos_tools())`. As chamadas de tool feitas pelo modelo continuam passando pelo wrapper durável, então são gravadas e contam no orçamento. Veja [`examples/openai_agents_agent.py`](./examples/openai_agents_agent.py) (`pip install openai-agents`).
- **LangGraph / LangChain:** `from crawlos.integrations.langgraph import crawlos_tools` envolve suas funções `@CRAWLOS.tool` como `StructuredTool`s para agentes e nós do LangGraph (ex.: `create_react_agent(model, crawlos_tools())`). As chamadas passam pelo mesmo wrapper durável e contam no orçamento da execução. Veja [`examples/langgraph_agent.py`](./examples/langgraph_agent.py) (`pip install langchain-core langgraph`).
- **PydanticAI:** `from crawlos.integrations.pydantic_ai import crawlos_tools` envolve suas funções `@CRAWLOS.tool` como `Tool`s do PydanticAI para `Agent(model, tools=crawlos_tools())`; o schema dos argumentos vem da assinatura da função. As chamadas passam pelo mesmo wrapper durável e contam no orçamento da execução. Veja [`examples/pydantic_ai_agent.py`](./examples/pydantic_ai_agent.py) (`pip install pydantic-ai`).
- **MCP (Model Context Protocol):** `from crawlos.integrations.mcp import mcp_session, mcp_tools` abre e inicializa uma sessão (`mcp_session({"command": "python", "args": ["server.py"]})` para stdio, ou `mcp_session({"url": "https://...", "transport": "sse", "headers": {...}})` para servidores remotos, padrão `streamable-http`) e registra as tools do servidor como wrappers duráveis de `@CRAWLOS.tool` (`mcp_tools(session, prefix="fs_", names=[...])`). As chamadas são gravadas uma vez por execução, contam em `max_tool_calls` e aparecem em `CRAWLOS.tool_schemas()` para qualquer LLM; os resultados são dicts simples com `isError`, `content` e, opcionalmente, `structuredContent`. Mantenha a sessão aberta enquanto as tools dela puderem ser chamadas. Veja [`examples/mcp_agent.py`](./examples/mcp_agent.py) (`pip install 'crawlos[mcp]'`).

Exemplos executáveis (SQLite, a maioria sem API keys): [`examples/`](./examples/README.md).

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
| `crawlos version` | Mostra a versão da CLI. |
| `crawlos init <name>` | Cria uma aplicação a partir de um template. |
| `crawlos start` | Executa os comandos de start do `crawlos-config.yaml`. |
| `crawlos migrate` | Cria ou migra as tabelas de sistema e executa comandos de `database.migrate`. |
| `crawlos reset` | Reseta o banco de dados de sistema. |
| `crawlos rename-application` | Reatribui as linhas do banco após renomear a aplicação. |
| `crawlos workflow list` | Lista execuções de workflow. |
| `crawlos workflow get <id>` | Mostra o status de uma execução. |
| `crawlos workflow steps <id>` | Inspeciona os steps de uma execução. |
| `crawlos workflow cancel <id>` | Cancela um workflow para que não seja mais retentado automaticamente. |
| `crawlos workflow resume <id>` | Retoma um workflow cancelado. |
| `crawlos workflow fork <id> --step N` | Faz fork de uma execução a partir de um step (com `--input` opcional). |
| `crawlos workflow budget <id>` | Mostra ou estende (`--extend`) o orçamento durável de uma execução. |
| `crawlos workflow approvals <id>` | Lista solicitações de aprovação registradas para um workflow. |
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

Variáveis de ambiente em `${...}` são substituídas na leitura do arquivo. O schema completo está em [`config.schema.json`](./crawlos/config.schema.json).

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
