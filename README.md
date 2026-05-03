# Stoiq

Stoiq é uma biblioteca assíncrona para publicar e consumir tarefas no RabbitMQ usando `aio-pika`.

O nome é uma contraposição ao Dramatiq. Enquanto o Dramatiq organiza o processamento em processos e threads, o Stoiq foi pensado para projetos que preferem um worker `asyncio`, especialmente quando a carga é dominada por I/O. Em serviços que já rodam workers com um processo e uma thread por pod no Kubernetes, e escalam aumentando a quantidade de pods, o Stoiq preserva esse modelo operacional e adiciona concorrência assíncrona real dentro de cada pod.

O objetivo é otimizar processamentos com I/O pesado e reduzir duplicação entre camadas síncronas e assíncronas. Em projetos FastAPI, por exemplo, é comum já existir uma camada com `AsyncMongoClient` no caminho HTTP. Com um worker síncrono, muitas vezes surge uma segunda camada usando `MongoClient`. Com Stoiq, a mesma camada async pode atender HTTP e processamento em background.

Outro ponto central é o retry. O Stoiq não segura mensagens em memória aguardando reentrega. Mensagens com falha são publicadas em filas Rabbit-native de retry, com TTL na própria mensagem e dead-letter routing de volta para a fila principal. Quando as tentativas acabam, a mensagem vai para uma fila `deferred`, onde permanece disponível para inspeção ou reprocessamento futuro.

A compatibilidade com Dramatiq é um objetivo de evolução do projeto, principalmente para permitir migrações graduais. A versão atual foca em manter um modelo familiar de filas, actors e payloads, sem prometer compatibilidade completa com todos os recursos do Dramatiq.

## Recursos

- Workers assíncronos baseados em `asyncio`
- RabbitMQ via `aio-pika`
- Registro de handlers por fila e `actor_name`
- Mensagens JSON com `dataclasses`, sem `pydantic`
- Publicação persistente com `delivery_mode=2`
- Retry Rabbit-native com TTL por mensagem e DLX
- Fila final `deferred` para mensagens que esgotaram as tentativas
- Graceful shutdown com cancelamento de consumo e drenagem de tarefas em andamento

## Instalação

Durante o desenvolvimento local:

```bash
python3.13 -m venv venv
source venv/bin/activate
pip install -e .
```

Para usar a lib em outro projeto via `requirements.txt`:

```txt
stoiq @ git+https://github.com/seu-usuario/stoiq.git@v0.1.0
```

Em produção, prefira fixar uma tag ou commit.

## Conceitos

A API pública gira em torno de três objetos:

- `StoiqWorker`: registra actors, consome filas e publica mensagens
- `StoiqProducer`: publica mensagens em aplicações HTTP, scripts ou serviços externos
- `Message`: representa o payload serializado no RabbitMQ

`RabbitMQWorker` continua disponível como alias, mas `StoiqWorker` é o nome preferido para novos usos.

## Topologia RabbitMQ

Para cada fila principal `foo`, o Stoiq declara:

- fila principal: `foo`
- fila de retry por actor: `foo.retry.<actor_name>`
- fila final de espera/retomada: `foo.deferred`

A fila de retry tem dead-letter routing de volta para a fila principal. O delay é definido no publish da mensagem de retry usando `expiration`, em milissegundos. Quando o TTL da mensagem expira, o RabbitMQ move a mensagem de volta para `foo`. Quando as tentativas acabam, a mensagem é publicada em `foo.deferred`.

O consumo usa ack manual:

- sucesso: `ack`
- erro com tentativas restantes: publica em `retry` e faz `ack` da original
- erro final: publica em `deferred` e faz `ack` da original
- mensagem inválida: `reject(requeue=False)`
- cancelamento durante shutdown: `reject(requeue=REQUEUE_ON_CANCELLED)`

O Stoiq não usa `reject(requeue=True)` como estratégia principal de retry, porque isso causaria redelivery imediato sem backoff controlado.

## Mensagem

Exemplo:

```python
from stoiq import Message

message = Message(
    queue_name="orders",
    actor_name="sync_order",
    args=({"order_id": "123"},),
    kwargs={},
    metadata={"source": "api"},
)
```

Campos principais:

- `queue_name`: fila RabbitMQ de destino
- `actor_name`: actor que deve processar a mensagem
- `args`: argumentos posicionais passados ao handler
- `kwargs`: argumentos nomeados passados ao handler
- `metadata`: metadados livres para rastreamento
- `retry.current_attempt`: tentativa atual registrada após falhas
- `retry.last_error_at`: timestamp UTC do erro mais recente
- `retry.last_error`: resumo do erro mais recente
- `message_id`: id gerado automaticamente
- `created_at`: timestamp UTC de criação

A política de retry pertence ao actor, não à mensagem. Isso permite que mensagens pendentes passem a obedecer à configuração atual do serviço depois de um deploy.

## Configuração

A conexão com RabbitMQ pode ser configurada por variáveis de ambiente ou por argumentos no construtor do worker.

Variáveis disponíveis:

```bash
export RABBITMQ_HOST='localhost'
export RABBITMQ_PORT=5672
export RABBITMQ_USERNAME='guest'
export RABBITMQ_PASSWORD='guest'
export RABBITMQ_HEARTBEAT=180
export MAX_RETRIES=3
export RETRY_DELAY_SECONDS=30
export SHUTDOWN_TIMEOUT_SECONDS=60
export REQUEUE_ON_CANCELLED=true
export LOG_LEVEL='INFO'
export LOG_FORMAT='[%(levelname)s] %(asctime)s: %(message)s'
```

O projeto lê um arquivo `.env` na raiz antes de consultar `os.environ`.

## Consumer

```python
import asyncio

from stoiq import StoiqWorker


worker = StoiqWorker(prefetch_count=10)


@worker.actor(
    "orders",
    "sync_order",
    max_retries=5,
    retry_delay_seconds=10,
)
async def sync_order(payload: dict) -> None:
    print(payload)


async def main() -> None:
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
```

`max_retries` e `retry_delay_seconds` podem ser definidos por actor. Se não forem informados, os valores vêm de `MAX_RETRIES` e `RETRY_DELAY_SECONDS`.

## Producer

O producer público é separado do worker. Ele conecta sob demanda na primeira publicação, reutiliza a mesma conexão nas próximas chamadas e também suporta `async with`.

```python
import asyncio

from stoiq import Message, StoiqProducer


producer = StoiqProducer()


async def main() -> None:
    await producer.enqueue(
        Message(
            queue_name="orders",
            actor_name="sync_order",
            args=({"order_id": "123"},),
            kwargs={},
            metadata={"source": "api"},
        )
    )


if __name__ == "__main__":
    asyncio.run(main())
```

Uso com context manager:

```python
async with StoiqProducer() as producer:
    await producer.enqueue(
        Message(
            queue_name="orders",
            actor_name="sync_order",
            args=({"order_id": "123"},),
        )
    )
```

Para usar como singleton em uma aplicação FastAPI:

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI
from stoiq import StoiqProducer


producer = StoiqProducer()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await producer.connect()
    yield
    await producer.close()


app = FastAPI(lifespan=lifespan)
```

Por padrão, o producer declara a fila principal de destino antes de publicar. Ele não declara filas `retry` ou `deferred`, porque essa topologia depende dos actors registrados no worker.

## Filtrando Filas

Para consumir apenas algumas filas em um processo:

```python
worker = StoiqWorker(
    queues=["orders", "invoices"],
    prefetch_count=20,
)
```

Decorators registrados para filas fora da whitelist são ignorados.

## Parâmetros Do Worker

```python
StoiqWorker(
    queues: list[str] | None = None,
    prefetch_count: int = 2,
    **connection_kwargs,
)
```

`connection_kwargs` é repassado para `aio_pika.connection.make_url(...)`.

Exemplo:

```python
worker = StoiqWorker(
    host="localhost",
    port=5672,
    login="guest",
    password="guest",
    heartbeat=180,
)
```

## Graceful Shutdown

O Stoiq registra handlers para `SIGINT` e `SIGTERM` ao iniciar `run()`.

No shutdown:

- o consumo de novas mensagens é cancelado
- mensagens já em processamento são aguardadas por até `SHUTDOWN_TIMEOUT_SECONDS`
- tasks que ultrapassam o timeout são canceladas
- mensagens canceladas são rejeitadas com `requeue` controlado por `REQUEUE_ON_CANCELLED`
- canal e conexão RabbitMQ são fechados ao final

Também é possível parar manualmente chamando:

```python
worker.request_stop()
```

## Teste Manual Do Retry

Consumer que sempre falha:

```python
import asyncio

from stoiq import StoiqWorker


worker = StoiqWorker()


@worker.actor(
    "orders",
    "sync_order",
    max_retries=2,
    retry_delay_seconds=5,
)
async def always_fail(payload: dict) -> None:
    raise RuntimeError(f"boom: {payload}")


async def main() -> None:
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
```

Producer:

```python
import asyncio

from stoiq import Message, StoiqProducer


producer = StoiqProducer()


async def main() -> None:
    await producer.enqueue(
        Message(
            queue_name="orders",
            actor_name="sync_order",
            args=({"order_id": "123"},),
        )
    )


if __name__ == "__main__":
    asyncio.run(main())
```

Com `max_retries=2` e `retry_delay_seconds=5`, o esperado é:

1. a mensagem falha na fila `orders`
2. ela vai para `orders.retry.sync_order`
3. depois de aproximadamente 5 segundos, volta para `orders`
4. depois da última falha, fica em `orders.deferred`

## Limitações Atuais

- a política de retry atual usa delay fixo por actor
- se uma fila de retry antiga foi criada com `x-message-ttl`, pode ser necessário recriá-la ao migrar para TTL por mensagem
- mensagens inválidas que não puderem ser desserializadas são rejeitadas sem preservação em `deferred`
- 
