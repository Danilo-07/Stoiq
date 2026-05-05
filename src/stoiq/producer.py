import asyncio
from typing import Any, Dict, Optional

from aio_pika import connect_robust
from aio_pika.abc import AbstractRobustChannel, AbstractRobustConnection
from aio_pika.connection import make_url
from pamqp.commands import Basic
from yarl import URL

from stoiq.core.settings import ENV_VARS
from stoiq.message import Message


class StoiqProducer:
    def __init__(
        self,
        *,
        declare_queues: bool = True,
        **connection_kwargs: Any,
    ) -> None:
        self.declare_queues = declare_queues
        self._connection_url: URL = make_url(**(connection_kwargs or self._default_connection_kwargs()))
        self._connection: Optional[AbstractRobustConnection] = None
        self._channel: Optional[AbstractRobustChannel] = None
        self._connect_lock = asyncio.Lock()
        self._declared_queues: set[str] = set()

    async def __aenter__(self) -> "StoiqProducer":
        await self.connect()
        return self

    async def __aexit__(self, exc_type: object, exc: object, traceback: object) -> None:
        await self.close()

    async def connect(self) -> None:
        await self._connect_once()

    async def close(self) -> None:
        async with self._connect_lock:
            if self._channel is not None:
                await self._channel.close()
                self._channel = None

            if self._connection is not None:
                await self._connection.close()
                self._connection = None

            self._declared_queues.clear()

    async def send(
        self,
        queue_name: str,
        actor_name: str,
        payload: dict,
        *,
        declare_queue: bool | None = None,
        queue_arguments: Dict[str, Any] | None = None
    ) -> None:
        message = Message(
            queue_name=queue_name,
            actor_name=actor_name,
            args=(payload,),
            kwargs={},
            metadata={"source": "api"},
        )
        await self.enqueue(message, declare_queue=declare_queue, queue_arguments=queue_arguments)

    async def enqueue(
        self,
        message: Message,
        *,
        declare_queue: bool | None = None,
        queue_arguments: Dict[str, Any] | None = None
    ) -> None:
        await self._connect_once()

        should_declare_queue = self.declare_queues if declare_queue is None else declare_queue
        if should_declare_queue:
            await self._declare_queue(message.queue_name, queue_arguments)

        channel = await self.channel.get_underlay_channel()
        await channel.basic_publish(
            exchange="",
            routing_key=message.queue_name,
            body=message.to_json().encode("utf-8"),
            properties=Basic.Properties(delivery_mode=2, content_type="application/json"),
            mandatory=True,
            immediate=False,
            timeout=None,
        )

    @property
    def channel(self) -> AbstractRobustChannel:
        if self._channel is None:
            raise RuntimeError("Producer is not connected")
        return self._channel

    async def _connect_once(self) -> None:
        if self._channel is not None:
            return

        async with self._connect_lock:
            if self._channel is not None:
                return

            self._connection = await connect_robust(self._connection_url)
            self._channel = await self._connection.channel()

    async def _declare_queue(self, queue_name: str, queue_arguments: Dict[str, Any] | None = None) -> None:
        if queue_name in self._declared_queues:
            return

        await self.channel.declare_queue(queue_name, durable=True, arguments=queue_arguments)
        self._declared_queues.add(queue_name)

    @staticmethod
    def _default_connection_kwargs() -> dict[str, Any]:
        return {
            "host": ENV_VARS.rabbitmq_host,
            "port": ENV_VARS.rabbitmq_port,
            "login": ENV_VARS.rabbitmq_username,
            "password": ENV_VARS.rabbitmq_password,
            "heartbeat": ENV_VARS.rabbitmq_heartbeat,
        }
