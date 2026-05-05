import asyncio
from collections.abc import Awaitable, Callable
from signal import SIGINT, SIGTERM
from typing import Any, Dict, Optional

from aio_pika import connect_robust
from aio_pika.abc import AbstractRobustChannel, AbstractRobustConnection
from aio_pika.connection import make_url
from pamqp.commands import Basic
from yarl import URL

from stoiq.actor import Actor
from stoiq.core.settings import ENV_VARS, logger
from stoiq.message import Message
from stoiq.rmq_queue import Queue


class StoiqWorker:
    def __init__(
        self,
        queues: list[str] = None,
        prefetch_count: int = 2,
        **connection_kwargs: Any,
    ) -> None:
        self._consumer_whitelist = queues or []
        self.prefetch_count = prefetch_count
        self._queues: dict[str, Queue] = {}
        self._connection_url: URL = make_url(**(connection_kwargs or self._default_connection_kwargs()))
        self._connection: Optional[AbstractRobustConnection] = None
        self._channel: Optional[AbstractRobustChannel] = None
        self.async_loop = None
        self._shutdown_event = asyncio.Event()
        self._shutdown_lock = asyncio.Lock()
        self._is_shutting_down = False

    def actor(
        self,
        queue_name: str,
        actor_name: str,
        *,
        queue_arguments: Dict[str, Any] | None = None,
        max_retries: int | None = None,
        retry_delay_seconds: float | None = None,
    ) -> Callable[[Callable[[dict], Awaitable[None]]], Callable[[dict], Awaitable[None]]]:
        def decorator(function: Callable[[dict], Awaitable[None]]) -> Callable[[dict], Awaitable[None]]:
            queue = self._get_queue(queue_name, queue_arguments)
            if queue is None:
                return function

            queue.add_actor(
                Actor(
                    actor_name,
                    function,
                    max_retries=ENV_VARS.max_retries if max_retries is None else max_retries,
                    retry_delay_seconds=(
                        ENV_VARS.retry_delay_seconds if retry_delay_seconds is None else retry_delay_seconds
                    ),
                )
            )
            return function

        return decorator

    async def run(self) -> None:
        self.async_loop = asyncio.get_running_loop()
        for signame in (SIGINT, SIGTERM):
            self.async_loop.add_signal_handler(signame, self._shutdown_event.set)

        await self._connect()
        logger.info("worker_started")

        for queue in self._queues.values():
            logger.info("Starting queue %s", queue.name)
            await queue.consume()

        try:
            await self._shutdown_event.wait()
        finally:
            await self.shutdown()

    def request_stop(self) -> None:
        self._shutdown_event.set()

    async def shutdown(self) -> None:
        async with self._shutdown_lock:
            if self._is_shutting_down:
                return
            self._is_shutting_down = True

            logger.info("worker_stopping")

            for queue in self._queues.values():
                await queue.shutdown(
                    timeout_seconds=ENV_VARS.shutdown_timeout_seconds,
                    requeue_on_cancelled=ENV_VARS.requeue_on_cancelled,
                )

            if self._channel is not None:
                await self._channel.close()
                self._channel = None

            if self._connection is not None:
                await self._connection.close()
                self._connection = None

            logger.info("worker_stopped")

    async def _connect(self) -> None:
        self._connection = await connect_robust(self._connection_url)
        self._channel = await self._connection.channel()
        await self._channel.set_qos(prefetch_count=self.prefetch_count)

        for queue in self._queues.values():
            await queue.declare(self._channel)

    def _get_queue(self, queue_name: str, queue_arguments: Dict[str, Any] | None = None) -> Optional[Queue]:
        if self._consumer_whitelist and queue_name not in self._consumer_whitelist:
            return None

        queue = self._queues.get(queue_name)
        if queue is None:
            queue = Queue(queue_name, queue_arguments)
            self._queues[queue_name] = queue
        elif queue.check_arguments(queue_arguments) is False:
            raise ValueError(
                f"Invalid arguments '{queue_arguments}' declared for queue '{queue_name}'"
                f" with arguments '{queue.arguments}'")

        return queue

    @staticmethod
    def _default_connection_kwargs() -> dict[str, Any]:
        return {
            "host": ENV_VARS.rabbitmq_host,
            "port": ENV_VARS.rabbitmq_port,
            "login": ENV_VARS.rabbitmq_username,
            "password": ENV_VARS.rabbitmq_password,
            "heartbeat": ENV_VARS.rabbitmq_heartbeat,
        }

    async def enqueue(self, message: Message) -> None:
        if self._channel is None:
            raise RuntimeError("Worker is not connected")

        queue = self._get_queue(message.queue_name)
        if queue is None:
            queue = Queue(message.queue_name)

        await queue.declare(self._channel)

        channel = await self._channel.get_underlay_channel()
        await channel.basic_publish(
            exchange="",
            routing_key=queue.name,
            body=message.to_json().encode("utf-8"),
            properties=Basic.Properties(delivery_mode=2, content_type="application/json"),
            mandatory=True,
            immediate=False,
            timeout=None,
        )
