import asyncio
import json
from copy import deepcopy
from typing import Any, Dict

from aio_pika.abc import AbstractIncomingMessage, AbstractRobustChannel, AbstractRobustQueue
from pamqp.commands import Basic

from stoiq.actor import Actor
from stoiq.core.settings import logger
from stoiq.message import Message


class Queue:
    RETRY_QUEUE_SUFFIX = "retry"
    DEFERRED_QUEUE_SUFFIX = "deferred"

    def __init__(self, name: str, arguments: Dict[str, Any] | None = None) -> None:
        self.name = name
        self.arguments: Dict[str, Any] | None = deepcopy(arguments) if arguments else None
        self._actors: Dict[str, Actor] = {}
        self._channel: AbstractRobustChannel | None = None
        self._main_queue: AbstractRobustQueue | None = None
        self._deferred_queue: AbstractRobustQueue | None = None
        self._retry_queues: Dict[str, AbstractRobustQueue] = {}
        self._consumer_tag: str | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self._requeue_on_cancelled: bool = True

    def add_actor(self, actor: Actor) -> None:
        if actor.name in self._actors:
            raise ValueError(f"Actor '{actor.name}' was declared twice for queue '{self.name}'")
        self._actors[actor.name] = actor

    def check_arguments(self, arguments: Dict[str, Any] | None):
        return bool(self.arguments == arguments)

    async def declare(self, channel: AbstractRobustChannel | None) -> None:
        if channel is None:
            return

        self._channel = channel
        if self._main_queue is None:
            self._main_queue = await channel.declare_queue(
                self.name,
                durable=True,
                arguments=self.arguments
            )

        for actor in self._actors.values():
            retry_queue_name = self.retry_queue_name(actor)
            if retry_queue_name in self._retry_queues:
                continue

            self._retry_queues[retry_queue_name] = await channel.declare_queue(
                retry_queue_name,
                durable=True,
                arguments={
                    "x-dead-letter-exchange": "",
                    "x-dead-letter-routing-key": self.name,
                },
            )

        if self._deferred_queue is None:
            self._deferred_queue = await channel.declare_queue(self.deferred_queue_name, durable=True)

    async def consume(self) -> None:
        if self._main_queue is None:
            raise RuntimeError("Queue is not initialized")
        logger.info("Consuming messages from queue %s", self.name)
        self._consumer_tag = await self._main_queue.consume(self._on_message)

    async def shutdown(self, timeout_seconds: float, requeue_on_cancelled: bool) -> None:
        self._requeue_on_cancelled = requeue_on_cancelled

        if self._main_queue is not None and self._consumer_tag is not None:
            await self._main_queue.cancel(self._consumer_tag)
            self._consumer_tag = None

        if not self._tasks:
            return

        done, pending = await asyncio.wait(self._tasks, timeout=timeout_seconds)
        if pending:
            logger.warning(
                "Queue %s shutdown timeout reached; cancelling %s in-flight task(s)",
                self.name,
                len(pending),
            )
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)

        self._tasks.difference_update(done)

    async def _on_message(self, incoming_message: AbstractIncomingMessage) -> None:
        task = asyncio.create_task(self._process_message(incoming_message))
        self._tasks.add(task)
        task.add_done_callback(self._on_task_done)

    def _on_task_done(self, task: asyncio.Task[None]) -> None:
        self._tasks.discard(task)
        try:
            exception = task.exception()
        except asyncio.CancelledError:
            return

        if exception is not None:
            logger.exception(
                "Message task crashed on queue %s: %s",
                self.name,
                exception,
                exc_info=(type(exception), exception, exception.__traceback__),
            )

    async def _process_message(self, incoming_message: AbstractIncomingMessage) -> None:
        logger.info("Processing message from queue %s: %s", self.name, incoming_message.body)
        message_body = self._load_message(incoming_message.body)
        if message_body is None:
            logger.error("rejecting without requeue")
            await incoming_message.reject(requeue=False)
            return

        actor = self.get_actor(message_body.actor_name)
        if actor is None:
            logger.error(
                'Actor "%s" not found for queue "%s"; moving message to deferred queue "%s"',
                message_body.actor_name,
                self.name,
                self.deferred_queue_name,
            )
            failed_message = message_body.with_retry_failure(error_summary="Actor not found")
            await self._publish_to_queue(self.deferred_queue_name, failed_message)
            await incoming_message.ack()
            return

        try:
            await actor.handle_message(message_body)
        except asyncio.CancelledError:
            logger.warning("Message processing cancelled on queue %s actor %s", self.name, message_body.actor_name)
            await incoming_message.reject(requeue=self._requeue_on_cancelled)
            raise
        except Exception as exc:
            await self._handle_processing_error(exc, actor, message_body)

        await incoming_message.ack()

    def get_actor(self, actor_name: str) -> Actor | None:
        try:
            return self._actors[actor_name]
        except KeyError:
            return None

    @property
    def channel(self) -> AbstractRobustChannel:
        if self._channel is None:
            raise RuntimeError("Queue channel is not initialized")
        return self._channel

    @property
    def deferred_queue_name(self) -> str:
        return f"{self.name}.{self.DEFERRED_QUEUE_SUFFIX}"

    def _load_message(self, body: bytes) -> Message | None:
        logger.debug("%s Received: %s", self.name, body)
        try:
            message_body = json.loads(body.decode())
            return Message.from_dict(message_body)
        except Exception:
            logger.exception("Failed to decode message for queue %s; message: %s", self.name, body)
            return None

    async def _handle_processing_error(
        self,
        exc: Exception,
        actor: Actor,
        message_body: Message,
    ) -> None:
        error_summary = self._format_error_summary(exc)
        logger.exception(
            "Failed to process message from queue %s actor %s payload %s",
            self.name,
            message_body.actor_name,
            message_body.to_dict(),
        )
        failed_message = message_body.with_retry_failure(error_summary=error_summary)

        if failed_message.retry.current_attempt < actor.max_retries:
            retry_queue_name = self.retry_queue_name(actor)
            await self._publish_to_queue(retry_queue_name, failed_message, expiration_ms=actor.retry_delay_ms)
            logger.warning(
                "Message scheduled for retry on queue %s via %s (attempt %s/%s)",
                self.name,
                retry_queue_name,
                failed_message.retry.current_attempt,
                actor.max_retries,
            )
        else:
            await self._publish_to_queue(self.deferred_queue_name, failed_message)
            logger.error(
                "Message moved to deferred queue %s after attempt %s/%s",
                self.deferred_queue_name,
                failed_message.retry.current_attempt,
                actor.max_retries,
            )

    def retry_queue_name(self, actor: Actor) -> str:
        return f"{self.name}.{self.RETRY_QUEUE_SUFFIX}.{actor.name}"

    async def _publish_to_queue(
        self,
        queue_name: str,
        message: Message,
        *,
        expiration_ms: int | None = None,
    ) -> None:
        channel = await self.channel.get_underlay_channel()
        await channel.basic_publish(
            exchange="",
            routing_key=queue_name,
            body=message.to_json().encode("utf-8"),
            properties=Basic.Properties(
                delivery_mode=2,
                content_type="application/json",
                expiration=str(expiration_ms) if expiration_ms is not None else None,
            ),
            mandatory=True,
            immediate=False,
            timeout=None,
        )

    @staticmethod
    def _format_error_summary(exc: Exception, max_length: int = 500) -> str:
        summary = f"{type(exc).__name__}: {exc}".strip()
        if len(summary) <= max_length:
            return summary
        return f"{summary[: max_length - 3]}..."
