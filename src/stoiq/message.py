import json
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4


def get_utc_now_timestamp() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def create_unique_id() -> str:
    return str(uuid4())


@dataclass(slots=True)
class RetryMetadata:
    attempts: int = 0
    requeue_timestamp: int | None = None
    traceback: str | None = None

    @classmethod
    def from_dict(cls, payload: dict[str, Any] | None) -> "RetryMetadata":
        payload = payload or {}
        return cls(
            attempts=int(payload.get("attempts", 0)),
            requeue_timestamp=payload.get("requeue_timestamp"),
            traceback=payload.get("traceback"),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "attempts": self.attempts,
            "requeue_timestamp": self.requeue_timestamp,
            "traceback": self.traceback,
        }

    def next_attempt(self, *, error_summary: str) -> "RetryMetadata":
        return replace(
            self,
            attempts=self.attempts + 1,
            requeue_timestamp=get_utc_now_timestamp(),
            traceback=error_summary
        )


@dataclass(slots=True)
class Message:
    queue_name: str
    actor_name: str
    args: tuple[Any, ...]
    kwargs: dict
    retries: RetryMetadata = field(default_factory=RetryMetadata)
    message_id: str = field(default_factory=create_unique_id)
    message_timestamp: int = field(default_factory=get_utc_now_timestamp)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "Message":
        return cls(
            queue_name=payload["queue_name"],
            actor_name=payload["actor_name"],
            args=tuple(payload.get("args", ())),
            kwargs=dict(payload.get("kwargs", {})),
            retries=RetryMetadata.from_dict(payload.get("retries")),
            message_id=payload.get("message_id", create_unique_id()),
            message_timestamp=payload.get("message_timestamp") or get_utc_now_timestamp(),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), separators=(",", ":"), default=str)

    def with_retry_failure(self, *, error_summary: str) -> "Message":
        return replace(self, retries=self.retries.next_attempt(error_summary=error_summary))
