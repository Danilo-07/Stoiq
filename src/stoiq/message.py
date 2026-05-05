import json
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime
from typing import Any

from stoiq.core.utils import create_unique_id, get_utc_now


def _serialize_datetime(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.isoformat()


def _deserialize_datetime(value: str | None) -> datetime | None:
    if value is None:
        return None
    return datetime.fromisoformat(value)


@dataclass(slots=True)
class RetryMetadata:
    current_attempt: int = 0
    last_error_at: datetime | None = None
    last_error: str | None = None

    @classmethod
    def from_dict(cls, payload: dict[str, Any] | None) -> "RetryMetadata":
        payload = payload or {}
        return cls(
            current_attempt=int(payload.get("current_attempt", 0)),
            last_error_at=_deserialize_datetime(payload.get("last_error_at")),
            last_error=payload.get("last_error"),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "current_attempt": self.current_attempt,
            "last_error_at": _serialize_datetime(self.last_error_at),
            "last_error": self.last_error,
        }

    def next_attempt(self, *, error_summary: str) -> "RetryMetadata":
        return replace(
            self,
            current_attempt=self.current_attempt + 1,
            last_error_at=get_utc_now(),
            last_error=error_summary,
        )


@dataclass(slots=True)
class Message:
    queue_name: str
    actor_name: str
    args: tuple[Any, ...] = ()
    kwargs: dict[str, Any] = field(default_factory=dict)
    metadata: dict[str, Any] = field(default_factory=dict)
    retry: RetryMetadata = field(default_factory=RetryMetadata)
    message_id: str = field(default_factory=create_unique_id)
    created_at: datetime = field(default_factory=get_utc_now)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "Message":
        return cls(
            queue_name=payload["queue_name"],
            actor_name=payload["actor_name"],
            args=tuple(payload.get("args", ())),
            kwargs=dict(payload.get("kwargs", {})),
            metadata=dict(payload.get("metadata", {})),
            retry=RetryMetadata.from_dict(payload.get("retry")),
            message_id=payload.get("message_id", create_unique_id()),
            created_at=_deserialize_datetime(payload.get("created_at")) or get_utc_now(),
        )

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["retry"] = self.retry.to_dict()
        payload["created_at"] = _serialize_datetime(self.created_at)
        return payload

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), separators=(",", ":"), default=str)

    def with_retry_failure(self, *, error_summary: str) -> "Message":
        return replace(self, retry=self.retry.next_attempt(error_summary=error_summary))
