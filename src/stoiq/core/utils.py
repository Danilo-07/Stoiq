from datetime import datetime, timezone
from uuid import uuid4


def get_utc_now():
    return datetime.now(timezone.utc)


def create_unique_id() -> str:
    return str(uuid4())
