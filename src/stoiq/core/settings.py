import logging
import os
from dataclasses import dataclass
from pathlib import Path


def _load_dotenv(env_file: str = ".env") -> None:
    env_path = Path(env_file)
    if not env_path.exists():
        return

    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue

        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        os.environ.setdefault(key, value)


def _get_str(name: str, default: str) -> str:
    return os.getenv(name, default)


def _get_int(name: str, default: int) -> int:
    value = os.getenv(name)
    if value is None:
        return default
    return int(value)


def _get_float(name: str, default: float) -> float:
    value = os.getenv(name)
    if value is None:
        return default
    return float(value)


def _get_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True, slots=True)
class EnvironmentVars:
    app_name: str = "stoiq"
    version: str = "0.1.0"
    log_level: str = "INFO"
    log_format: str = "[%(levelname)s] %(asctime)s: %(message)s"
    max_concurrency: int = 1
    prefetch_count: int = 1
    max_retries: int = 3
    retry_delay_seconds: float = 30
    shutdown_timeout_seconds: float = 60
    requeue_on_cancelled: bool = True
    db_host: str = "localhost"
    db_port: str = "27017"
    db_username: str = ""
    db_password: str = ""
    db_uri_scheme: str = "mongodb"
    db_database_name: str = "lalala"
    rabbitmq_username: str = ""
    rabbitmq_password: str = ""
    rabbitmq_host: str = "localhost"
    rabbitmq_port: int = 5672
    rabbitmq_heartbeat: int = 180

    @classmethod
    def load(cls) -> "EnvironmentVars":
        _load_dotenv()
        defaults = cls()
        return cls(
            app_name=_get_str("APP_NAME", defaults.app_name),
            version=_get_str("VERSION", defaults.version),
            log_level=_get_str("LOG_LEVEL", defaults.log_level),
            log_format=_get_str("LOG_FORMAT", defaults.log_format),
            max_concurrency=_get_int("MAX_CONCURRENCY", defaults.max_concurrency),
            prefetch_count=_get_int("PREFETCH_COUNT", defaults.prefetch_count),
            max_retries=_get_int("MAX_RETRIES", defaults.max_retries),
            retry_delay_seconds=_get_float("RETRY_DELAY_SECONDS", defaults.retry_delay_seconds),
            shutdown_timeout_seconds=_get_float("SHUTDOWN_TIMEOUT_SECONDS", defaults.shutdown_timeout_seconds),
            requeue_on_cancelled=_get_bool("REQUEUE_ON_CANCELLED", defaults.requeue_on_cancelled),
            db_host=_get_str("DB_HOST", defaults.db_host),
            db_port=_get_str("DB_PORT", defaults.db_port),
            db_username=_get_str("DB_USERNAME", defaults.db_username),
            db_password=_get_str("DB_PASSWORD", defaults.db_password),
            db_uri_scheme=_get_str("DB_URI_SCHEME", defaults.db_uri_scheme),
            db_database_name=_get_str("DB_DATABASE_NAME", defaults.db_database_name),
            rabbitmq_username=_get_str("RABBITMQ_USERNAME", defaults.rabbitmq_username),
            rabbitmq_password=_get_str("RABBITMQ_PASSWORD", defaults.rabbitmq_password),
            rabbitmq_host=_get_str("RABBITMQ_HOST", defaults.rabbitmq_host),
            rabbitmq_port=_get_int("RABBITMQ_PORT", defaults.rabbitmq_port),
            rabbitmq_heartbeat=_get_int("RABBITMQ_HEARTBEAT", defaults.rabbitmq_heartbeat),
        )


ENV_VARS = EnvironmentVars.load()

logger = logging.getLogger()
if not logger.handlers:  # pragma: no cover
    logger_handler = logging.StreamHandler()
    logger_handler.setFormatter(logging.Formatter(ENV_VARS.log_format))
    logger.addHandler(logger_handler)
logger.setLevel(ENV_VARS.log_level)
