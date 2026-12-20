from __future__ import annotations

from dataclasses import dataclass, field
import os
from pathlib import Path


PROJECT_DIR = Path(__file__).resolve().parents[2]
ENV_FILE = PROJECT_DIR / "backend" / ".env"


def _load_env_file(path: Path) -> None:
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        key = key.strip()
        value = value.strip()
        if not key or key in os.environ:
            continue
        if value and value[0] == value[-1] and value[0] in {'"', "'"}:
            value = value[1:-1]
        os.environ[key] = value


_load_env_file(ENV_FILE)
DEFAULT_DATABASE_URL = f"sqlite:///{(PROJECT_DIR / 'data.db').resolve()}"


def _default_path(*parts: str) -> str:
    return str((PROJECT_DIR / Path(*parts)).resolve())


def _as_bool(value: str, default: bool) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(slots=True)
class KafkaSettings:
    bootstrap_servers: str = "127.0.0.1:9092"
    topic_prefix: str = "scheduler"
    group_id: str = "scheduler-engine"
    delivery_timeout_ms: int = 30000
    outbox_lease_seconds: int = 60
    poll_interval_seconds: float = 1.0
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: str | None = None
    sasl_username: str | None = field(default=None, repr=False)
    sasl_password: str | None = field(default=None, repr=False)
    ssl_ca_location: str | None = None
    auto_create_topics: bool = False
    topic_partitions: int = 1
    topic_replication_factor: int = 1
    admin_timeout_seconds: int = 5
    reconcile_interval_seconds: int = 10
    reconnect_interval_seconds: int = 5

    def __post_init__(self):
        from app.workflows.engine import validate_topic_prefix

        validate_topic_prefix(self.topic_prefix)
        for name, lower, upper in (
            ("topic_partitions", 1, 128), ("topic_replication_factor", 1, 10),
            ("admin_timeout_seconds", 1, 30), ("reconcile_interval_seconds", 1, 300),
            ("reconnect_interval_seconds", 1, 300),
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or not lower <= value <= upper:
                raise ValueError(f"invalid Kafka {name}")
        if not self.bootstrap_servers or len(self.bootstrap_servers) > 1024:
            raise ValueError("invalid Kafka bootstrap servers")
        if not self.group_id or len(self.group_id) > 128:
            raise ValueError("invalid Kafka consumer group")
        if not 1000 <= self.delivery_timeout_ms <= 120000:
            raise ValueError("Kafka delivery timeout must be 1000..120000 ms")
        if not self.delivery_timeout_ms / 1000 + 5 <= self.outbox_lease_seconds <= 600:
            raise ValueError("outbox lease must exceed delivery timeout by at least five seconds")
        if not 0.1 <= self.poll_interval_seconds <= 30:
            raise ValueError("Kafka polling interval must be 0.1..30 seconds")
        if self.security_protocol not in {"PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"}:
            raise ValueError("unsupported Kafka security protocol")
        if self.security_protocol.startswith("SASL") and (
            self.sasl_mechanism not in {"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"} or
            not self.sasl_username or not self.sasl_password
        ):
            raise ValueError("Kafka SASL settings are incomplete")


def _kafka_settings() -> KafkaSettings:
    prefix = "SMART_CHEDULER_KAFKA_"
    return KafkaSettings(
        bootstrap_servers=os.getenv(prefix + "BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        topic_prefix=os.getenv(prefix + "TOPIC_PREFIX", "scheduler"),
        group_id=os.getenv(prefix + "GROUP_ID", "scheduler-engine"),
        delivery_timeout_ms=int(os.getenv(prefix + "DELIVERY_TIMEOUT_MS", "30000")),
        outbox_lease_seconds=int(os.getenv(prefix + "OUTBOX_LEASE_SECONDS", "60")),
        poll_interval_seconds=float(os.getenv(prefix + "POLL_INTERVAL_SECONDS", "1")),
        security_protocol=os.getenv(prefix + "SECURITY_PROTOCOL", "PLAINTEXT"),
        sasl_mechanism=os.getenv(prefix + "SASL_MECHANISM"),
        sasl_username=os.getenv(prefix + "SASL_USERNAME"),
        sasl_password=os.getenv(prefix + "SASL_PASSWORD"),
        ssl_ca_location=os.getenv(prefix + "SSL_CA_LOCATION"),
        auto_create_topics=_as_bool(os.getenv(prefix + "AUTO_CREATE_TOPICS"), False),
        topic_partitions=int(os.getenv(prefix + "TOPIC_PARTITIONS", "1")),
        topic_replication_factor=int(os.getenv(prefix + "TOPIC_REPLICATION_FACTOR", "1")),
        admin_timeout_seconds=int(os.getenv(prefix + "ADMIN_TIMEOUT_SECONDS", "5")),
        reconcile_interval_seconds=int(os.getenv(prefix + "RECONCILE_INTERVAL_SECONDS", "10")),
        reconnect_interval_seconds=int(os.getenv(prefix + "RECONNECT_INTERVAL_SECONDS", "5")),
    )


@dataclass(slots=True)
class Settings:
    database_url: str = field(default=DEFAULT_DATABASE_URL, repr=False)
    scheduler_poll_interval_seconds: int = 2
    scheduler_enabled: bool = True
    scheduler_mode: str = "inline"
    auto_create_schema: bool = True
    kafka: KafkaSettings = field(default_factory=KafkaSettings)
    messaging_enabled: bool = False
    manage_db_base_url: str | None = None
    manage_db_username: str | None = None
    manage_db_password: str | None = None
    manage_db_timeout_seconds: int = 15
    xrd_data_dir: str = _default_path("四元数据")
    assistant_base_url: str = ""
    assistant_model: str = ""
    assistant_api_key: str | None = field(default=None, repr=False)
    assistant_database_url: str | None = field(default=None, repr=False)
    assistant_settings_path: str | None = None

    def __post_init__(self):
        if self.scheduler_mode not in {"inline", "external"}:
            raise ValueError("scheduler mode must be inline or external")


def get_settings(*, use_configured_postgres: bool = True) -> Settings:
    settings = Settings(
        assistant_base_url=os.getenv("SMART_CHEDULER_ASSISTANT_BASE_URL", "").strip(),
        assistant_model=os.getenv("SMART_CHEDULER_ASSISTANT_MODEL", "").strip(),
        assistant_api_key=os.getenv("SMART_CHEDULER_ASSISTANT_API_KEY"),
        assistant_database_url=os.getenv("SMART_CHEDULER_ASSISTANT_DATABASE_URL"),
        assistant_settings_path=os.getenv("SMART_CHEDULER_ASSISTANT_SETTINGS_PATH", _default_path("runtime", "assistant-settings.json")),
        kafka=_kafka_settings(),
        messaging_enabled=_as_bool(os.getenv("SMART_CHEDULER_MESSAGING_ENABLED"), False),
        scheduler_mode=os.getenv("SMART_CHEDULER_SCHEDULER_MODE", "inline"),
        database_url=os.getenv("SMART_CHEDULER_DATABASE_URL", DEFAULT_DATABASE_URL),
        scheduler_poll_interval_seconds=int(
            os.getenv("SMART_CHEDULER_POLL_INTERVAL_SECONDS", "2")
        ),
        scheduler_enabled=_as_bool(
            os.getenv("SMART_CHEDULER_SCHEDULER_ENABLED"), True
        ),
        auto_create_schema=_as_bool(
            os.getenv("SMART_CHEDULER_AUTO_CREATE_SCHEMA"), True
        ),
        manage_db_base_url=os.getenv("SMART_CHEDULER_MANAGE_DB_BASE_URL"),
        manage_db_username=os.getenv("SMART_CHEDULER_MANAGE_DB_USERNAME"),
        manage_db_password=os.getenv("SMART_CHEDULER_MANAGE_DB_PASSWORD"),
        manage_db_timeout_seconds=int(
            os.getenv("SMART_CHEDULER_MANAGE_DB_TIMEOUT_SECONDS", "15")
        ),
        xrd_data_dir=os.getenv("SMART_CHEDULER_XRD_DATA_DIR", _default_path("四元数据")),
    )
    if use_configured_postgres and _as_bool(os.getenv("SMART_CHEDULER_USE_CONFIGURED_POSTGRES"), False):
        from app.workflows.assistant_settings import effective_assistant_settings

        target = effective_assistant_settings(settings).database_url
        if not target or not target.startswith(("postgresql://", "postgresql+psycopg://", "postgres://")):
            raise ValueError("启用 PostgreSQL 主库前，请先在配置页保存目标数据库连接。")
        settings.database_url = target
    return settings
