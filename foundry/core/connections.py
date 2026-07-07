"""
foundry/core/connections.py
Connection managers for all 5 storage services.
Reads credentials from .env via python-dotenv.
Each manager provides test_connection() → True/False.
PostgreSQL schema and Qdrant collection are created on startup.
"""

import json
import os
import sys

from dotenv import load_dotenv

# Load .env from the foundry/ directory (one level up from core/)
_ENV_PATH = os.path.join(os.path.dirname(__file__), "..", ".env")
load_dotenv(dotenv_path=_ENV_PATH)


# ─────────────────────────────────────────────────────────────────────────────
# Memgraph  (gqlalchemy → bolt)
# ─────────────────────────────────────────────────────────────────────────────

class MemgraphConnection:
    """Wrapper around gqlalchemy.Memgraph with clear error messages."""

    def __init__(self):
        self.host = os.getenv("MEMGRAPH_HOST", "localhost")
        self.port = int(os.getenv("MEMGRAPH_PORT", "7688"))
        self.username = os.getenv("MEMGRAPH_USER", "memgraph")
        self.password = os.getenv("MEMGRAPH_PASSWORD", "foundry")
        self._db = None

    def get_db(self):
        if self._db is None:
            try:
                from gqlalchemy import Memgraph
                self._db = Memgraph(
                    host=self.host,
                    port=self.port,
                    username=self.username,
                    password=self.password,
                )
            except Exception as exc:
                raise ConnectionError(
                    f"[FOUNDRY] Cannot connect to Memgraph at "
                    f"bolt://{self.host}:{self.port} — {exc}\n"
                    f"  Fix: docker compose up -d memgraph"
                ) from exc
        return self._db

    def execute(self, query: str, parameters: dict = None):
        """Run a Cypher query with no return value."""
        db = self.get_db()
        if parameters:
            db.execute(query, parameters)
        else:
            db.execute(query)

    def fetch(self, query: str, parameters: dict = None) -> list:
        """Run a Cypher query and return a list of result dicts."""
        db = self.get_db()
        if parameters:
            return list(db.execute_and_fetch(query, parameters))
        return list(db.execute_and_fetch(query))

    def test_connection(self) -> bool:
        try:
            self.fetch("RETURN 1 AS ok")
            return True
        except Exception:
            return False


# ─────────────────────────────────────────────────────────────────────────────
# TimescaleDB / PostgreSQL  (psycopg2)
# ─────────────────────────────────────────────────────────────────────────────

_PG_SCHEMA = """
CREATE TABLE IF NOT EXISTS connector_records (
    connector_id UUID PRIMARY KEY,
    name TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'alive',
    last_successful_pull TIMESTAMPTZ DEFAULT NOW(),
    stale_threshold_mins INT DEFAULT 30,
    schema_hash TEXT DEFAULT '',
    schema_hash_history JSONB DEFAULT '[]',
    classes_fed JSONB DEFAULT '[]',
    records_per_minute FLOAT DEFAULT 0.0
);

CREATE TABLE IF NOT EXISTS ontology_change_events (
    event_id UUID PRIMARY KEY,
    event_type TEXT NOT NULL,
    entity_id UUID NOT NULL,
    timestamp TIMESTAMPTZ DEFAULT NOW(),
    severity TEXT NOT NULL DEFAULT 'info',
    before_state JSONB DEFAULT '{}',
    after_state JSONB DEFAULT '{}',
    triggered_by TEXT NOT NULL DEFAULT 'auto_inference',
    rolled_back BOOLEAN DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS class_boundary_decisions (
    decision_id UUID PRIMARY KEY,
    timestamp TIMESTAMPTZ DEFAULT NOW(),
    incoming_field_set JSONB NOT NULL,
    overlap_scores JSONB DEFAULT '{}',
    decision TEXT NOT NULL,
    target_class_id UUID,
    confidence FLOAT DEFAULT 1.0,
    human_reviewed BOOLEAN DEFAULT FALSE,
    override_reason TEXT
);
"""


class TimescaleConnection:
    """psycopg2 connection to TimescaleDB / PostgreSQL."""

    def __init__(self):
        self.dsn = os.getenv(
            "TIMESCALE_URI",
            "postgresql://foundry:foundry@localhost:5434/foundry"
        )
        self._conn = None

    def get_conn(self):
        import psycopg
        from psycopg.rows import dict_row
        if self._conn is None or self._conn.closed:
            try:
                self._conn = psycopg.connect(self.dsn, autocommit=True)
            except Exception as exc:
                raise ConnectionError(
                    f"[FOUNDRY] Cannot connect to TimescaleDB at {self.dsn} — {exc}\n"
                    f"  Fix: docker compose up -d timescaledb"
                ) from exc
        return self._conn

    def execute(self, sql: str, params=None):
        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute(sql, params)

    def fetch(self, sql: str, params=None) -> list:
        from psycopg.rows import dict_row
        conn = self.get_conn()
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql, params)
            return cur.fetchall()

    def ensure_schema(self):
        """Create all required tables if they don't exist yet."""
        conn = self.get_conn()
        with conn.cursor() as cur:
            cur.execute(_PG_SCHEMA)

    def test_connection(self) -> bool:
        try:
            self.fetch("SELECT 1 AS ok")
            return True
        except Exception:
            return False


# ─────────────────────────────────────────────────────────────────────────────
# Qdrant  (qdrant-client)
# ─────────────────────────────────────────────────────────────────────────────

_QDRANT_COLLECTION = "ontology_embeddings"
_QDRANT_VECTOR_SIZE = 768


class QdrantConnection:
    """Qdrant vector DB connection. Creates collection + payload indexes on startup."""

    def __init__(self):
        self.host = os.getenv("QDRANT_HOST", "localhost")
        self.port = int(os.getenv("QDRANT_PORT", "6335"))
        self._client = None

    def get_client(self):
        if self._client is None:
            try:
                from qdrant_client import QdrantClient
                self._client = QdrantClient(host=self.host, port=self.port)
            except Exception as exc:
                raise ConnectionError(
                    f"[FOUNDRY] Cannot connect to Qdrant at "
                    f"{self.host}:{self.port} — {exc}\n"
                    f"  Fix: docker compose up -d qdrant"
                ) from exc
        return self._client

    def ensure_collection(self):
        """Create the ontology_embeddings collection with payload indexes if absent."""
        from qdrant_client.models import Distance, PayloadSchemaType, VectorParams

        client = self.get_client()
        existing = [c.name for c in client.get_collections().collections]
        if _QDRANT_COLLECTION not in existing:
            client.create_collection(
                collection_name=_QDRANT_COLLECTION,
                vectors_config=VectorParams(
                    size=_QDRANT_VECTOR_SIZE,
                    distance=Distance.COSINE,
                ),
            )
            # Indexed payload fields for fast filtered searches
            for field_name, schema_type in [
                ("class_id",    PayloadSchemaType.KEYWORD),
                ("entity_type", PayloadSchemaType.KEYWORD),
                ("status",      PayloadSchemaType.KEYWORD),
                ("confidence",  PayloadSchemaType.FLOAT),
            ]:
                client.create_payload_index(
                    collection_name=_QDRANT_COLLECTION,
                    field_name=field_name,
                    field_schema=schema_type,
                )

    def test_connection(self) -> bool:
        try:
            self.get_client().get_collections()
            return True
        except Exception:
            return False


# ─────────────────────────────────────────────────────────────────────────────
# Redis  (redis-py)
# ─────────────────────────────────────────────────────────────────────────────

class RedisConnection:
    """Redis 7 connection with password auth."""

    def __init__(self):
        self.host = os.getenv("REDIS_HOST", "localhost")
        self.port = int(os.getenv("REDIS_PORT", "6380"))
        self.password = os.getenv("REDIS_PASSWORD", "foundry")
        self._client = None

    def get_client(self):
        if self._client is None:
            try:
                import redis
                self._client = redis.Redis(
                    host=self.host,
                    port=self.port,
                    password=self.password,
                    decode_responses=True,
                    socket_connect_timeout=3,
                )
            except Exception as exc:
                raise ConnectionError(
                    f"[FOUNDRY] Cannot connect to Redis at "
                    f"{self.host}:{self.port} — {exc}\n"
                    f"  Fix: docker compose up -d redis"
                ) from exc
        return self._client

    def test_connection(self) -> bool:
        try:
            return self.get_client().ping()
        except Exception:
            return False


# ─────────────────────────────────────────────────────────────────────────────
# MinIO  (minio python client)
# ─────────────────────────────────────────────────────────────────────────────

class MinioConnection:
    """MinIO S3-compatible object store connection."""

    def __init__(self):
        self.endpoint = os.getenv("MINIO_ENDPOINT", "localhost:9002")
        self.access_key = os.getenv("MINIO_ACCESS_KEY", "foundry")
        self.secret_key = os.getenv("MINIO_SECRET_KEY", "foundry123")
        self.bucket = os.getenv("MINIO_BUCKET", "rescue-bucket")
        self._client = None

    def get_client(self):
        if self._client is None:
            try:
                from minio import Minio
                self._client = Minio(
                    self.endpoint,
                    access_key=self.access_key,
                    secret_key=self.secret_key,
                    secure=False,
                )
            except Exception as exc:
                raise ConnectionError(
                    f"[FOUNDRY] Cannot connect to MinIO at "
                    f"{self.endpoint} — {exc}\n"
                    f"  Fix: docker compose up -d minio"
                ) from exc
        return self._client

    def ensure_bucket(self):
        """Create the rescue bucket if it doesn't exist."""
        client = self.get_client()
        if not client.bucket_exists(self.bucket):
            client.make_bucket(self.bucket)

    def test_connection(self) -> bool:
        try:
            list(self.get_client().list_buckets())
            return True
        except Exception:
            return False


# ─────────────────────────────────────────────────────────────────────────────
# Convenience: initialise all services at once
# ─────────────────────────────────────────────────────────────────────────────

def init_all() -> tuple[
    MemgraphConnection,
    TimescaleConnection,
    QdrantConnection,
    RedisConnection,
    MinioConnection,
]:
    """
    Connect to every service, create schema / collections / buckets,
    and return the connection objects.
    """
    mg   = MemgraphConnection()
    ts   = TimescaleConnection()
    qd   = QdrantConnection()
    rd   = RedisConnection()
    mio  = MinioConnection()

    ts.ensure_schema()
    qd.ensure_collection()
    mio.ensure_bucket()

    return mg, ts, qd, rd, mio
