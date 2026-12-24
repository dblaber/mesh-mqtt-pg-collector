"""PostgreSQL database operations for packet history and node info.

Follows the same schema and upsert logic as malla's postgres_writer.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone

import psycopg2
from psycopg2 import pool

from .config import PostgresConfig

logger = logging.getLogger(__name__)

_db_pool: pool.SimpleConnectionPool | None = None


def init_pool(config: PostgresConfig) -> None:
    """Initialize the PostgreSQL connection pool and ensure tables exist."""
    global _db_pool
    if _db_pool is not None:
        return

    try:
        _db_pool = psycopg2.pool.SimpleConnectionPool(
            minconn=1,
            maxconn=5,
            host=config.host,
            port=config.port,
            user=config.user,
            password=config.password,
            dbname=config.dbname,
        )
        logger.info("PostgreSQL connection pool initialized")

        conn = get_connection()
        if conn:
            try:
                _create_tables(conn)
                _create_meshcore_tables(conn)
            finally:
                release_connection(conn)

    except psycopg2.OperationalError as e:
        logger.error("Failed to connect to PostgreSQL: %s", e)
        _db_pool = None
        raise


def get_connection():
    """Get a connection from the pool."""
    if not _db_pool:
        return None
    try:
        return _db_pool.getconn()
    except Exception as e:
        logger.error("Failed to get connection from pool: %s", e)
        return None


def release_connection(conn) -> None:
    """Release a connection back to the pool."""
    if _db_pool and conn:
        _db_pool.putconn(conn)


def close_pool() -> None:
    """Close all connections in the pool."""
    global _db_pool
    if _db_pool:
        _db_pool.closeall()
        _db_pool = None
        logger.info("PostgreSQL connection pool closed")


def _create_tables(conn) -> None:
    """Create tables if they do not already exist.

    Schema matches the user-provided DDL with BIGINT node IDs.
    """
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS packet_history (
                    id SERIAL PRIMARY KEY,
                    "timestamp" TIMESTAMP WITH TIME ZONE NOT NULL,
                    topic TEXT NOT NULL,
                    from_node_id BIGINT,
                    to_node_id BIGINT,
                    portnum BIGINT,
                    portnum_name TEXT,
                    gateway_id TEXT,
                    channel_id TEXT,
                    mesh_packet_id BIGINT,
                    rssi BIGINT,
                    snr REAL,
                    hop_limit INTEGER,
                    hop_start INTEGER,
                    payload_length INTEGER,
                    raw_payload BYTEA,
                    processed_successfully BOOLEAN DEFAULT TRUE,
                    message_type TEXT,
                    raw_service_envelope BYTEA,
                    parsing_error TEXT,
                    via_mqtt BOOLEAN,
                    want_ack BOOLEAN,
                    priority INTEGER,
                    delayed INTEGER,
                    channel_index INTEGER,
                    rx_time INTEGER,
                    pki_encrypted BOOLEAN,
                    next_hop BIGINT,
                    relay_node BIGINT,
                    tx_after BIGINT,
                    UNIQUE(mesh_packet_id, gateway_id)
                );
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS node_info (
                    node_id BIGINT PRIMARY KEY,
                    hex_id TEXT,
                    long_name TEXT,
                    short_name TEXT,
                    hw_model TEXT,
                    role TEXT,
                    primary_channel TEXT,
                    is_licensed BOOLEAN,
                    mac_address TEXT,
                    first_seen TIMESTAMP WITH TIME ZONE NOT NULL,
                    last_updated TIMESTAMP WITH TIME ZONE NOT NULL
                );
            """)
        conn.commit()
        logger.info("PostgreSQL tables checked/created successfully")
    except Exception as e:
        conn.rollback()
        logger.error("Error creating tables: %s", e)


def _create_meshcore_tables(conn) -> None:
    """Create the MeshCore feed tables if they do not already exist.

    These are separate from the Meshtastic ``packet_history``/``node_info``
    tables: MeshCore JSON snoop documents (rx/status/metrics/tx) land here.
    Every table also carries the full source document as ``payload`` JSONB so
    nothing is lost to schema drift.
    """
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS meshcore_packets (
                    id BIGSERIAL PRIMARY KEY,
                    "timestamp" TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
                    event_ts TIMESTAMP WITH TIME ZONE,
                    topic TEXT NOT NULL,
                    seq BIGINT,
                    slot TEXT,
                    protocol TEXT,
                    kind TEXT,
                    packet_type TEXT,
                    decoded BOOLEAN,
                    dup BOOLEAN,
                    tried_default BOOLEAN,
                    len INTEGER,
                    rssi INTEGER,
                    snr REAL,
                    hops INTEGER,
                    hop_start INTEGER,
                    path TEXT,
                    channel TEXT,
                    channel_hash INTEGER,
                    from_node TEXT,
                    to_node TEXT,
                    msg_id TEXT,
                    mc_dest_hash INTEGER,
                    mc_src_hash INTEGER,
                    portnum BIGINT,
                    name TEXT,
                    text TEXT,
                    preview TEXT,
                    route TEXT,
                    framing JSONB,
                    payload JSONB NOT NULL,
                    msg_hash TEXT
                );
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_meshcore_packets_event_ts
                    ON meshcore_packets (event_ts);
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_meshcore_packets_msg_hash
                    ON meshcore_packets (msg_hash);
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS meshcore_status (
                    id BIGSERIAL PRIMARY KEY,
                    "timestamp" TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
                    event_ts TIMESTAMP WITH TIME ZONE,
                    topic TEXT NOT NULL,
                    client_id TEXT,
                    radio TEXT,
                    online BOOLEAN,
                    rx BIGINT,
                    tx BIGINT,
                    relayed BIGINT,
                    dup BIGINT,
                    skip BIGINT,
                    mc_raw BIGINT,
                    mc_fwd BIGINT,
                    mc_dup BIGINT,
                    crc_err BIGINT,
                    hdr_err BIGINT,
                    tx_err BIGINT,
                    budget_drops BIGINT,
                    duty_used_ms BIGINT,
                    duty_budget_ms BIGINT,
                    uptime_s BIGINT,
                    neighbours INTEGER,
                    slot_switches BIGINT,
                    monitor BOOLEAN,
                    survey BOOLEAN,
                    identity JSONB,
                    slots JSONB,
                    payload JSONB NOT NULL
                );
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_meshcore_status_event_ts
                    ON meshcore_status (event_ts);
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS meshcore_metrics (
                    id BIGSERIAL PRIMARY KEY,
                    "timestamp" TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
                    event_ts TIMESTAMP WITH TIME ZONE,
                    topic TEXT NOT NULL,
                    radio TEXT,
                    bus JSONB,
                    counters JSONB,
                    gauge JSONB,
                    identity JSONB,
                    slots JSONB,
                    payload JSONB NOT NULL
                );
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_meshcore_metrics_event_ts
                    ON meshcore_metrics (event_ts);
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS meshcore_tx (
                    id BIGSERIAL PRIMARY KEY,
                    "timestamp" TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
                    event_ts TIMESTAMP WITH TIME ZONE,
                    topic TEXT NOT NULL,
                    seq BIGINT,
                    radio TEXT,
                    kind TEXT,
                    line TEXT,
                    chip JSONB,
                    payload JSONB NOT NULL
                );
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_meshcore_tx_event_ts
                    ON meshcore_tx (event_ts);
            """)
        conn.commit()
        logger.info("MeshCore tables checked/created successfully")
    except Exception as e:
        conn.rollback()
        logger.error("Error creating MeshCore tables: %s", e)


def insert_meshcore_packet(packet_data: dict) -> None:
    """Insert one MeshCore rx document into meshcore_packets."""
    _insert_meshcore("meshcore_packets", packet_data)


def insert_meshcore_status(status_data: dict) -> None:
    """Insert one MeshCore status document into meshcore_status."""
    _insert_meshcore("meshcore_status", status_data)


def insert_meshcore_metrics(metrics_data: dict) -> None:
    """Insert one MeshCore metrics document into meshcore_metrics."""
    _insert_meshcore("meshcore_metrics", metrics_data)


def insert_meshcore_tx(tx_data: dict) -> None:
    """Insert one MeshCore tx document into meshcore_tx."""
    _insert_meshcore("meshcore_tx", tx_data)


_MESHCORE_COLUMNS = {
    "meshcore_packets": [
        "event_ts", "topic", "seq", "slot", "protocol", "kind", "packet_type",
        "decoded", "dup", "tried_default", "len", "rssi", "snr", "hops",
        "hop_start", "path", "channel", "channel_hash", "from_node", "to_node",
        "msg_id", "mc_dest_hash", "mc_src_hash", "portnum", "name", "text",
        "preview", "route", "framing", "payload", "msg_hash",
    ],
    "meshcore_status": [
        "event_ts", "topic", "client_id", "radio", "online", "rx", "tx",
        "relayed", "dup", "skip", "mc_raw", "mc_fwd", "mc_dup", "crc_err",
        "hdr_err", "tx_err", "budget_drops", "duty_used_ms", "duty_budget_ms",
        "uptime_s", "neighbours", "slot_switches", "monitor", "survey",
        "identity", "slots", "payload",
    ],
    "meshcore_metrics": [
        "event_ts", "topic", "radio", "bus", "counters", "gauge", "identity",
        "slots", "payload",
    ],
    "meshcore_tx": [
        "event_ts", "topic", "seq", "radio", "kind", "line", "chip", "payload",
    ],
}


def _insert_meshcore(table: str, row: dict) -> None:
    """Insert a row into one of the meshcore_* tables.

    Columns are whitelisted per table; unknown keys are ignored. Failures are
    logged, never raised — a bad MeshCore document must not take down the
    Meshtastic collection path sharing this process.
    """
    conn = get_connection()
    if not conn:
        logger.warning("No database connection available, dropping MeshCore row")
        return

    columns = _MESHCORE_COLUMNS[table]
    data = {k: row.get(k) for k in columns}
    # event_ts is the feed's own epoch; fall back to insert time.
    if data.get("event_ts") is None:
        data["event_ts"] = datetime.now(tz=timezone.utc)

    col_list = ", ".join(columns)
    placeholders = ", ".join(f"%({c})s" for c in columns)
    try:
        with conn.cursor() as cur:
            cur.execute(
                f'INSERT INTO {table} ({col_list}) VALUES ({placeholders});',
                data,
            )
        conn.commit()
    except Exception as e:
        conn.rollback()
        logger.error("Error inserting MeshCore row into %s: %s", table, e)
    finally:
        release_connection(conn)


def insert_packet(packet_data: dict) -> None:
    """Insert a packet into the packet_history table.

    Uses ON CONFLICT (mesh_packet_id, gateway_id) DO NOTHING to deduplicate.
    """
    conn = get_connection()
    if not conn:
        logger.warning("No database connection available, dropping packet")
        return

    # Convert numeric timestamp to datetime if needed
    ts = packet_data.get("timestamp")
    if isinstance(ts, (int, float)):
        packet_data["timestamp"] = datetime.fromtimestamp(ts, tz=timezone.utc)
    elif ts is None:
        packet_data["timestamp"] = datetime.now(tz=timezone.utc)

    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO packet_history
                (
                    "timestamp", topic, from_node_id, to_node_id, portnum, portnum_name,
                    gateway_id, channel_id, mesh_packet_id, rssi, snr, hop_limit, hop_start,
                    payload_length, raw_payload, processed_successfully, via_mqtt, want_ack,
                    priority, delayed, channel_index, rx_time, pki_encrypted, next_hop,
                    relay_node, tx_after, message_type, raw_service_envelope, parsing_error
                )
                VALUES (
                    %(timestamp)s, %(topic)s, %(from_node_id)s, %(to_node_id)s, %(portnum)s,
                    %(portnum_name)s, %(gateway_id)s, %(channel_id)s, %(mesh_packet_id)s,
                    %(rssi)s, %(snr)s, %(hop_limit)s, %(hop_start)s, %(payload_length)s,
                    %(raw_payload)s, %(processed_successfully)s, %(via_mqtt)s, %(want_ack)s,
                    %(priority)s, %(delayed)s, %(channel_index)s, %(rx_time)s,
                    %(pki_encrypted)s, %(next_hop)s, %(relay_node)s, %(tx_after)s,
                    %(message_type)s, %(raw_service_envelope)s, %(parsing_error)s
                ) ON CONFLICT (mesh_packet_id, gateway_id) DO NOTHING;
                """,
                packet_data,
            )
        conn.commit()
    except Exception as e:
        conn.rollback()
        logger.error("Error inserting packet: %s", e)
    finally:
        release_connection(conn)


def upsert_node(node_data: dict) -> None:
    """Insert a new node or update an existing one in the node_info table.

    Uses ON CONFLICT (node_id) DO UPDATE to merge new data while
    preserving first_seen.
    """
    conn = get_connection()
    if not conn:
        logger.warning("No database connection available, dropping node upsert")
        return

    # Convert numeric timestamps to datetime if needed
    for key in ("first_seen", "last_updated"):
        val = node_data.get(key)
        if isinstance(val, (int, float)):
            node_data[key] = datetime.fromtimestamp(val, tz=timezone.utc)
        elif val is None:
            node_data[key] = datetime.now(tz=timezone.utc)

    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO node_info
                (
                    node_id, hex_id, long_name, short_name, hw_model, role,
                    is_licensed, mac_address, primary_channel, first_seen, last_updated
                )
                VALUES (
                    %(node_id)s, %(hex_id)s, %(long_name)s, %(short_name)s, %(hw_model)s,
                    %(role)s, %(is_licensed)s, %(mac_address)s, %(primary_channel)s,
                    %(first_seen)s, %(last_updated)s
                ) ON CONFLICT (node_id) DO UPDATE SET
                    hex_id = COALESCE(EXCLUDED.hex_id, node_info.hex_id),
                    long_name = COALESCE(EXCLUDED.long_name, node_info.long_name),
                    short_name = COALESCE(EXCLUDED.short_name, node_info.short_name),
                    hw_model = COALESCE(EXCLUDED.hw_model, node_info.hw_model),
                    role = COALESCE(EXCLUDED.role, node_info.role),
                    is_licensed = COALESCE(EXCLUDED.is_licensed, node_info.is_licensed),
                    mac_address = COALESCE(EXCLUDED.mac_address, node_info.mac_address),
                    primary_channel = COALESCE(EXCLUDED.primary_channel, node_info.primary_channel),
                    last_updated = EXCLUDED.last_updated;
                """,
                node_data,
            )
        conn.commit()
    except Exception as e:
        conn.rollback()
        logger.error("Error upserting node: %s", e)
    finally:
        release_connection(conn)
