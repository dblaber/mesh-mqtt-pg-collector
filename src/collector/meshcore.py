"""MeshCore JSON feed handling.

rustrepeater's MeshCore airframe publishes JSON "snoop" documents under its
own topic root (default ``rustrepeater/meshcore``): per-frame ``rx`` lines,
periodic ``status`` snapshots, ``metrics`` counter documents and ``tx``
receipts. Unlike the Meshtastic firmware bus (binary ``ServiceEnvelope``
protobuf), these are plain JSON, so they are parsed here and routed to the
dedicated ``meshcore_*`` tables — MeshCore data never touches the
Meshtastic ``packet_history``/``node_info`` schema.

Topic filters are configured in the ``meshcore`` config section (each entry
is a paho-style filter; a trailing ``/#`` becomes a prefix match). Messages
whose sub-topic is not one of rx/status/metrics/tx are logged and skipped.
"""

from __future__ import annotations

import hashlib
import json
import logging
from datetime import UTC, datetime
from typing import Any

from psycopg2.extras import Json

from . import database

logger = logging.getLogger(__name__)

# Sub-topics this module knows how to store, mapped to their insert helper.
_SUBTOPIC_HANDLERS = {"rx", "status", "metrics", "tx"}


def topic_prefixes(topics: list[str]) -> list[str]:
    """Convert MQTT topic filters into prefix matchers.

    ``rustrepeater/meshcore/#`` -> ``rustrepeater/meshcore/``.
    Filters without a wildcard are matched exactly (plus a trailing-slash
    prefix so ``root/#``-style children still match).
    """
    prefixes: list[str] = []
    for t in topics:
        t = t.strip()
        if not t:
            continue
        if t.endswith("/#"):
            prefixes.append(t[:-2] + "/")
        elif t.endswith("/+"):
            # Single-level wildcard: match the parent prefix and require the
            # sub-topic to be exactly one segment (checked by caller logic
            # via sub-topic whitelist anyway).
            prefixes.append(t[:-2] + "/")
        else:
            prefixes.append(t)
    return prefixes


def is_meshcore_topic(topic: str, prefixes: list[str]) -> bool:
    """True when *topic* falls under one of the configured MeshCore roots."""
    for p in prefixes:
        if p.endswith("/") and topic.startswith(p):
            return True
        if topic == p or topic.startswith(p + "/"):
            return True
    return False


def _epoch_to_dt(value: Any) -> datetime | None:
    """Convert a payload epoch-seconds field to an aware datetime."""
    if isinstance(value, (int, float)) and value > 0:
        try:
            return datetime.fromtimestamp(float(value), tz=UTC)
        except (OverflowError, OSError, ValueError):
            return None
    return None


def _msg_hash(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def handle_message(topic: str, payload: bytes, prefixes: list[str]) -> bool:
    """Parse and store one MeshCore JSON document.

    Returns True when the message was consumed (stored, or recognized and
    deliberately skipped), False when it is not a MeshCore feed message.
    Callers use the return value only for logging.
    """
    if not is_meshcore_topic(topic, prefixes):
        return False

    try:
        data = json.loads(payload)
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        logger.warning("MeshCore JSON parse error on %s: %s", topic, e)
        return True

    if not isinstance(data, dict):
        logger.debug("MeshCore message on %s is not a JSON object, skipping", topic)
        return True

    sub = topic.rsplit("/", 1)[-1]
    if sub not in _SUBTOPIC_HANDLERS:
        logger.debug("Unknown MeshCore sub-topic %s on %s, skipping", sub, topic)
        return True

    try:
        if sub == "rx":
            database.insert_meshcore_packet(_packet_row(topic, data, payload))
        elif sub == "status":
            database.insert_meshcore_status(_status_row(topic, data, payload))
        elif sub == "metrics":
            database.insert_meshcore_metrics(_metrics_row(topic, data, payload))
        elif sub == "tx":
            database.insert_meshcore_tx(_tx_row(topic, data, payload))
    except Exception as e:
        logger.error("Error storing MeshCore %s message on %s: %s", sub, topic, e)
        return True

    return True


# --- row builders ---------------------------------------------------------


def _packet_row(topic: str, d: dict, payload: bytes) -> dict:
    return {
        "topic": topic,
        "event_ts": _epoch_to_dt(d.get("ts")),
        "seq": d.get("seq"),
        "slot": d.get("slot"),
        "protocol": d.get("protocol"),
        "kind": d.get("kind"),
        "packet_type": d.get("packet"),
        "decoded": d.get("decoded"),
        "dup": d.get("dup"),
        "tried_default": d.get("tried_default"),
        "len": d.get("len"),
        "rssi": d.get("rssi"),
        "snr": d.get("snr"),
        "hops": d.get("hops"),
        "hop_start": d.get("hop_start"),
        "path": d.get("path"),
        "channel": d.get("channel"),
        "channel_hash": d.get("channel_hash"),
        "from_node": d.get("from"),
        "to_node": d.get("to"),
        "msg_id": d.get("id"),
        "mc_dest_hash": d.get("mc_dest_hash"),
        "mc_src_hash": d.get("mc_src_hash"),
        "portnum": d.get("portnum"),
        "name": d.get("name"),
        "text": d.get("text"),
        "preview": d.get("preview"),
        "route": d.get("route"),
        "framing": Json(d.get("mc_framing")) if d.get("mc_framing") is not None else None,
        "payload": Json(d),
        "msg_hash": _msg_hash(payload),
    }


def _status_row(topic: str, d: dict, payload: bytes) -> dict:
    duty = d.get("duty") if isinstance(d.get("duty"), dict) else {}
    return {
        "topic": topic,
        "event_ts": _epoch_to_dt(d.get("ts")),
        "client_id": d.get("client_id"),
        "radio": d.get("radio"),
        "online": d.get("online"),
        "rx": d.get("rx"),
        "tx": d.get("tx"),
        "relayed": d.get("relayed"),
        "dup": d.get("dup"),
        "skip": d.get("skip"),
        "mc_raw": d.get("mc_raw"),
        "mc_fwd": d.get("mc_fwd"),
        "mc_dup": d.get("mc_dup"),
        "crc_err": d.get("crc_err"),
        "hdr_err": d.get("hdr_err"),
        "tx_err": d.get("tx_err"),
        "budget_drops": d.get("budget_drops"),
        "duty_used_ms": duty.get("used_ms"),
        "duty_budget_ms": duty.get("budget_ms"),
        "uptime_s": d.get("uptime_s"),
        "neighbours": d.get("neighbours"),
        "slot_switches": d.get("slot_switches"),
        "monitor": d.get("monitor"),
        "survey": d.get("survey"),
        "identity": Json(d.get("identity")) if d.get("identity") is not None else None,
        "slots": Json(d.get("slots")) if d.get("slots") is not None else None,
        "payload": Json(d),
    }


def _metrics_row(topic: str, d: dict, payload: bytes) -> dict:
    return {
        "topic": topic,
        "event_ts": _epoch_to_dt(d.get("ts")),
        "radio": d.get("radio"),
        "bus": Json(d.get("bus")) if d.get("bus") is not None else None,
        "counters": Json(d.get("counters")) if d.get("counters") is not None else None,
        "gauge": Json(d.get("gauge")) if d.get("gauge") is not None else None,
        "identity": Json(d.get("identity")) if d.get("identity") is not None else None,
        "slots": Json(d.get("slots")) if d.get("slots") is not None else None,
        "payload": Json(d),
    }


def _tx_row(topic: str, d: dict, payload: bytes) -> dict:
    return {
        "topic": topic,
        "event_ts": _epoch_to_dt(d.get("ts")),
        "seq": d.get("seq"),
        "radio": d.get("radio"),
        "kind": d.get("kind"),
        "line": d.get("line"),
        "chip": Json(d.get("chip")) if d.get("chip") is not None else None,
        "payload": Json(d),
    }
