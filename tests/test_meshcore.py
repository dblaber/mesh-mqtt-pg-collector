"""Tests for the MeshCore JSON feed handler (parsing/routing only, no DB)."""

from __future__ import annotations

import json

from collector import meshcore


def J(v):
    """Unwrap psycopg2 Json objects for assertion."""
    return v.adapted if hasattr(v, "adapted") else v

# Real documents captured from rustrepeater/meshcore/* on 2026-12-24.
RX_PAYLOAD = json.dumps(
    {
        "channel_hash": 24,
        "decoded": False,
        "dup": False,
        "hops": 18,
        "kind": "text",
        "len": 73,
        "packet": "GRP_TXT",
        "path": "e20e17fd5433f46d7d439b26266a1beed7f885a89581ac9b55b1055e0aeef3f547cbd773",
        "protocol": "meshcore",
        "route": "flood",
        "rssi": -93,
        "seq": 14017,
        "slot": "meshcore-2",
        "snr": -5.0,
        "tried_default": True,
        "ts": 1798127049,
    }
).encode()

STATUS_PAYLOAD = json.dumps(
    {
        "airframe": "meshcore",
        "budget_drops": 0,
        "client_id": "rustrepeater-a-mc-c7d0d4",
        "crc_err": 1764,
        "dup": 4282,
        "duty": {"budget_ms": 1080000, "used_ms": 124656},
        "hdr_err": 245,
        "identity": {
            "meshcore": {
                "armed": True,
                "name": "corruptedstack rr Directional",
                "node_id": "d045c0",
                "public_key": "d045c00bd3dac686",
                "slot": "meshcore-2",
            }
        },
        "mc_dup": 3207,
        "mc_fwd": 2491,
        "mc_raw": 5817,
        "monitor": False,
        "neighbours": 256,
        "online": True,
        "radio": "a",
        "relayed": 4176,
        "rx": 15535,
        "skip": 2478,
        "slot_switches": 2560819,
        "survey": False,
        "ts": 1798127045,
        "tx_err": 0,
        "uptime_s": 81648,
    }
).encode()

METRICS_PAYLOAD = json.dumps(
    {
        "bus": {"airframe": "meshcore", "format": "json", "topics": "rx"},
        "counters": {"mc_raw": 3213, "rx": 14017},
        "gauge": {"neighbours": 256},
        "radio": "a",
        "ts": 1798127051,
    }
).encode()

TX_PAYLOAD = json.dumps(
    {
        "seq": 12,
        "ts": 1798127050,
        "kind": "tx",
        "radio": "a",
        "line": "t=80980.203s on air slot meshcore-2 ACK len=14",
        "chip": {"irq": "0x0001", "mode": "0x20"},
    }
).encode()

PREFIXES = meshcore.topic_prefixes(["rustrepeater/meshcore/#"])


def test_topic_prefixes():
    assert PREFIXES == ["rustrepeater/meshcore/"]
    assert meshcore.is_meshcore_topic("rustrepeater/meshcore/rx", PREFIXES)
    assert not meshcore.is_meshcore_topic("msh/US/NY/2/e/LongFast/!abcd1234", PREFIXES)
    assert not meshcore.is_meshcore_topic("rustrepeater/meshtastic/rx", PREFIXES)


def test_handle_rx(monkeypatch):
    captured = {}
    monkeypatch.setattr(
        "collector.database.insert_meshcore_packet",
        lambda row: captured.update(row),
    )
    assert meshcore.handle_message("rustrepeater/meshcore/rx", RX_PAYLOAD, PREFIXES)
    assert captured["packet_type"] == "GRP_TXT"
    assert captured["seq"] == 14017
    assert captured["rssi"] == -93
    assert captured["snr"] == -5.0
    assert captured["hops"] == 18
    assert captured["path"].startswith("e20e")
    assert captured["event_ts"] is not None
    assert J(captured["payload"])["protocol"] == "meshcore"
    assert captured["msg_hash"]


def test_handle_status(monkeypatch):
    captured = {}
    monkeypatch.setattr(
        "collector.database.insert_meshcore_status",
        lambda row: captured.update(row),
    )
    assert meshcore.handle_message(
        "rustrepeater/meshcore/status", STATUS_PAYLOAD, PREFIXES
    )
    assert captured["client_id"] == "rustrepeater-a-mc-c7d0d4"
    assert captured["rx"] == 15535
    assert captured["duty_used_ms"] == 124656
    assert captured["duty_budget_ms"] == 1080000
    assert J(captured["identity"])["meshcore"]["node_id"] == "d045c0"
    assert captured["online"] is True


def test_handle_metrics(monkeypatch):
    captured = {}
    monkeypatch.setattr(
        "collector.database.insert_meshcore_metrics",
        lambda row: captured.update(row),
    )
    assert meshcore.handle_message(
        "rustrepeater/meshcore/metrics", METRICS_PAYLOAD, PREFIXES
    )
    assert J(captured["counters"])["rx"] == 14017
    assert captured["radio"] == "a"


def test_handle_tx(monkeypatch):
    captured = {}
    monkeypatch.setattr(
        "collector.database.insert_meshcore_tx",
        lambda row: captured.update(row),
    )
    assert meshcore.handle_message("rustrepeater/meshcore/tx", TX_PAYLOAD, PREFIXES)
    assert captured["kind"] == "tx"
    assert J(captured["chip"])["mode"] == "0x20"


def test_non_meshcore_topic_untouched(monkeypatch):
    def boom(row):
        raise AssertionError("must not be called")

    monkeypatch.setattr("collector.database.insert_meshcore_packet", boom)
    assert not meshcore.handle_message("msh/US/NY/2/e/LongFast/!x", RX_PAYLOAD, PREFIXES)


def test_bad_json_skipped_not_raised():
    assert meshcore.handle_message(
        "rustrepeater/meshcore/rx", b"not json{", PREFIXES
    )


def test_unknown_subtopic_skipped(monkeypatch):
    def boom(row):
        raise AssertionError("must not be called")

    monkeypatch.setattr("collector.database.insert_meshcore_packet", boom)
    assert meshcore.handle_message(
        "rustrepeater/meshcore/whatever", RX_PAYLOAD, PREFIXES
    )
