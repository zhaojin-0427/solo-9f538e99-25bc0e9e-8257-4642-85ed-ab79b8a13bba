"""复制槽裁决 / LSN 解析 / 容量解析的无 DB 纯逻辑单测。

运行：python backend/tests/test_slot_policy.py
（或用含 fastapi/psycopg/pydantic 的解释器直接运行）
"""
from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

os.environ.setdefault("EXPORT_DIR", tempfile.mkdtemp(prefix="dle-test-recovery-"))

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.recovery import classify_slot_state, lsn_to_int, parse_size_mb, build_slot_info  # noqa: E402


def test_lsn_to_int_matches_byte_position():
    # 0/14918E0 == 0x14918E0 = 21,567,712
    assert lsn_to_int("0/14918E0") == 0x14918E0 == 21_567_712
    # 高 32 位非零：1/00000000 是 2^32
    assert lsn_to_int("1/00000000") == 1 << 32
    assert lsn_to_int("0/0") == 0


def test_parse_size_mb_variants():
    assert parse_size_mb("16") == 16
    assert parse_size_mb("16MB") == 16
    assert parse_size_mb("256 MB") == 256
    assert parse_size_mb("1GB") == 1024
    assert parse_size_mb("-1") == -1
    assert parse_size_mb(128) == 128
    assert parse_size_mb(None) is None
    assert parse_size_mb("garbage") is None


def test_classify_pg16_lost_means_rebuild():
    verdict, reason, action = classify_slot_state("lost", None)
    assert verdict == "rebuild_required"
    assert "WAL" in reason
    assert "rebuild-replica.sh" in action


def test_classify_pg17_invalidated_means_rebuild():
    verdict, _, _ = classify_slot_state("lost", "wal_removed")
    assert verdict == "rebuild_required"
    verdict2, reason2, _ = classify_slot_state("reserved", "wal_removed")
    assert verdict2 == "rebuild_required"
    assert "wal_removed" in reason2


def test_classify_valid_states_means_resume():
    for status in ("reserved", "extended", "unreserved"):
        verdict, _, action = classify_slot_state(status, None)
        assert verdict == "resume_existing_volume", status
        assert "原卷" in action or "PGDATA" in action


def test_classify_missing_status_is_resume():
    verdict, _, _ = classify_slot_state(None, None)
    assert verdict == "resume_existing_volume"


def test_classify_unknown_status():
    verdict, _, _ = classify_slot_state("weird", None)
    assert verdict == "unknown"


def test_build_slot_info_enriches_behind_and_cap():
    info = build_slot_info(
        {
            "slot_name": "replica_slot",
            "slot_type": "physical",
            "active": False,
            "active_pid": None,
            "restart_lsn": "0/1000000",
            "confirmed_flush_lsn": "0/1000000",
            "wal_status": "reserved",
            "safe_wal_size": 999,
            "invalidated": None,
        },
        primary_lsn="0/2000000",
        cap_mb=16,
    )
    assert info["verdict"] == "resume_existing_volume"
    assert info["restart_lsn_behind_bytes"] == 0x1000000  # 16 MiB
    assert info["cap_bytes"] == 16 * 1024 * 1024


def test_build_slot_info_lost_row():
    info = build_slot_info(
        {"slot_name": "x", "active": False, "wal_status": "lost",
         "restart_lsn": None, "invalidated": None},
        primary_lsn="0/9000000", cap_mb=16,
    )
    assert info["verdict"] == "rebuild_required"
    assert info["restart_lsn"] is None


if __name__ == "__main__":
    failures = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
                print(f"PASS {name}")
            except Exception as exc:  # noqa: BLE001
                failures += 1
                print(f"FAIL {name}: {type(exc).__name__}: {exc}")
    sys.exit(1 if failures else 0)
