"""不依赖数据库的纯逻辑校验：尝试计划、冲突分类、CSV 值格式化。

运行：/home/node/apivenv/bin/python -m pytest backend/tests -q
（或直接 python backend/tests/test_policy.py）
"""
from __future__ import annotations

import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

# 导入 app.config 之前指定可写的导出目录（容器外没有 /data）
os.environ.setdefault("EXPORT_DIR", tempfile.mkdtemp(prefix="dle-test-exports-"))

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.db import is_recovery_conflict  # noqa: E402
from app.exporter import ExportManager, _csv_value  # noqa: E402
from app.schemas import ExportRequest  # noqa: E402


class FakeConflict(Exception):
    sqlstate = "40001"


class FakeConnClosed(Exception):
    sqlstate = None


def test_plan_default_replica_no_permission():
    rec = ExportRequest()
    from app.schemas import ExportRecord
    import time as _t
    r = ExportRecord(id="x", name="t", batch_size=10, deadline_seconds=5, deadline_wall_ts=_t.time() + 5,
                     source="replica", allow_primary_fallback=False,
                     pause_after_first_batch=False, created_at="t")
    plan = ExportManager._plan(r)
    assert plan == [("replica", "initial"), ("replica", "replica-retry")]


def test_plan_replica_with_permission_includes_primary_fallback():
    import time as _t
    from app.schemas import ExportRecord
    r = ExportRecord(id="x", name="t", batch_size=10, deadline_seconds=5, deadline_wall_ts=_t.time() + 5,
                     source="replica", allow_primary_fallback=True,
                     pause_after_first_batch=False, created_at="t")
    plan = ExportManager._plan(r)
    assert [s for s, _ in plan] == ["replica", "replica", "primary"]
    assert plan[-1] == ("primary", "primary-fallback")


def test_plan_explicit_primary():
    import time as _t
    from app.schemas import ExportRecord
    r = ExportRecord(id="x", name="t", batch_size=10, deadline_seconds=5, deadline_wall_ts=_t.time() + 5,
                     source="primary", allow_primary_fallback=False,
                     pause_after_first_batch=False, created_at="t")
    assert ExportManager._plan(r) == [("primary", "primary-initial")]


def test_conflict_classification():
    assert is_recovery_conflict(FakeConflict("canceling statement due to conflict with recovery"))
    assert is_recovery_conflict(FakeConnClosed(
        "consuming input failed: terminating connection due to conflict with recovery\n"
        "DETAIL: User query might have needed to see row versions that must be removed."))
    assert not is_recovery_conflict(RuntimeError("connection refused"))


def test_csv_value():
    assert _csv_value(None) == ""
    assert _csv_value("a,b\"c") == "a,b\"c"
    dt = datetime(2026, 12, 7, 1, 2, 3, 123456, tzinfo=timezone.utc)
    assert _csv_value(dt) == "2026-12-07 01:02:03.123456+00:00"
    assert _csv_value(42) == 42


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
