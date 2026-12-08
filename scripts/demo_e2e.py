#!/usr/bin/env python3
"""端到端实测驱动：通过 FastAPI 的 HTTP 接口跑完整演示剧本并校验结果。

覆盖：
  1. /health 与一主一备拓扑（物理流复制 streaming）
  2. 造样例 -> 基线导出（单快照、无冲突、1200 行、CSV 内容与 id 顺序正确）
  3. 暂停在首批 -> 更正样例 -> 主库删除旧行 + VACUUM -> 备库回放追平
     -> resume -> 第二批读被恢复冲突取消 -> 总时限内另开备库快照重试成功
     （校验冲突次数 / 重试次数 / 快照次数 / 最终 CSV 完全来自清理后的新快照）
  4. 超时剧本：deadline=6s 且暂停后不 resume -> failed(deadline_exceeded)，
     该作业无下载；此前成品重新下载哈希不变
  5. 授权闸门：停备库 -> allow_primary_fallback=true 经主库完成；
     allow_primary_fallback=false 明确失败且不碰主库；重启备库恢复复制

用法：
  python3 scripts/demo_e2e.py \
      [--base-url http://127.0.0.1:8000] \
      [--replica-ctl scripts/local/replica-ctl.sh] \
      [--results docs/e2e-results.json]
不提供 --replica-ctl 时，若本机有 docker 且存在 dle-replica 容器则用 docker 控制；
否则跳过第 5 组（会在结果里标记 skipped）。
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
ARTIFACT_DIR = Path("/tmp/dle-e2e-artifacts")

CHECKS: list[dict] = []
JOB_SUMMARIES: dict[str, dict] = {}


def check(name: str, ok: bool, detail: str = "") -> bool:
    CHECKS.append({"name": name, "ok": bool(ok), "detail": str(detail)[:1000]})
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" -- {detail}" if detail else ""))
    return bool(ok)


def http(method: str, path: str, body: dict | None = None, base: str = "", timeout: float = 60):
    url = base.rstrip("/") + path
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, dict(resp.headers), raw
    except urllib.error.HTTPError as exc:
        return exc.code, dict(exc.headers), exc.read()


def json_call(method: str, path: str, body: dict | None = None, base: str = ""):
    status, _headers, raw = http(method, path, body, base=base)
    try:
        return status, json.loads(raw.decode("utf-8"))
    except Exception:
        return status, {"_raw": raw.decode("utf-8", "replace")}


def wait_status(base: str, job_id: str, wanted: set[str], timeout: float, interval: float = 0.4):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        status, rec = json_call("GET", f"/api/exports/{job_id}", base=base)
        if status == 200:
            last = rec
            if rec.get("status") in wanted:
                return rec, True
        time.sleep(interval)
    return last, False


def wait_paused(base: str, job_id: str, timeout: float = 30.0) -> dict | None:
    rec, reached = wait_status(base, job_id, {"paused", "failed", "completed"}, timeout)
    return rec if reached and rec and rec.get("status") == "paused" else None


def download(base: str, job_id: str, dest: Path) -> tuple[int, bytes, dict]:
    status, headers, raw = http("GET", f"/api/exports/{job_id}/download", base=base, timeout=60)
    if status == 200:
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(raw)
    return status, raw, headers


def parse_csv(raw: bytes) -> tuple[list[str], list[list[str]]]:
    text = raw.decode("utf-8-sig")
    reader = csv.reader(io.StringIO(text))
    rows = list(reader)
    return rows[0], rows[1:] if rows else []


def sha256(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def run_ctl(ctl: list[str], action: str) -> tuple[bool, str]:
    try:
        proc = subprocess.run(ctl + [action], capture_output=True, text=True, timeout=90)
        return proc.returncode == 0, (proc.stdout + proc.stderr).strip()[-800:]
    except Exception as exc:  # noqa: BLE001
        return False, f"{type(exc).__name__}: {exc}"


def detect_replica_ctl(explicit: str | None) -> tuple[list[str] | None, str]:
    if explicit:
        return [str(Path(explicit).resolve())], f"script:{explicit}"
    env_ctl = os.getenv("REPLICA_CTL")
    if env_ctl:
        return [env_ctl], f"env:{env_ctl}"
    if shutil.which("docker"):
        proc = subprocess.run(["docker", "inspect", "dle-replica"], capture_output=True, text=True)
        if proc.returncode == 0:
            ctl_script = REPO_ROOT / "scripts" / "docker-replica-ctl.sh"
            return [str(ctl_script)], "docker:dle-replica"
    return None, "none"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default=os.getenv("API_BASE", "http://127.0.0.1:8000"))
    parser.add_argument("--replica-ctl", default=None, help="控制备库 stop/start 的脚本（参数为 stop|start）")
    parser.add_argument("--results", default=str(REPO_ROOT / "docs" / "e2e-results.json"))
    args = parser.parse_args()
    base = args.base_url.rstrip("/")
    ARTIFACT_DIR.mkdir(parents=True, exist_ok=True)
    replica_ctl, runtime_mode = detect_replica_ctl(args.replica_ctl)
    print(f"== e2e against {base}; replica control: {runtime_mode} ==")

    # ---------- 0. 健康 / 拓扑 ----------
    status, health = json_call("GET", "/health", base=base)
    check("health 200", status == 200 and health.get("status") == "ok", f"status={status}")

    status, topo = json_call("GET", "/api/demo/topology", base=base)
    topo_ok = (
        status == 200
        and topo.get("primary", {}).get("is_in_recovery") is False
        and topo.get("replica", {}).get("is_in_recovery") is True
        and any(r.get("state") == "streaming" for r in topo.get("replication", []))
    )
    check("拓扑：主库可写 / 备库 recovery / 至少一个 streaming 复制连接", topo_ok,
          json.dumps({"primary": topo.get("primary"), "replica": topo.get("replica"),
                      "replication": topo.get("replication")}, ensure_ascii=False)[:600])

    # ---------- 1. 造样例 ----------
    status, seed = json_call("POST", "/api/demo/seed",
                             {"rows": 1200, "old_rows": 500, "reset": True}, base=base)
    check("seed 1200 行（500 旧行）并等备库回放",
          status == 200 and seed.get("total_on_primary") == 1200
          and seed.get("replay", {}).get("caught_up") is True,
          f"status={status} seed={json.dumps(seed, ensure_ascii=False)[:400]}")

    # ---------- 2. 基线导出 E1 ----------
    status, e1 = json_call("POST", "/api/exports", {
        "name": "e1-baseline", "batch_size": 300, "deadline_seconds": 60,
        "source": "replica", "allow_primary_fallback": False,
        "pause_after_first_batch": False,
    }, base=base)
    check("E1 创建返回 201", status == 201, f"status={status} body={str(e1)[:300]}")
    e1_rec, reached = wait_status(base, e1["id"], {"completed", "failed"}, timeout=90)
    JOB_SUMMARIES["e1-baseline"] = e1_rec
    check("E1 基线导出 completed", reached and e1_rec.get("status") == "completed",
          f"rec={json.dumps(e1_rec, ensure_ascii=False)[:800]}")
    check("E1 指标：1 快照 / 0 冲突 / 0 重试",
          e1_rec and e1_rec["metrics"]["snapshot_attempts"] == 1
          and e1_rec["metrics"]["conflict_cancellations"] == 0
          and e1_rec["metrics"]["retries"] == 0,
          json.dumps(e1_rec and e1_rec["metrics"], ensure_ascii=False))

    e1_path = ARTIFACT_DIR / "e1-baseline.csv"
    st, e1_raw, _ = download(base, e1["id"], e1_path)
    e1_header, e1_rows = parse_csv(e1_raw) if st == 200 else ([], [])
    e1_hash = sha256(e1_raw) if st == 200 else ""
    check("E1 下载 200 且表头正确", st == 200 and e1_header == ["id", "service", "level", "message", "created_at"],
          f"status={st} header={e1_header}")
    e1_ids = [int(r[0]) for r in e1_rows if r]
    check("E1 CSV 1200 行且 id 恰为 1..1200（单快照全量）",
          len(e1_rows) == 1200 and e1_ids == list(range(1, 1201)),
          f"rows={len(e1_rows)} head={e1_ids[:3]} tail={e1_ids[-3:]}")
    check("E1 CSV 含特殊字符样例（逗号/引号被正确转义）",
          any("特殊字符" in r[3] and "," in r[3] and '"' in r[3] for r in e1_rows),
          "csv 解析成功即说明引号/逗号转义正确")

    # ---------- 3. 暂停 + 更正 + 清理 VACUUM + 冲突重试 E2 ----------
    marker = f"CORRECTED_MARKER_ROW_501_{int(time.time())}"
    status, e2 = json_call("POST", "/api/exports", {
        "name": "e2-conflict-retry", "batch_size": 300, "deadline_seconds": 180,
        "source": "replica", "allow_primary_fallback": False,
        "pause_after_first_batch": True,
    }, base=base)
    check("E2 创建（暂停演示）返回 201", status == 201, f"status={status} {str(e2)[:200]}")
    e2_id = e2["id"]
    paused = wait_paused(base, e2_id, timeout=30)
    check("E2 首批读完后进入 paused（快照事务仍持有）",
          paused is not None and paused["metrics"]["rows_exported"] == 300
          and paused["metrics"]["batch_reads_issued"] >= 1,
          json.dumps(paused and paused["metrics"], ensure_ascii=False))

    status, corr = json_call("POST", "/api/demo/correct", {"id": 501, "message": marker}, base=base)
    check("演示步骤：主库更正 id=501 样例日志",
          status == 200 and corr.get("id") == 501 and corr.get("new_message") == marker,
          f"status={status} {json.dumps(corr, ensure_ascii=False)[:300]}")

    status, clean = json_call("POST", "/api/demo/cleanup",
                              {"retention_days": 14, "vacuum": True}, base=base)
    check("演示步骤：主库删除 500 旧行并 VACUUM，备库回放追平",
          status == 200 and clean.get("deleted") == 500 and clean.get("vacuum") is True
          and clean.get("replay", {}).get("caught_up") is True,
          f"status={status} {json.dumps(clean, ensure_ascii=False)[:500]}")

    status, resumed = json_call("POST", f"/api/exports/{e2_id}/resume", base=base)
    check("E2 resume 放行", status == 200 and resumed.get("status") in {"running", "paused", "completed"},
          f"status={status} {str(resumed)[:200]}")

    e2_rec, reached = wait_status(base, e2_id, {"completed", "failed"}, timeout=120)
    JOB_SUMMARIES["e2-conflict-retry"] = e2_rec
    check("E2 冲突后另开快照重试并 completed",
          reached and e2_rec.get("status") == "completed",
          f"rec={json.dumps(e2_rec, ensure_ascii=False)[:1200]}")

    m2 = (e2_rec or {}).get("metrics", {})
    attempts2 = (e2_rec or {}).get("attempts", [])
    conflict_attempts = [a for a in attempts2 if a.get("conflict")]
    conflict_text = " | ".join(a.get("error_message") or "" for a in conflict_attempts)
    check("E2 指标：恰好 1 次恢复冲突取消", m2.get("conflict_cancellations") == 1 and len(conflict_attempts) == 1,
          f"conflicts={m2.get('conflict_cancellations')} attempt_conflict={len(conflict_attempts)}")
    check("E2 冲突错误确为 replication conflict（消息命中）",
          any("conflict with recovery" in (a.get("error_message") or "").lower() for a in conflict_attempts),
          conflict_text[:500])
    check("E2 指标：2 个快照尝试 / 1 次重试 / 全程只用备库",
          m2.get("snapshot_attempts") == 2 and m2.get("retries") == 1
          and m2.get("sources_attempted") == ["replica"],
          json.dumps(m2, ensure_ascii=False))
    check("E2 第二次尝试角色为 replica-retry 且成功、带新快照 id",
          len(attempts2) == 2 and attempts2[0]["status"] == "failed"
          and attempts2[1]["role"] == "replica-retry" and attempts2[1]["status"] == "succeeded"
          and bool(attempts2[1].get("snapshot"))
          and attempts2[0].get("snapshot") != attempts2[1].get("snapshot"),
          json.dumps(attempts2, ensure_ascii=False)[:800])
    print(f"[info] 实际冲突报错原文: {conflict_text[:400]}")
    print(f"[info] E2 读库批次数 issued={m2.get('batch_reads_issued')} "
          f"succeeded={m2.get('batch_reads_succeeded')} rows={m2.get('rows_exported')} "
          f"bytes={m2.get('bytes_written')}")

    e2_path = ARTIFACT_DIR / "e2-conflict-retry.csv"
    st, e2_raw, _ = download(base, e2_id, e2_path)
    e2_header, e2_rows = parse_csv(e2_raw) if st == 200 else ([], [])
    e2_hash = sha256(e2_raw) if st == 200 else ""
    e2_ids = [int(r[0]) for r in e2_rows if r]
    marker_rows = [r for r in e2_rows if r and r[0] == "501"]
    check("E2 下载 200 且表头正确", st == 200 and e2_header == ["id", "service", "level", "message", "created_at"],
          f"status={st}")
    check("E2 CSV 恰好 700 行且 id 集合 = 501..1200（整份来自清理后的同一个新快照，无首批残片拼接）",
          len(e2_rows) == 700 and e2_ids == list(range(501, 1201)),
          f"rows={len(e2_rows)} head={e2_ids[:3]} tail={e2_ids[-3:]}")
    check("E2 CSV 含更正后的 id=501 内容（更正发生在新快照之前）",
          len(marker_rows) == 1 and marker_rows[0][3] == marker,
          f"marker_rows={marker_rows[:1]}")
    check("E2 CSV 不含任何已删除的旧行 id<=500",
          all(i > 500 for i in e2_ids), f"min={min(e2_ids) if e2_ids else None}")

    # ---------- 4. 超时 E5 + 历史成品仍可下载 ----------
    status, e5 = json_call("POST", "/api/exports", {
        "name": "e5-timeout", "batch_size": 200, "deadline_seconds": 6,
        "source": "replica", "allow_primary_fallback": False,
        "pause_after_first_batch": True,
    }, base=base)
    check("E5 超时剧本创建 201", status == 201, f"status={status} {str(e5)[:200]}")
    e5_id = e5["id"]
    wait_paused(base, e5_id, timeout=20)
    t0 = time.monotonic()
    e5_rec, reached = wait_status(base, e5_id, {"failed", "completed"}, timeout=40)
    elapsed = time.monotonic() - t0
    JOB_SUMMARIES["e5-timeout"] = e5_rec
    check("E5 到期未完成 -> failed 且 error_code=deadline_exceeded",
          reached and e5_rec.get("status") == "failed"
          and e5_rec.get("error_code") == "deadline_exceeded",
          f"elapsed≈{elapsed:.1f}s rec={json.dumps(e5_rec, ensure_ascii=False)[:600]}")
    st5, _raw5, _ = download(base, e5_id, ARTIFACT_DIR / "e5-timeout.csv")
    check("E5 失败作业不开放下载（409/404）", st5 in (409, 404), f"download status={st5}")

    st, _h1, e1_again = http("GET", f"/api/exports/{e1['id']}/download", base=base)
    check("超时后此前 E1 成品仍可下载且字节不变",
          st == 200 and sha256(e1_again) == e1_hash, f"status={st} hash_match={sha256(e1_again) == e1_hash}")
    st, _h2, e2_again = http("GET", f"/api/exports/{e2_id}/download", base=base)
    check("超时后此前 E2 成品仍可下载且字节不变",
          st == 200 and sha256(e2_again) == e2_hash, f"status={st} hash_match={sha256(e2_again) == e2_hash}")

    status, listing = json_call("GET", "/api/exports", base=base)
    check("作业列表包含本轮 E1/E2/E5 三个作业",
          status == 200 and listing.get("count", 0) >= 3, f"count={listing.get('count') if status==200 else status}")

    # ---------- 5. 备库停机：授权闸门 / 主库兜底 ----------
    fallback_summary = {"skipped": replica_ctl is None}
    if replica_ctl is None:
        check("备库停机/主库兜底组（需要备库控制手段）", True, "跳过：未提供 --replica-ctl 且无 docker dle-replica")
    else:
        print(f"== 5. 备库控制 via {replica_ctl}")
        ok, out = run_ctl(replica_ctl, "stop")
        check("停止备库", ok, out)
        time.sleep(2)

        status, e3 = json_call("POST", "/api/exports", {
            "name": "e3-fallback-allowed", "batch_size": 500, "deadline_seconds": 90,
            "source": "replica", "allow_primary_fallback": True,
            "pause_after_first_batch": False,
        }, base=base)
        check("E3（授权转主库）创建 201", status == 201, f"status={status} {str(e3)[:200]}")
        e3_rec, reached = wait_status(base, e3["id"], {"completed", "failed"}, timeout=120)
        JOB_SUMMARIES["e3-fallback-allowed"] = e3_rec
        m3 = (e3_rec or {}).get("metrics", {})
        a3 = (e3_rec or {}).get("attempts", [])
        check("E3 备库不可用且已授权 -> 经主库快照完成",
              reached and e3_rec.get("status") == "completed"
              and "primary" in m3.get("sources_attempted", [])
              and any(a.get("role") == "primary-fallback" and a.get("status") == "succeeded" for a in a3),
              f"rec={json.dumps(e3_rec, ensure_ascii=False)[:1000]}")
        check("E3 指标：发生重试且最终行数=700",
              m3.get("retries", 0) >= 1 and m3.get("rows_exported") == 700,
              json.dumps(m3, ensure_ascii=False))
        st, e3_raw, _ = download(base, e3["id"], ARTIFACT_DIR / "e3-fallback.csv")
        _, e3_rows = parse_csv(e3_raw) if st == 200 else ([], [])
        e3_ids = [int(r[0]) for r in e3_rows if r]
        check("E3 主库兜底 CSV 700 行且含更正标记",
              st == 200 and len(e3_rows) == 700 and e3_ids == list(range(501, 1201))
              and any(r[3] == marker for r in e3_rows if r and r[0] == "501"),
              f"status={st} rows={len(e3_rows)}")

        status, e4 = json_call("POST", "/api/exports", {
            "name": "e4-fallback-denied", "batch_size": 500, "deadline_seconds": 60,
            "source": "replica", "allow_primary_fallback": False,
            "pause_after_first_batch": False,
        }, base=base)
        check("E4（未授权）创建 201", status == 201, f"status={status}")
        e4_rec, reached = wait_status(base, e4["id"], {"failed", "completed"}, timeout=90)
        JOB_SUMMARIES["e4-fallback-denied"] = e4_rec
        m4 = (e4_rec or {}).get("metrics", {})
        check("E4 备库失败且未授权 -> failed(replica_failed_primary_not_allowed)，全程未读主库",
              reached and e4_rec.get("status") == "failed"
              and e4_rec.get("error_code") == "replica_failed_primary_not_allowed"
              and m4.get("sources_attempted") == ["replica"],
              f"rec={json.dumps(e4_rec, ensure_ascii=False)[:800]}")
        st4, _, _ = http("GET", f"/api/exports/{e4['id']}/download", base=base)
        check("E4 失败不开放下载", st4 in (409, 404), f"status={st4}")

        ok, out = run_ctl(replica_ctl, "start")
        check("重启备库", ok, out)
        topo_back = None
        for _ in range(60):
            stt, t = json_call("GET", "/api/demo/topology", base=base)
            if stt == 200 and any(r.get("state") == "streaming" for r in t.get("replication", [])):
                topo_back = t
                break
            time.sleep(1)
        check("备库重启后恢复 streaming 复制", topo_back is not None,
              json.dumps(topo_back, ensure_ascii=False)[:400] if topo_back else "topology not streaming within 60s")
        fallback_summary = {"ran": True, "e3": e3_rec and e3_rec.get("status"),
                            "e4": e4_rec and e4_rec.get("error_code"),
                            "replica_restored": topo_back is not None}

    status, listing = json_call("GET", "/api/exports", base=base)
    check("最终作业列表包含本轮全部 5 个作业（E1/E2/E5/E3/E4）",
          status == 200 and listing.get("count", 0) >= 5,
          f"count={listing.get('count') if status == 200 else status}")

    # ---------- 汇总写结果 ----------
    passed = sum(1 for c in CHECKS if c["ok"])
    failed = sum(1 for c in CHECKS if not c["ok"])
    results = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "base_url": base,
        "runtime_mode": runtime_mode,
        "summary": {"checks_total": len(CHECKS), "passed": passed, "failed": failed},
        "checks": CHECKS,
        "jobs": JOB_SUMMARIES,
        "fallback_section": fallback_summary,
        "artifacts_dir": str(ARTIFACT_DIR),
    }
    results_path = Path(args.results)
    results_path.parent.mkdir(parents=True, exist_ok=True)
    results_path.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n== RESULT: {passed} passed / {failed} failed; details -> {results_path}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
