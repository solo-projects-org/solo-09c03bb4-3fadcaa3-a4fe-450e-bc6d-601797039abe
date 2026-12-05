#!/usr/bin/env python3
"""大批受理 & 并发重号退回 · API 试跑脚本（仅标准库）。

验证本次修复：
  A. 大批（编号数超过 SQLite 单语句参数上限）的导入 / 更正 / 撤回
     三个接口都能整批办成，回包格式与小批一致；
  B. 编号缺失 / 冲突时跨分块把全部问题照片号一次列全，失败批次不留痕；
  C. 并发：大批导入与另一路段小批同时提交，小批可先成功；
     若小批先录入同号照片，大批整批 409 退回且列全重号，最终只留成功的一批。

脚本分两段：
  1) HTTP 段：对运行中的服务（docker compose 起的 api 或本机 uvicorn）
     真实发请求，覆盖 A、B 与“并发不 500、最终状态自洽”；
  2) 确定性并发段（--in-process-concurrency，默认开启）：在本进程内用两个
     SQLite 连接复现“小批持写锁抢先录入同号 -> 大批事务内重查整批退回”，
     不依赖线程时序，稳定复现并发重号退回。

用法：
  python3 examples/bulk_concurrency_demo.py --base-url http://localhost:8000
  python3 examples/bulk_concurrency_demo.py --bulk-size 1500
  CRACK_SQL_VAR_LIMIT=800 python3 examples/bulk_concurrency_demo.py  # 强制小上限
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

SEG_BIG = "SEG-BULK"
SEG_SMALL = "SEG-OTHER"
POINTS = 20
checks = 0
failures: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global checks
    checks += 1
    mark = "PASS" if cond else "FAIL"
    print(f"  [{mark}] {name}" + (f" :: {detail}" if detail and not cond else ""))
    if not cond:
        failures.append(name)


class Client:
    def __init__(self, base_url: str):
        self.base = base_url.rstrip("/")

    def call(self, method: str, path: str, body=None, timeout: int = 180):
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"
        req = urllib.request.Request(self.base + path, data=data,
                                     headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                text = resp.read().decode("utf-8")
                return resp.status, (json.loads(text) if text else None)
        except urllib.error.HTTPError as e:
            text = e.read().decode("utf-8", "replace")
            try:
                payload = json.loads(text)
            except json.JSONDecodeError:
                payload = {"raw": text}
            return e.code, payload

    def wait_health(self, tries: int = 60) -> bool:
        for _ in range(tries):
            try:
                status, body = self.call("GET", "/health", timeout=5)
                if status == 200 and isinstance(body, dict) and body.get("status") == "ok":
                    return True
            except Exception:
                pass
            time.sleep(1)
        return False


def bulk_photos(prefix: str, n: int, segment: str, points: int = POINTS):
    return [
        {
            "photo_code": f"{prefix}{i:06d}",
            "segment": segment,
            "point_id": f"PT{i % points:03d}",
            "old_pred": "crack",
            "new_pred": "no_crack",
            "initial_label": "crack",
        }
        for i in range(n)
    ]


def run_http_segment(api: Client, bulk_n: int) -> None:
    print(f"\n========== HTTP 段：大批受理（N={bulk_n}，{POINTS} 个共享点位）==========")
    # 纳秒级唯一前缀，避免对同一服务重复试跑时与历史批次编号撞号
    prefix = f"T{time.time_ns() % 10_000_000:07d}"
    # 每次试跑用独立路段，使第 6 步统计恰好只反映本批已提交结果（可重复执行）
    seg_big = f"{SEG_BIG}-{prefix}"
    seg_small = f"{SEG_SMALL}-{prefix}"
    # 记录服务端基线版本/批次计数，使全部断言对重复试跑（库里已有历史批次）也成立
    _, base_meta = api.call("GET", "/api/meta")
    base_version = base_meta.get("data_version")
    base_batch_count = base_meta.get("batch_count")
    base_edit_batches = base_meta.get("edit_batch_count")

    print("\n-- 1. 大批导入（单批，跨多个参数分块）--")
    photos = bulk_photos(prefix, bulk_n, seg_big)
    status, resp = api.call("POST", "/api/import",
                            {"batch_name": f"大批-{prefix}", "photos": photos})
    print(f"   HTTP {status} photos_inserted={resp.get('photos_inserted')} "
          f"points_upserted={resp.get('points_upserted')} "
          f"data_version={resp.get('data_version')}")
    check("大批导入 200", status == 200, str(resp))
    check("整批照片全部入库", resp.get("photos_inserted") == bulk_n)
    check("涉及点位去重后各重算一次", resp.get("points_upserted") == POINTS)
    check("导入只推进版本 +1",
          resp.get("data_version") == base_version + 1)
    check("回包格式与小批一致（含 point_summary/affected_points）",
          isinstance(resp.get("point_summary"), list)
          and isinstance(resp.get("affected_points"), list)
          and "batch_id" in resp)

    print("\n-- 2. 大批更正（统一标签形式，编号数同样超限）--")
    codes = [f"{prefix}{i:06d}" for i in range(bulk_n)]
    status, resp = api.call("POST", "/api/labels/correct",
                            {"photo_codes": codes, "label": "no_crack",
                             "note": "大批统一更正"})
    print(f"   HTTP {status} applied={resp.get('applied')} "
          f"changed={resp.get('changed_count')} "
          f"affected_point_count={resp.get('affected_point_count')} "
          f"data_version={resp.get('data_version')}")
    check("大批更正 200", status == 200, str(resp))
    check("更正条数等于请求编号数", resp.get("applied") == bulk_n)
    check("更正只重算涉及的 20 个点", resp.get("affected_point_count") == POINTS)
    check("更正后版本再 +1", resp.get("data_version") == base_version + 2)

    print("\n-- 3. 大批撤回（恢复初审标签）--")
    status, resp = api.call("POST", "/api/labels/withdraw",
                            {"photo_codes": codes, "note": "大批撤回"})
    print(f"   HTTP {status} applied={resp.get('applied')} "
          f"changed={resp.get('changed_count')} "
          f"data_version={resp.get('data_version')}")
    check("大批撤回 200", status == 200, str(resp))
    check("撤回条数等于请求编号数", resp.get("applied") == bulk_n)
    check("撤回后版本再 +1", resp.get("data_version") == base_version + 3)

    print("\n-- 4. 越限缺失：1000 个幽灵号 + 300 个真号 -> 400 且列全 --")
    ghosts = [f"GHOST{prefix}{i:04d}" for i in range(1000)]
    status, resp = api.call(
        "POST", "/api/labels/withdraw",
        {"photo_codes": codes[:300] + ghosts})
    missing = (resp.get("details") or {}).get("missing_photo_codes", [])
    print(f"   HTTP {status} 缺失号数量={len(missing)}")
    check("幽灵号批次 400", status == 400, str(resp)[:200])
    check("全部 1000 个缺失号一次列全且保序", missing == ghosts)
    status, meta = api.call("GET", "/api/meta")
    check("失败撤回不推进版本",
          meta.get("data_version") == base_version + 3)
    check("失败撤回不留改标批次（本试跑仍只有 correct/withdraw 各 1）",
          meta.get("edit_batch_count") == base_edit_batches + 2)

    print("\n-- 5. 越限冲突：整批编号已存在 -> 409 且列全重号 --")
    status, resp = api.call(
        "POST", "/api/import",
        {"batch_name": "重复大批", "photos": bulk_photos(prefix, bulk_n, seg_big)})
    existing = (resp.get("details") or {}).get("existing_photo_codes", [])
    print(f"   HTTP {status} 重号数量={len(existing)}")
    check("重复导入 409", status == 409, str(resp)[:200])
    check("全部重号一次列全", len(existing) == bulk_n
          and existing == sorted(codes))
    _, meta = api.call("GET", "/api/meta")
    check("冲突导入不增加照片/批次/版本",
          meta.get("batch_count") == base_batch_count + 1
          and meta.get("data_version") == base_version + 3)

    print("\n-- 6. 复盘统计只按已提交整批出数（撤回后现行==初审）--")
    from urllib.parse import quote
    status, stats = api.call(
        "GET", f"/api/review/statistics?segment={quote(seg_big)}")
    matrix = [stats["error_matrix"][k]["misjudged"] for k in
              ("old_vs_initial", "new_vs_initial",
               "old_vs_current", "new_vs_current")]
    print(f"   HTTP {status} 四格误判={matrix} 纳入点={stats['point_counts']['included']}")
    check("统计 200 且本批 20 点纳入", status == 200
          and stats["point_counts"]["included"] == POINTS)
    # 本批 20 点：old=crack 对 crack 全对(0)；new=no_crack 对 crack 全错(20)；撤回后 current=crack
    check("本批四格为 [0, 20, 0, 20]",
          matrix == [0, POINTS, 0, POINTS], str(matrix))
    check("统计读到的版本与已提交版本一致",
          stats.get("data_version") == base_version + 3)

    print("\n-- 7. 真并发：大批与另一路段小批同时提交 --")
    # 记录并发前基线，使断言对“服务端已有历史批次”的重复试跑也成立
    _, meta_before = api.call("GET", "/api/meta")
    photos_before = meta_before.get("photo_count")
    version_before = meta_before.get("data_version")
    barrier = threading.Barrier(2)
    results: dict[str, tuple] = {}

    def post_big():
        barrier.wait()
        results["big"] = api.call(
            "POST", "/api/import",
            {"batch_name": f"并发大批-{prefix}",
             "photos": bulk_photos(prefix + "C", bulk_n, seg_big)},
            timeout=300)

    def post_small():
        barrier.wait()
        results["small"] = api.call(
            "POST", "/api/import",
            {"batch_name": f"并发小批-{prefix}",
             "photos": bulk_photos(prefix + "S", 40, seg_small, points=4)},
            timeout=300)

    t1 = threading.Thread(target=post_big)
    t2 = threading.Thread(target=post_small)
    t1.start(); t2.start(); t1.join(); t2.join()
    big_status, big_body = results["big"]
    small_status, small_body = results["small"]
    print(f"   大批 HTTP {big_status}（inserted={big_body.get('photos_inserted')}）"
          f" / 小批 HTTP {small_status}（inserted={small_body.get('photos_inserted')}）")
    check("并发两批都不返回 5xx",
          big_status < 500 and small_status < 500,
          f"big={big_status} small={small_status}")
    check("两批编号互不重叠 -> 双双 200",
          big_status == 200 and small_status == 200,
          f"big={big_status} small={small_status}")
    _, meta_after = api.call("GET", "/api/meta")
    if big_status == 200 and small_status == 200:
        check("并发后照片数净增 = 大批 + 小批",
              meta_after.get("photo_count") - photos_before == bulk_n + 40,
              f"{meta_after.get('photo_count')} - {photos_before}")
        check("并发两批各推进一次版本（净 +2）",
              meta_after.get("data_version") - version_before == 2,
              f"{meta_after.get('data_version')} vs {version_before}")
        check("两个路段都在", meta_after.get("segment_count") >= 2)


def run_inprocess_concurrency() -> None:
    print("\n========== 确定性并发段：小批持锁抢录同号 -> 大批 409 整批退回 ==========")
    # 仅在本进程内使用 app 包；服务端运行时无需装依赖也能看懂这段逻辑。
    ROOT = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(ROOT))
    pydeps = Path("/tmp/pydeps")
    if pydeps.exists():
        sys.path.insert(0, str(pydeps))
    os.environ.setdefault("CRACK_SQL_VAR_LIMIT", "800")
    tmp = tempfile.mkdtemp(prefix="bulk-race-")
    os.environ["DB_PATH"] = str(Path(tmp) / "race.db")

    from app import services
    from app.db import connect, init_db

    init_db(connect())
    bulk_n = 2000
    shared = [f"R{i:06d}" for i in range(10)]  # 小批将抢先录入的 10 个同号

    release = threading.Event()
    proceed = threading.Event()
    original = services._existing_photo_codes
    calls = {"n": 0}

    def hooked(conn, codes):
        out = original(conn, codes)
        calls["n"] += 1
        if calls["n"] == 1:  # 大批事务外预检刚过、BEGIN IMMEDIATE 之前
            release.set()
            proceed.wait(timeout=15)
        return out

    services._existing_photo_codes = hooked
    race_error: list[Exception] = []

    def bulk():
        conn = connect()
        try:
            services.import_photos(
                conn,
                {"batch_name": "大批",
                 "photos": bulk_photos("R", bulk_n, SEG_BIG)},
            )
        except services.ServiceError as e:
            race_error.append(e)
        finally:
            conn.close()

    try:
        t = threading.Thread(target=bulk)
        t.start()
        if not release.wait(timeout=15):
            raise RuntimeError("大批未进入预检挂起点")

        small_conn = connect()
        try:
            small_resp = services.import_photos(
                small_conn,
                {"batch_name": "抢先小批",
                 "photos": bulk_photos("R", 10, SEG_SMALL, points=3)},
            )
        finally:
            small_conn.close()
        proceed.set()
        t.join(timeout=30)
    finally:
        services._existing_photo_codes = original

    check("大批线程已结束", not t.is_alive())
    check("大批收到 409", len(race_error) == 1
          and getattr(race_error[0], "status_code", None) == 409)
    if race_error:
        details = getattr(race_error[0], "details", {}) or {}
        check("409 列全 10 个重号",
              details.get("existing_photo_codes") == sorted(shared),
              str(details))
    check("小批成功且只推进一次版本", small_resp["data_version"] == 1)

    conn = connect()
    try:
        meta = services.get_meta(conn)
        check("大批整批退回：只剩小批 10 张", meta["photo_count"] == 10)
        check("只记录成功的一批", meta["batch_count"] == 1)
        check("版本只加一", meta["data_version"] == 1)
    finally:
        conn.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="大批受理与并发重号退回试跑")
    parser.add_argument("--base-url",
                        default=os.environ.get("API_BASE_URL", "http://127.0.0.1:8000"))
    parser.add_argument("--bulk-size", type=int, default=1500,
                        help="大批编号数；默认 1500，已超过经典 SQLite 999 上限")
    parser.add_argument("--skip-http", action="store_true",
                        help="只跑进程内确定性并发段")
    parser.add_argument("--skip-inprocess", action="store_true",
                        help="只跑 HTTP 段")
    parser.add_argument("--reset", action="store_true",
                        help="试跑前先调用 /api/admin/reset 清空服务端数据，便于重复执行")
    args = parser.parse_args()

    if not args.skip_http:
        api = Client(args.base_url)
        if not api.wait_health():
            print(f"ERROR: 服务未就绪：{args.base_url}")
            print("先启动：docker compose up --build -d 或 uvicorn app.main:app --port 8000")
            return 2
        if args.reset:
            status, body = api.call("POST", "/api/admin/reset")
            print(f"[reset] HTTP {status} {body}")
            if status != 200:
                return 2
        run_http_segment(api, args.bulk_size)

    if not args.skip_inprocess:
        run_inprocess_concurrency()

    print("\n========================================")
    print(f"试跑断言：{checks - len(failures)}/{checks} 通过")
    if failures:
        for f in failures:
            print(" -", f)
        return 1
    print("全部大批/并发断言通过 ✅")
    return 0


if __name__ == "__main__":
    sys.exit(main())
