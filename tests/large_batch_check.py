#!/usr/bin/env python3
"""大批量与并发场景测试（直接打服务层 + 临时 SQLite，仅标准库）。

覆盖本次修复：
1. 编号数超过 SQLite 单语句参数上限时，导入/更正/撤回仍能整批办成；
2. 编号冲突或缺失时，跨分块把全部问题照片号一次列全；
3. 成功只记一批、涉及点位各重算一次、data_version 只 +1；
4. 失败批次不改照片、不留改标流水、统计不变、版本不推进；
5. 大批初查期间，其它路段的小批可以先提交；
6. 若小批先录入同号照片，大批导入整批退回（409）并列全重号；
7. 复盘统计只按已提交的整批结果出数。

用法：
    PYTHONPATH=/tmp/pydeps python3 tests/large_batch_check.py
"""

from __future__ import annotations

import os
import sys
import tempfile
import threading
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

# 在导入 app 之前把单语句参数上限压到经典构建水平，强制走分块路径。
os.environ["CRACK_SQL_VAR_LIMIT"] = "800"

from app import services  # noqa: E402
from app.db import connect, init_db  # noqa: E402

N = 3000            # 远大于强制上限 800，必然跨多个分块
SHARED_POINTS = 20  # 大批里每 20 张照片共享一个点位 -> 20 个点
SEG_BIG = "SEG-BIG"
SEG_SMALL = "SEG-SMALL"


def bulk_photos(prefix: str, n: int, segment: str = SEG_BIG,
                points: int = SHARED_POINTS):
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


class LargeBatchTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="large-batch-")
        os.environ["DB_PATH"] = str(Path(self.tmp.name) / "review.db")
        # connect() 在调用时读 DB_PATH，每个用例都拿到全新库
        init_db(connect())
        self.conn = connect()

    def tearDown(self):
        self.conn.close()
        self.tmp.cleanup()

    def meta(self):
        return services.get_meta(self.conn)

    def version(self) -> int:
        return self.meta()["data_version"]


class TestChunkedWriteEndpoints(LargeBatchTestBase):
    def test_01_import_over_limit_succeeds_as_one_batch(self):
        resp = services.import_photos(
            self.conn, {"batch_name": "大批", "photos": bulk_photos("B", N)}
        )
        self.assertEqual(resp["photos_inserted"], N)
        # 成功只记一批
        self.assertEqual(self.meta()["batch_count"], 1)
        # 涉及的 20 个点位各重算一次（去重后）
        self.assertEqual(resp["points_upserted"], SHARED_POINTS)
        self.assertEqual(len(resp["point_summary"]), SHARED_POINTS)
        self.assertEqual(self.meta()["point_count"], SHARED_POINTS)
        # data_version 只加一
        self.assertEqual(resp["data_version"], 1)
        self.assertEqual(self.version(), 1)

    def test_02_correct_over_limit_succeeds_and_recomputes_each_point_once(self):
        services.import_photos(
            self.conn, {"batch_name": "大批", "photos": bulk_photos("B", N)}
        )
        codes = [f"B{i:06d}" for i in range(N)]
        resp = services.correct_labels(
            self.conn, [{"photo_code": c, "label": "no_crack"} for c in codes],
            note="大批更正",
        )
        self.assertEqual(resp["applied"], N)
        self.assertEqual(resp["changed_count"], N)  # 初审 crack -> no_crack，全部变化
        self.assertEqual(resp["affected_point_count"], SHARED_POINTS)
        # 每个点只重算一次，rev 由导入时的 1 变为 2
        self.assertEqual({p["rev"] for p in resp["recomputed_points"]}, {2})
        self.assertEqual(self.version(), 2)
        # 只产生一条改标批次流水
        meta = self.meta()
        self.assertEqual(meta["edit_batch_count"], 1)
        self.assertEqual(meta["edit_count"], N)

    def test_03_withdraw_over_limit_succeeds(self):
        services.import_photos(
            self.conn, {"batch_name": "大批", "photos": bulk_photos("B", N)}
        )
        services.correct_labels(
            self.conn,
            [{"photo_code": f"B{i:06d}", "label": "no_crack"} for i in range(N)],
        )
        codes = [f"B{i:06d}" for i in range(N)]
        resp = services.withdraw_labels(self.conn, codes, note="大批撤回")
        self.assertEqual(resp["applied"], N)
        self.assertEqual(resp["changed_count"], N)  # 撤回恢复初审 crack，全部变化
        self.assertEqual(resp["affected_point_count"], SHARED_POINTS)
        self.assertEqual(self.version(), 3)
        # 撤回后现行标签全部回到初审 crack
        stats = services.get_statistics(self.conn, SEG_BIG)
        cell = stats["error_matrix"]["new_vs_current"]
        # new_pred=no_crack、current 恢复 crack -> 20 个点全部漏判
        self.assertEqual(cell["misjudged"], SHARED_POINTS)

    def test_04_correct_with_missing_codes_lists_all_and_changes_nothing(self):
        services.import_photos(
            self.conn, {"batch_name": "大批", "photos": bulk_photos("B", N)}
        )
        before_ver = self.version()
        ghost = [f"GHOST{i:06d}" for i in range(1500)]  # 跨两个分块的幽灵号
        with self.assertRaises(services.ServiceError) as ctx:
            services.correct_labels(
                self.conn,
                [{"photo_code": f"B{i:06d}", "label": "no_crack"} for i in range(500)]
                + [{"photo_code": g, "label": "no_crack"} for g in ghost],
            )
        err = ctx.exception
        self.assertEqual(err.status_code, 400)
        self.assertEqual(err.details["missing_photo_codes"], ghost)  # 全部列全且保序
        # 失败批次：版本/流水/统计都不变
        self.assertEqual(self.version(), before_ver)
        self.assertEqual(self.meta()["edit_batch_count"], 0)
        self.assertEqual(self.meta()["edit_count"], 0)

    def test_05_withdraw_with_missing_codes_lists_all(self):
        services.import_photos(
            self.conn, {"batch_name": "大批", "photos": bulk_photos("B", N)}
        )
        ghost = [f"X{i:06d}" for i in range(2000)]
        with self.assertRaises(services.ServiceError) as ctx:
            services.withdraw_labels(
                self.conn, [f"B{i:06d}" for i in range(100)] + ghost
            )
        self.assertEqual(ctx.exception.status_code, 400)
        self.assertEqual(ctx.exception.details["missing_photo_codes"], ghost)
        self.assertEqual(self.meta()["edit_count"], 0)

    def test_06_duplicate_import_lists_all_conflicts_across_chunks(self):
        services.import_photos(
            self.conn, {"batch_name": "大批", "photos": bulk_photos("B", N)}
        )
        # 再来一批：前 500 个号与已提交批次冲突，且冲突号跨分块分布
        dup = bulk_photos("B", N)
        dup += bulk_photos("C", 100, segment="OTHER")
        with self.assertRaises(services.ServiceError) as ctx:
            services.import_photos(self.conn, {"batch_name": "冲突批", "photos": dup})
        err = ctx.exception
        self.assertEqual(err.status_code, 409)
        expected = sorted(f"B{i:06d}" for i in range(N))
        self.assertEqual(err.details["existing_photo_codes"], expected)
        # 整批退回：照片数、批次数、版本都不变
        meta = self.meta()
        self.assertEqual(meta["photo_count"], N)
        self.assertEqual(meta["batch_count"], 1)
        self.assertEqual(meta["data_version"], 1)

    def test_07_statistics_reflect_only_committed_batches(self):
        services.import_photos(
            self.conn, {"batch_name": "大批", "photos": bulk_photos("B", N)}
        )
        stats = services.get_statistics(self.conn, SEG_BIG)
        # 20 个点四项都确定（old=crack, new=no_crack, initial=current=crack）
        self.assertEqual(stats["point_counts"]["included"], SHARED_POINTS)
        matrix = [stats["error_matrix"][k]["misjudged"] for k in
                  ("old_vs_initial", "new_vs_initial",
                   "old_vs_current", "new_vs_current")]
        # old=crack 对 crack 全对；new=no_crack 对 crack 全错
        self.assertEqual(matrix, [0, SHARED_POINTS, 0, SHARED_POINTS])

        # 一次失败的更正不得影响统计
        with self.assertRaises(services.ServiceError):
            services.correct_labels(
                self.conn,
                [{"photo_code": "NO-SUCH", "label": "no_crack"}],
            )
        stats2 = services.get_statistics(self.conn, SEG_BIG)
        matrix2 = [stats2["error_matrix"][k]["misjudged"] for k in
                   ("old_vs_initial", "new_vs_initial",
                    "old_vs_current", "new_vs_current")]
        self.assertEqual(matrix2, matrix)
        self.assertEqual(stats2["data_version"], stats["data_version"])


class TestConcurrentBatches(LargeBatchTestBase):
    def setUp(self):
        super().setUp()
        # 并发用例各自使用独立连接（与 FastAPI 每请求一个连接一致）
        self.conn.close()

    def _fresh(self):
        return connect()

    def test_08_small_batch_on_other_segment_commits_while_bulk_checks(self):
        """大批预检（只读分块查询）期间，另一路段的小批正常提交。"""
        barrier = threading.Event()

        def small_batch():
            # 等大批完成事务外预检后再写；小批用独立连接拿写锁不应被读阻塞
            barrier.wait(timeout=10)
            c = self._fresh()
            try:
                resp = services.import_photos(
                    c,
                    {
                        "batch_name": "小批",
                        "photos": bulk_photos("S", 50, segment=SEG_SMALL, points=5),
                    },
                )
                small_batch.result = resp  # type: ignore[attr-defined]
            finally:
                c.close()

        # 让大批在“预检通过、即将 BEGIN IMMEDIATE”处放行小批
        original = services._existing_photo_codes
        call_count = {"n": 0}

        def hooked(conn, codes):
            out = original(conn, codes)
            call_count["n"] += 1
            if call_count["n"] == 1:  # 事务外预检
                barrier.set()
                # 给小批一点时间先拿到写锁并提交
                threading.Event().wait(0.5)
            return out

        services._existing_photo_codes = hooked
        try:
            t = threading.Thread(target=small_batch)
            t.start()
            big = self._fresh()
            try:
                big_resp = services.import_photos(
                    big,
                    {"batch_name": "大批", "photos": bulk_photos("B", N)},
                )
            finally:
                big.close()
            t.join(timeout=30)
        finally:
            services._existing_photo_codes = original

        self.assertFalse(t.is_alive())
        # 两批都成功：小批先提交，大批随后提交，各算一批
        self.assertEqual(small_batch.result["photos_inserted"], 50)  # type: ignore[attr-defined]
        self.assertEqual(big_resp["photos_inserted"], N)
        meta = services.get_meta(self._fresh())
        self.assertEqual(meta["batch_count"], 2)
        self.assertEqual(meta["photo_count"], N + 50)
        self.assertEqual(meta["segment_count"], 2)
        # 每批各推进一次版本
        self.assertEqual(meta["data_version"], 2)

    def test_09_bulk_rejected_when_small_batch_inserts_same_code_first(self):
        """小批先录入同号照片 -> 大批整批退回 409，并列全全部重号。"""
        release = threading.Event()
        proceed = threading.Event()

        original = services._existing_photo_codes
        call_count = {"n": 0}

        def hooked(conn, codes):
            out = original(conn, codes)
            call_count["n"] += 1
            if call_count["n"] == 1:  # 大批事务外预检通过、加锁前
                release.set()
                proceed.wait(timeout=10)  # 等小批提交完再继续
            return out

        services._existing_photo_codes = hooked
        bulk_error = []
        try:
            def bulk_import():
                c = self._fresh()
                try:
                    services.import_photos(
                        c,
                        {"batch_name": "大批", "photos": bulk_photos("B", N)},
                    )
                except services.ServiceError as e:
                    bulk_error.append(e)
                finally:
                    c.close()

            t = threading.Thread(target=bulk_import)
            t.start()
            self.assertTrue(release.wait(timeout=10))

            # 小批：录入 10 个与大批同号的照片（不同路段），先提交
            small_codes = [f"B{i:06d}" for i in range(10)]
            c = self._fresh()
            try:
                small_resp = services.import_photos(
                    c,
                    {
                        "batch_name": "抢先小批",
                        "photos": bulk_photos("B", 10, segment=SEG_SMALL, points=3),
                    },
                )
            finally:
                c.close()
            proceed.set()
            t.join(timeout=30)
        finally:
            services._existing_photo_codes = original

        self.assertFalse(t.is_alive())
        self.assertEqual(len(bulk_error), 1)
        err = bulk_error[0]
        self.assertEqual(err.status_code, 409)
        # 全部 10 个重号一次列全
        self.assertEqual(err.details["existing_photo_codes"], sorted(small_codes))

        # 大批整批退回：只剩小批的 10 张、一个批次、版本只推进过一次
        meta = services.get_meta(self._fresh())
        self.assertEqual(meta["photo_count"], 10)
        self.assertEqual(meta["batch_count"], 1)
        self.assertEqual(meta["point_count"], 3)
        self.assertEqual(meta["data_version"], 1)
        self.assertEqual(small_resp["data_version"], 1)

    def test_10_bulk_correct_and_small_correct_both_commit_serially(self):
        """大批更正期间，另一路段小批更正不被拖死，两批各成一批、版本各 +1。"""
        c0 = self._fresh()
        services.import_photos(
            c0, {"batch_name": "大批", "photos": bulk_photos("B", N)}
        )
        services.import_photos(
            c0,
            {"batch_name": "小批",
             "photos": bulk_photos("S", 40, segment=SEG_SMALL, points=4)},
        )
        c0.close()

        errors: list[Exception] = []

        def bulk_correct():
            c = self._fresh()
            try:
                services.correct_labels(
                    c,
                    [{"photo_code": f"B{i:06d}", "label": "no_crack"}
                     for i in range(N)],
                    note="大批更正",
                )
            except Exception as e:  # noqa: BLE001
                errors.append(e)
            finally:
                c.close()

        def small_correct():
            c = self._fresh()
            try:
                services.correct_labels(
                    c,
                    [{"photo_code": f"S{i:06d}", "label": "crack"}
                     for i in range(40)],
                    note="小批更正",
                )
            except Exception as e:  # noqa: BLE001
                errors.append(e)
            finally:
                c.close()

        t1 = threading.Thread(target=bulk_correct)
        t2 = threading.Thread(target=small_correct)
        t1.start(); t2.start()
        t1.join(timeout=60); t2.join(timeout=60)
        self.assertFalse(t1.is_alive() or t2.is_alive())
        self.assertEqual(errors, [])

        meta = services.get_meta(self._fresh())
        # 两个改标批次、N+40 条流水，版本在 2 次导入后再 +2
        self.assertEqual(meta["edit_batch_count"], 2)
        self.assertEqual(meta["edit_count"], N + 40)
        self.assertEqual(meta["data_version"], 4)
        # 两个路段的点都在，互不影响
        self.assertEqual(meta["segment_count"], 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
