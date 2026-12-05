"""SQLite 连接与表结构。

设计要点：
- photos 保存照片明细（编号/路段/点位/两版预测/初审标签/现行标签）。
- point_summary 是“按点归并”后的已提交快照：导入时全量重算涉及点，
  改标时只重算被涉及的点；统计接口只读这张表，不重扫照片明细。
- 所有写操作在单个显式事务内完成，失败整体回滚，标签与统计保持照旧。
"""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from typing import Iterator, Sequence

from .config import resolve_db_path

SCHEMA = """
CREATE TABLE IF NOT EXISTS app_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS batches (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    name        TEXT NOT NULL,
    photo_count INTEGER NOT NULL DEFAULT 0,
    created_at  TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS photos (
    photo_code     TEXT PRIMARY KEY,                 -- 照片编号
    batch_id       INTEGER NOT NULL REFERENCES batches(id),
    segment        TEXT NOT NULL,                    -- 路段
    point_id       TEXT NOT NULL,                     -- 巡检点位
    old_pred       TEXT NOT NULL CHECK (old_pred IN ('crack','no_crack','missing')),
    new_pred       TEXT NOT NULL CHECK (new_pred IN ('crack','no_crack','missing')),
    initial_label  TEXT NOT NULL CHECK (initial_label IN ('crack','no_crack','missing')),
    current_label  TEXT NOT NULL CHECK (current_label IN ('crack','no_crack','missing')),
    created_at     TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_photos_segment_point
    ON photos(segment, point_id);

CREATE TABLE IF NOT EXISTS label_edit_batches (
    edit_batch_id TEXT PRIMARY KEY,
    action        TEXT NOT NULL CHECK (action IN ('correct','withdraw')),
    note          TEXT,
    item_count    INTEGER NOT NULL,
    created_at    TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS label_edits (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    edit_batch_id  TEXT NOT NULL REFERENCES label_edit_batches(edit_batch_id),
    photo_code     TEXT NOT NULL REFERENCES photos(photo_code),
    action         TEXT NOT NULL CHECK (action IN ('correct','withdraw')),
    new_label      TEXT CHECK (new_label IS NULL OR new_label IN ('crack','no_crack','missing')),
    label_before   TEXT NOT NULL,
    label_after    TEXT NOT NULL,
    created_at     TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_label_edits_photo ON label_edits(photo_code);
CREATE INDEX IF NOT EXISTS idx_label_edits_batch ON label_edits(edit_batch_id);

-- 点级归并快照：四项分别对应 旧预测/新预测/初审标签/现行标签
CREATE TABLE IF NOT EXISTS point_summary (
    segment         TEXT NOT NULL,
    point_id        TEXT NOT NULL,
    photo_count     INTEGER NOT NULL,
    old_merged      TEXT NOT NULL CHECK (old_merged IN ('crack','no_crack','unknown')),
    new_merged      TEXT NOT NULL CHECK (new_merged IN ('crack','no_crack','unknown')),
    initial_merged  TEXT NOT NULL CHECK (initial_merged IN ('crack','no_crack','unknown')),
    current_merged  TEXT NOT NULL CHECK (current_merged IN ('crack','no_crack','unknown')),
    rev             INTEGER NOT NULL DEFAULT 1,      -- 该点归并快照版本，每次重算 +1
    updated_at      TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (segment, point_id)
);

CREATE INDEX IF NOT EXISTS idx_point_summary_segment ON point_summary(segment);
"""


# SQLite 单条语句的参数（host parameter）数量上限的安全余量。
# 取余量而不是贴线，给同语句里可能出现的其它占位符留出空间。
_VAR_LIMIT_MARGIN = 32
# 无法从运行时探测上限时的保守默认：兼容最老的 999 上限构建。
_FALLBACK_VAR_LIMIT = 999


def sqlite_variable_limit(conn: sqlite3.Connection | None = None) -> int:
    """探测当前 SQLite 构建允许的单语句参数上限。

    优先读环境变量 ``CRACK_SQL_VAR_LIMIT``（便于在高上限构建上验证分块逻辑）；
    其次用 Python 3.11+ 的 ``Connection.limit`` 运行时探测；
    再按 SQLite 版本推断（3.32.0 起默认 32766，更早为 999）；都不可得时用 999。
    """
    env = os.environ.get("CRACK_SQL_VAR_LIMIT")
    if env:
        try:
            value = int(env)
            if value > 0:
                return value
        except ValueError:
            pass
    own = conn is None
    conn = conn or sqlite3.connect(":memory:")
    try:
        limit_api = getattr(conn, "limit", None)
        if callable(limit_api):
            attr = getattr(sqlite3, "SQLITE_LIMIT_VARIABLE_NUMBER", None)
            if attr is not None:
                value = int(limit_api(attr))
                if value > 0:
                    return value
        version = tuple(int(x) for x in sqlite3.sqlite_version.split(".")[:3])
        return 32766 if version >= (3, 32, 0) else _FALLBACK_VAR_LIMIT
    finally:
        if own:
            conn.close()


def chunked(items: Sequence, size: int) -> Iterator[Sequence]:
    """把序列切成每段不超过 size 的小块（size 自动收敛到 >=1）。"""
    step = max(1, int(size))
    for start in range(0, len(items), step):
        yield items[start:start + step]


def safe_chunk_size(conn: sqlite3.Connection) -> int:
    """单条语句可安全使用的占位符数量（上限减去安全余量，最小为 1）。

    结果缓存在连接对象上：同一连接的大批分块只探测一次；
    测试通过环境变量调小上限时使用新连接即可立即生效。
    """
    cached = getattr(conn, "_crack_safe_chunk_size", None)
    if cached is None:
        cached = max(1, sqlite_variable_limit(conn) - _VAR_LIMIT_MARGIN)
        try:
            setattr(conn, "_crack_safe_chunk_size", cached)
        except AttributeError:  # pragma: no cover - 极端代理连接不允许设属性
            pass
    return cached


def db_path() -> Path:
    p = Path(resolve_db_path())
    p.parent.mkdir(parents=True, exist_ok=True)
    return p


def connect() -> sqlite3.Connection:
    # isolation_level=None：交给我们显式管理 BEGIN/COMMIT/ROLLBACK
    conn = sqlite3.connect(str(db_path()), isolation_level=None, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 5000")
    conn.execute("PRAGMA journal_mode = WAL")
    return conn


def init_db(conn: sqlite3.Connection | None = None) -> None:
    own = conn is None
    conn = conn or connect()
    try:
        conn.executescript(SCHEMA)
        conn.execute(
            "INSERT INTO app_meta(key, value) VALUES('data_version','0') "
            "ON CONFLICT(key) DO NOTHING"
        )
    finally:
        if own:
            conn.close()


def get_db():
    """FastAPI 依赖：每请求一个连接。"""
    conn = connect()
    try:
        yield conn
    finally:
        conn.close()
