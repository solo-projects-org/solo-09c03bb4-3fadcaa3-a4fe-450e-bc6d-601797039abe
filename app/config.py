"""运行配置：数据库路径可用环境变量 DB_PATH 覆盖（Docker 中挂到 /data）。

DB_PATH 用函数在每次连接时读取环境变量，便于测试用例切换临时库，
也让运行时改环境变量立即生效；未设置时回落到仓库内 data/review.db。
"""

from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DEFAULT_DB_PATH = str(PROJECT_ROOT / "data" / "review.db")


def resolve_db_path() -> str:
    return os.environ.get("DB_PATH", DEFAULT_DB_PATH)


API_TITLE = "裂缝巡检复盘接口"
API_VERSION = "1.0.0"
