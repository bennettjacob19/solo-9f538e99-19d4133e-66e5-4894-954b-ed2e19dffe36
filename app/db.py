"""SQLite 持久层。

设计要点：
- 每份报告一行，``report_id`` 为主键；内容指纹用于“同号同内容只计一次 / 内容冲突退回”。
- 每张装载表按 ``(process_start_id, revision)`` 唯一存储全部历史版本；
  当前生效表 = 同进程 ``revision`` 最大的一行，迟到的低修订号在 API 层被拒绝。
- 认领（claims）：一次认领把当时整组报告清单**冻结**进 ``claim_items``
  （后来入组的报告不自动加入）；报告移组、服务重启后凭认领号仍可查
  负责人与接手时的清单；``status`` 为 ``active``（未交回）或 ``returned``。
- 每个请求使用独立连接；查询分组时在同一个显式只读事务内读取
  报告与当前表，配合 SQLite WAL 的快照隔离，保证分组/清单/计数同源；
  认领在 ``BEGIN IMMEDIATE`` 写事务内完成“算组-查占用-落清单”，
  失败整体回滚，不留下部分占用。
"""
from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from typing import Optional

DEFAULT_DB_PATH = os.environ.get("DB_PATH", "data/crash_groups.db")

SCHEMA = """
CREATE TABLE IF NOT EXISTS reports (
    report_id          TEXT PRIMARY KEY,
    process_start_id   TEXT NOT NULL,
    frames_json        TEXT NOT NULL,
    content_hash       TEXT NOT NULL,
    frame_count        INTEGER NOT NULL,
    created_at         TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    updated_at         TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

CREATE TABLE IF NOT EXISTS map_versions (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    process_start_id   TEXT NOT NULL,
    revision           INTEGER NOT NULL,
    modules_json       TEXT NOT NULL,
    payload_hash       TEXT NOT NULL,
    created_at         TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    UNIQUE (process_start_id, revision)
);

CREATE INDEX IF NOT EXISTS idx_map_versions_proc_rev
    ON map_versions (process_start_id, revision DESC);

-- 认领单：值班员凭一份已定位报告接手其当前所在整组。
-- group_id / signature_string / state_fingerprint 记录接手时的归组状态，
-- 供事后追溯（报告随后可能因装载表更正而移组）。
CREATE TABLE IF NOT EXISTS claims (
    claim_id           TEXT PRIMARY KEY,
    owner_name         TEXT NOT NULL,
    anchor_report_id   TEXT NOT NULL,
    group_id           TEXT NOT NULL,
    signature_string   TEXT NOT NULL,
    state_fingerprint  TEXT NOT NULL,
    status             TEXT NOT NULL DEFAULT 'active'
                       CHECK (status IN ('active', 'returned')),
    created_at         TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    returned_at        TEXT
);

-- 认领时冻结的整组清单：只增不删（交回只改 claims.status），
-- 因此报告移组或服务重启后，接手时的清单仍可原样查出；
-- 后来才入组的报告不会出现在这里。
CREATE TABLE IF NOT EXISTS claim_items (
    claim_id      TEXT NOT NULL REFERENCES claims (claim_id),
    report_id     TEXT NOT NULL,
    content_hash  TEXT NOT NULL,
    PRIMARY KEY (claim_id, report_id)
);

CREATE INDEX IF NOT EXISTS idx_claim_items_report
    ON claim_items (report_id);

CREATE INDEX IF NOT EXISTS idx_claims_status
    ON claims (status);
"""


def resolve_db_path(db_path: Optional[str] = None) -> Path:
    path = Path(db_path or DEFAULT_DB_PATH)
    if str(path.parent) not in ("", "."):
        path.parent.mkdir(parents=True, exist_ok=True)
    return path


def connect(db_path: Optional[str] = None) -> sqlite3.Connection:
    """打开一个连接。

    ``isolation_level=None`` 表示 autocommit，事务边界由代码显式
    ``BEGIN`` / ``COMMIT`` / ``ROLLBACK`` 控制，避免 sqlite3 模块隐式事务
    与我们的快照读取互相干扰。
    """
    path = resolve_db_path(db_path)
    conn = sqlite3.connect(
        str(path),
        timeout=15.0,
        check_same_thread=False,
        isolation_level=None,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 15000")
    # WAL 让读事务不阻塞写、写不阻塞读；每次连接设置一次也无害。
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)
    conn.commit()
