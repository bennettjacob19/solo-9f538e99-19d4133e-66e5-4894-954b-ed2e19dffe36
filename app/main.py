"""FastAPI 应用：崩溃报告与进程装载表的接收、归组查询、整组认领。

启动（本地）：
    DB_PATH=data/crash_groups.db uvicorn app.main:app --host 0.0.0.0 --port 8000
容器：
    docker compose up --build
然后浏览器打开 http://127.0.0.1:8000/docs 交互式演示。
"""
from __future__ import annotations

import json
import sqlite3
import uuid
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timezone
from typing import Any, Dict, Iterator, List, Optional, Tuple

from fastapi import Depends, FastAPI, Query
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse

from . import __version__
from .addressing import canonical_json, map_payload_hash, report_content_hash
from .db import connect, init_db
from .errors import ApiError, ConflictError, StaleRevisionError, api_error_handler, validation_error_handler
from .grouping import (
    LoadTable,
    blocking_claims,
    build_groups,
    claims_by_report,
    group_claim_view,
    parse_load_tables,
    state_fingerprint,
)
from .models import ClaimCreate, MapCreate, ReportCreate


@contextmanager
def transaction(conn: sqlite3.Connection, immediate: bool = False) -> Iterator[sqlite3.Connection]:
    """显式事务边界。

    - ``immediate=False``：普通 ``BEGIN``，读事务在首次读时建立 SQLite 快照，
      用于 /api/groups 这类“分组/清单/计数必须同源”的查询；
    - ``immediate=True``：``BEGIN IMMEDIATE``，写事务一开始就拿写锁，
      保证“查重-插入”在并发下也不会产生重复号。
    """
    conn.execute("BEGIN IMMEDIATE" if immediate else "BEGIN")
    try:
        yield conn
        conn.execute("COMMIT")
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise


def get_conn() -> Iterator[sqlite3.Connection]:
    conn = connect()
    try:
        yield conn
    finally:
        conn.close()


@asynccontextmanager
async def lifespan(_app: FastAPI) -> Iterator[None]:
    conn = connect()
    try:
        init_db(conn)
    finally:
        conn.close()
    yield


app = FastAPI(
    title="崩溃栈归组服务 Crash Grouping",
    version=__version__,
    description=(
        "滚动发布期间，帮助值班员把同一根因的崩溃按 Linux 栈帧归一化后归组，并支持整组认领。\n\n"
        "**核心规则**\n"
        "1. `POST /api/reports` 接收报告号、进程启动标识、有序栈帧绝对地址；"
        "同号同内容幂等只计一次，同号内容冲突返回 409。\n"
        "2. `POST /api/maps` 凭进程启动标识另行提交装载表（装载区间、基址、GNU Build ID、修订号）；"
        "修订号单调递增，迟到的旧表返回 409 且不覆盖新版。\n"
        "3. `GET /api/groups` 在同一 SQLite 快照事务内按栈帧顺序解析 "
        "`(Build ID, 模块内偏移=地址-基址)`，整串相同归一组；任一帧定位不全的报告进入 `unresolved` 单列；"
        "每组同时列出尚未交回的认领号。\n"
        "4. 补交装载表或提交更高修订的更正表后，再次查询即按新表归组（报告可能移组）。\n"
        "5. `POST /api/claims` 凭姓名 + 一份已定位报告的编号接手其当前所在**整组**；"
        "认领号可查负责人与接手时冻结的清单（移组、重启后仍可查，后来入组的不自动加入）；"
        "组内已有未交回认领时整组认领退回并列出全部挡路认领号；"
        "`POST /api/claims/{claim_id}/return` 凭认领号交回，只释放该份清单。\n"
        "6. 上报、改表、交回与查询/认领重叠时，每次查询和认领都在同一事务快照上"
        "确定组员与认领结果；认领失败整体回滚，不留部分占用。"
    ),
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins="*",
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.add_exception_handler(ApiError, api_error_handler)
app.add_exception_handler(RequestValidationError, validation_error_handler)


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _map_to_public(row: sqlite3.Row, include_modules: bool = True) -> Dict[str, Any]:
    modules = json.loads(row["modules_json"])
    result: Dict[str, Any] = {
        "process_start_id": row["process_start_id"],
        "revision": row["revision"],
        "payload_hash": row["payload_hash"],
        "created_at": row["created_at"],
    }
    if include_modules:
        result["modules"] = modules
    return result


@app.get("/healthz", tags=["运维"])
def healthz(conn: sqlite3.Connection = Depends(get_conn)) -> Dict[str, str]:
    conn.execute("SELECT 1").fetchone()
    return {"status": "ok", "service": "crash-grouper", "version": __version__, "time": _now_iso()}


@app.get("/", response_class=HTMLResponse, tags=["演示"])
def index() -> str:
    return """<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="utf-8">
<title>崩溃栈归组服务</title>
<style>
 body{font-family:-apple-system,"Segoe UI",Roboto,"PingFang SC","Microsoft YaHei",sans-serif;
   max-width:860px;margin:48px auto;padding:0 24px;color:#1f2937;line-height:1.7}
 h1{font-size:28px;margin-bottom:8px} .sub{color:#6b7280;margin-top:0}
 a.btn{display:inline-block;margin:8px 8px 8px 0;padding:10px 18px;border-radius:8px;
   background:#2563eb;color:#fff;text-decoration:none;font-weight:600}
 a.btn.secondary{background:#e5e7eb;color:#111827}
 code{background:#f3f4f6;padding:2px 6px;border-radius:4px}
 .card{border:1px solid #e5e7eb;border-radius:12px;padding:16px 20px;margin:16px 0}
 ol li{margin:6px 0}
</style></head><body>
<h1>崩溃栈归组服务</h1>
<p class="sub">FastAPI + SQLite · 按 (GNU Build ID, 模块内偏移) 的有序整串归组 · 支持整组认领</p>
<p>
  <a class="btn" href="/docs">打开 /docs 交互式演示（Swagger UI）</a>
  <a class="btn secondary" href="/redoc">ReDoc 文档</a>
  <a class="btn secondary" href="/api/groups">查看当前归组结果</a>
  <a class="btn secondary" href="/api/claims">查看认领单</a>
  <a class="btn secondary" href="/healthz">健康检查</a>
</p>
<div class="card"><strong>推荐演示路径（在 /docs 中依次 Try it out）</strong>
<ol>
  <li><code>POST /api/maps</code> 提交各进程启动标识的装载表（含 revision）。</li>
  <li><code>POST /api/reports</code> 提交报告号 + process_start_id + 栈帧绝对地址。</li>
  <li><code>GET /api/groups</code> 查看分组、每组报告清单与计数、各组未交回的认领号，以及定位不全单列。</li>
  <li><code>POST /api/claims</code> 凭姓名 + 已定位报告号接手其当前所在整组；<code>GET /api/claims/{claim_id}</code> 查负责人与接手时冻结的清单。</li>
  <li>对同一进程提交更高 <code>revision</code> 的更正装载表，再次 <code>GET /api/groups</code>，观察报告移组；已认领的清单仍凭认领号原样可查。</li>
  <li>组内有未交回认领时再次 <code>POST /api/claims</code> → 409 并列出挡路认领号；<code>POST /api/claims/{claim_id}/return</code> 交回后即可再次认领。</li>
  <li>重复提交同号同内容报告 → 200 duplicate；同号改内容 → 409；旧修订表 → 409 stale_revision。</li>
</ol></div>
<div class="card"><strong>命令行自测</strong>
<pre style="background:#0f172a;color:#e2e8f0;padding:14px;border-radius:8px;overflow:auto">
python3 scripts/self_test.py http://127.0.0.1:8000</pre>
</div>
</body></html>"""


# ---------------------------------------------------------------------------
# 报告
# ---------------------------------------------------------------------------

@app.post("/api/reports", tags=["崩溃报告"], status_code=201,
          summary="提交崩溃报告（报告号 + 进程启动标识 + 有序栈帧绝对地址）")
def create_report(payload: ReportCreate, conn: sqlite3.Connection = Depends(get_conn)):
    frames = list(payload.frames)  # 已由模型校验器规范化为 List[int]
    content_hash = report_content_hash(payload.process_start_id, frames)

    with transaction(conn, immediate=True):
        existing = conn.execute(
            "SELECT content_hash FROM reports WHERE report_id = ?",
            (payload.report_id,),
        ).fetchone()

        if existing is not None:
            if existing["content_hash"] == content_hash:
                # 同号同内容：幂等，只计一次。
                return JSONResponse(
                    status_code=200,
                    content={
                        "status": "duplicate",
                        "report_id": payload.report_id,
                        "message": "同号同内容报告已存在，按幂等处理，不重复计数",
                        "content_hash": content_hash,
                    },
                )
            raise ConflictError(
                "report_content_conflict",
                f"报告号 {payload.report_id} 已存在但内容不同，内容冲突，退回本次提交",
                {
                    "report_id": payload.report_id,
                    "existing_content_hash": existing["content_hash"],
                    "submitted_content_hash": content_hash,
                },
            )

        conn.execute(
            """
            INSERT INTO reports (report_id, process_start_id, frames_json, content_hash, frame_count)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                payload.report_id,
                payload.process_start_id,
                canonical_json(frames),
                content_hash,
                len(frames),
            ),
        )

    return {
        "status": "accepted",
        "report_id": payload.report_id,
        "process_start_id": payload.process_start_id,
        "frame_count": len(frames),
        "content_hash": content_hash,
        "message": "报告已接收；调用 GET /api/groups 查看归组结果",
    }


@app.get("/api/reports", tags=["崩溃报告"], summary="列出已接收的报告")
def list_reports(
    process_start_id: Optional[str] = Query(None, description="按进程启动标识过滤"),
    conn: sqlite3.Connection = Depends(get_conn),
) -> Dict[str, Any]:
    sql = "SELECT * FROM reports"
    params: list[Any] = []
    if process_start_id:
        sql += " WHERE process_start_id = ?"
        params.append(process_start_id)
    sql += " ORDER BY report_id"
    rows = conn.execute(sql, params).fetchall()
    reports = [
        {
            "report_id": r["report_id"],
            "process_start_id": r["process_start_id"],
            "frames": json.loads(r["frames_json"]),
            "frame_count": r["frame_count"],
            "content_hash": r["content_hash"],
            "created_at": r["created_at"],
            "updated_at": r["updated_at"],
        }
        for r in rows
    ]
    return {"count": len(reports), "reports": reports}


# ---------------------------------------------------------------------------
# 装载表
# ---------------------------------------------------------------------------

@app.post("/api/maps", tags=["装载表"], status_code=201,
          summary="提交某进程启动标识的装载表（区间/基址/Build ID/修订号）")
def create_map(payload: MapCreate, conn: sqlite3.Connection = Depends(get_conn)):
    modules = payload.normalized_modules()
    payload_hash = map_payload_hash(payload.process_start_id, payload.revision, modules)

    with transaction(conn, immediate=True):
        exact = conn.execute(
            "SELECT payload_hash FROM map_versions WHERE process_start_id = ? AND revision = ?",
            (payload.process_start_id, payload.revision),
        ).fetchone()

        if exact is not None:
            if exact["payload_hash"] == payload_hash:
                return JSONResponse(
                    status_code=200,
                    content={
                        "status": "duplicate",
                        "process_start_id": payload.process_start_id,
                        "revision": payload.revision,
                        "message": "同一修订号同一内容的装载表已存在，按幂等处理",
                        "payload_hash": payload_hash,
                    },
                )
            raise ConflictError(
                "map_revision_conflict",
                f"进程 {payload.process_start_id} 的修订号 {payload.revision} 已存在但表内容不同",
                {
                    "process_start_id": payload.process_start_id,
                    "revision": payload.revision,
                    "existing_payload_hash": exact["payload_hash"],
                    "submitted_payload_hash": payload_hash,
                },
            )

        current = conn.execute(
            "SELECT MAX(revision) AS max_rev FROM map_versions WHERE process_start_id = ?",
            (payload.process_start_id,),
        ).fetchone()["max_rev"]

        if current is not None and payload.revision < current:
            # 迟到的旧表：拒绝，绝不覆盖新版（也不写入历史，避免歧义）。
            raise StaleRevisionError(payload.process_start_id, payload.revision, int(current))

        conn.execute(
            """
            INSERT INTO map_versions (process_start_id, revision, modules_json, payload_hash)
            VALUES (?, ?, ?, ?)
            """,
            (
                payload.process_start_id,
                payload.revision,
                canonical_json(modules),
                payload_hash,
            ),
        )

    return {
        "status": "accepted",
        "process_start_id": payload.process_start_id,
        "revision": payload.revision,
        "current_revision": payload.revision,
        "module_count": len(modules),
        "payload_hash": payload_hash,
        "message": "装载表已生效；归组查询将使用该进程的最新修订版",
    }


@app.get("/api/maps", tags=["装载表"], summary="列出各进程启动标识当前生效的装载表")
def list_maps(conn: sqlite3.Connection = Depends(get_conn)) -> Dict[str, Any]:
    rows = conn.execute(
        """
        SELECT mv.* FROM map_versions mv
        JOIN (SELECT process_start_id, MAX(revision) AS max_rev
              FROM map_versions GROUP BY process_start_id) cur
          ON cur.process_start_id = mv.process_start_id AND cur.max_rev = mv.revision
        ORDER BY mv.process_start_id
        """
    ).fetchall()
    tables = [_map_to_public(r) for r in rows]
    return {"count": len(tables), "maps": tables}


@app.get("/api/maps/{process_start_id}", tags=["装载表"],
         summary="查询某进程启动标识的当前装载表（history=true 附带全部修订）")
def get_map(
    process_start_id: str,
    history: bool = Query(False, description="为 true 时返回该进程的全部修订版本"),
    conn: sqlite3.Connection = Depends(get_conn),
) -> Dict[str, Any]:
    current_row = conn.execute(
        """
        SELECT * FROM map_versions
        WHERE process_start_id = ?
        ORDER BY revision DESC LIMIT 1
        """,
        (process_start_id,),
    ).fetchone()
    if current_row is None:
        raise ApiError(
            404,
            "map_not_found",
            f"进程启动标识 {process_start_id} 没有任何装载表",
            {"process_start_id": process_start_id},
        )

    result: Dict[str, Any] = {"current": _map_to_public(current_row)}
    if history:
        rows = conn.execute(
            "SELECT * FROM map_versions WHERE process_start_id = ? ORDER BY revision DESC",
            (process_start_id,),
        ).fetchall()
        result["history"] = [_map_to_public(r) for r in rows]
    return result


# ---------------------------------------------------------------------------
# 归组查询（核心）
# ---------------------------------------------------------------------------

Snapshot = Tuple[List[Dict[str, Any]], Dict[str, LoadTable], Dict[str, Any], str, List[Dict[str, Any]]]


def _load_snapshot(conn: sqlite3.Connection) -> Snapshot:
    """在**当前事务**内取齐归组所需的一切：报告、各进程当前装载表、未交回认领。

    调用方必须已开启事务（只读 ``BEGIN`` 或 ``BEGIN IMMEDIATE``），
    因此本函数读到的永远是同一份已提交状态；分组、清单、计数、认领占用
    都从这份快照派生，互不矛盾。
    """
    report_rows = conn.execute(
        """
        SELECT report_id, process_start_id, frames_json, content_hash
        FROM reports ORDER BY report_id
        """
    ).fetchall()

    map_rows = conn.execute(
        """
        SELECT mv.process_start_id, mv.revision, mv.modules_json, mv.payload_hash
        FROM map_versions mv
        JOIN (SELECT process_start_id, MAX(revision) AS max_rev
              FROM map_versions GROUP BY process_start_id) cur
          ON cur.process_start_id = mv.process_start_id
         AND cur.max_rev = mv.revision
        ORDER BY mv.process_start_id
        """
    ).fetchall()

    claim_rows = conn.execute(
        """
        SELECT c.claim_id, c.owner_name, c.created_at, ci.report_id
        FROM claims c
        JOIN claim_items ci ON ci.claim_id = c.claim_id
        WHERE c.status = 'active'
        ORDER BY c.claim_id, ci.report_id
        """
    ).fetchall()

    reports = [
        {
            "report_id": r["report_id"],
            "process_start_id": r["process_start_id"],
            "frames": json.loads(r["frames_json"]),
            "content_hash": r["content_hash"],
        }
        for r in report_rows
    ]
    tables = parse_load_tables(map_rows)
    grouping = build_groups(reports, tables)
    fingerprint = state_fingerprint(reports, tables)

    active_by_id: Dict[str, Dict[str, Any]] = {}
    for row in claim_rows:
        claim = active_by_id.setdefault(
            row["claim_id"],
            {
                "claim_id": row["claim_id"],
                "owner_name": row["owner_name"],
                "created_at": row["created_at"],
                "report_ids": [],
            },
        )
        claim["report_ids"].append(row["report_id"])

    return reports, tables, grouping, fingerprint, list(active_by_id.values())


@app.get("/api/groups", tags=["归组"],
         summary="按当前同一状态计算分组、报告清单与计数（含各组未交回认领号）")
def get_groups(conn: sqlite3.Connection = Depends(get_conn)) -> Dict[str, Any]:
    # 整个计算放在同一个只读快照事务里：报告、装载表与认领在同一快照上读取，
    # 后续 Python 归组也基于这份快照，保证分组/清单/次数/认领占用同源。
    with transaction(conn, immediate=False):
        reports, tables, grouping, fingerprint, active_claims = _load_snapshot(conn)
        revisions = {pid: table.revision for pid, table in sorted(tables.items())}

        # 每组列出覆盖其当前成员的未交回认领号（报告移组后，认领号跟着报告走）。
        by_report = claims_by_report(active_claims)
        for group in grouping["groups"]:
            member_ids = [r["report_id"] for r in group["reports"]]
            group["active_claims"] = group_claim_view(member_ids, by_report)
        grouping["summary"]["active_claims"] = len(active_claims)

    return {
        "generated_at": _now_iso(),
        "state_fingerprint": fingerprint,
        "snapshot": {
            "read_consistency": "single_sqlite_snapshot_transaction",
            "reports_total": len(reports),
            "map_processes": len(tables),
            "current_map_revisions": revisions,
        },
        **grouping,
    }


# ---------------------------------------------------------------------------
# 认领（整组接手 / 查询 / 交回）
# ---------------------------------------------------------------------------

def _new_claim_id(conn: sqlite3.Connection) -> str:
    """生成不冲突的认领号（``c-`` + 12 位十六进制）。"""
    for _ in range(10):
        claim_id = "c-" + uuid.uuid4().hex[:12]
        row = conn.execute("SELECT 1 FROM claims WHERE claim_id = ?", (claim_id,)).fetchone()
        if row is None:
            return claim_id
    raise ApiError(500, "claim_id_exhausted", "认领号生成多次冲突，请重试")


def _claim_items(conn: sqlite3.Connection, claim_id: str) -> List[sqlite3.Row]:
    return conn.execute(
        "SELECT report_id, content_hash FROM claim_items WHERE claim_id = ? ORDER BY report_id",
        (claim_id,),
    ).fetchall()


@app.post("/api/claims", tags=["认领"], status_code=201,
          summary="整组认领：凭姓名 + 已定位报告号接手该报告当前所在的整组")
def create_claim(payload: ClaimCreate, conn: sqlite3.Connection = Depends(get_conn)):
    # BEGIN IMMEDIATE：从读快照到写入认领单都在同一个写事务里，
    # 与并发的上报/改表/交回互斥；任何一步失败整体回滚，不留部分占用。
    with transaction(conn, immediate=True):
        reports, _tables, grouping, fingerprint, active_claims = _load_snapshot(conn)

        report = next((r for r in reports if r["report_id"] == payload.report_id), None)
        if report is None:
            raise ApiError(
                404,
                "report_not_found",
                f"报告号 {payload.report_id} 不存在，无法定位要接手的组",
                {"report_id": payload.report_id},
            )

        group = next(
            (g for g in grouping["groups"]
             if any(r["report_id"] == payload.report_id for r in g["reports"])),
            None,
        )
        if group is None:
            # 报告存在但定位不全 → 不在任何组里，没有可接手的整组。
            unresolved = next(
                u for u in grouping["unresolved"] if u["report_id"] == payload.report_id
            )
            raise ConflictError(
                "report_unresolved",
                f"报告 {payload.report_id} 定位不全（{unresolved['reason']}），"
                "当前不在任何组中，无法整组认领；请先补交或更正装载表",
                {
                    "report_id": payload.report_id,
                    "reason": unresolved["reason"],
                    "missing_frames": unresolved["missing_frames"],
                },
            )

        member_ids = [r["report_id"] for r in group["reports"]]  # build_groups 已按报告号排序
        blocking = blocking_claims(member_ids, claims_by_report(active_claims))
        if blocking:
            raise ConflictError(
                "group_claim_conflict",
                f"报告 {payload.report_id} 当前所在组（{group['group_id']}）有 "
                f"{len(blocking)} 份未交回的认领，整组认领退回",
                {
                    "report_id": payload.report_id,
                    "group_id": group["group_id"],
                    "blocking_claim_ids": [b["claim_id"] for b in blocking],
                    "blocking_claims": blocking,
                },
            )

        # 冻结接手时的整组清单：后来入组的报告不自动加入，移组/重启后仍可查。
        content_hashes = {r["report_id"]: r["content_hash"] for r in reports}
        claim_id = _new_claim_id(conn)
        conn.execute(
            """
            INSERT INTO claims (claim_id, owner_name, anchor_report_id, group_id,
                                signature_string, state_fingerprint)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                claim_id,
                payload.owner_name,
                payload.report_id,
                group["group_id"],
                group["signature_string"],
                fingerprint,
            ),
        )
        for report_id in member_ids:
            conn.execute(
                "INSERT INTO claim_items (claim_id, report_id, content_hash) VALUES (?, ?, ?)",
                (claim_id, report_id, content_hashes[report_id]),
            )
        created_at = conn.execute(
            "SELECT created_at FROM claims WHERE claim_id = ?", (claim_id,)
        ).fetchone()["created_at"]

    return {
        "status": "claimed",
        "claim_id": claim_id,
        "owner_name": payload.owner_name,
        "anchor_report_id": payload.report_id,
        "group_id": group["group_id"],
        "signature_string": group["signature_string"],
        "report_count": len(member_ids),
        "report_ids": member_ids,
        "state_fingerprint": fingerprint,
        "created_at": created_at,
        "message": "已接手该报告当前所在的整组；凭认领号可随时查询负责人与这份冻结清单，"
                   "交回前同组报告不会被他人认领",
    }


@app.get("/api/claims", tags=["认领"], summary="列出认领单（可按 active/returned 过滤）")
def list_claims(
    status: Optional[str] = Query(None, pattern="^(active|returned)$",
                                  description="active=尚未交回；returned=已交回；缺省列出全部"),
    conn: sqlite3.Connection = Depends(get_conn),
) -> Dict[str, Any]:
    sql = """
        SELECT c.claim_id, c.owner_name, c.anchor_report_id, c.group_id,
               c.status, c.created_at, c.returned_at,
               (SELECT COUNT(*) FROM claim_items ci WHERE ci.claim_id = c.claim_id) AS item_count
        FROM claims c
    """
    params: list[Any] = []
    if status:
        sql += " WHERE c.status = ?"
        params.append(status)
    sql += " ORDER BY c.created_at DESC, c.claim_id"
    rows = conn.execute(sql, params).fetchall()
    claims = [dict(r) for r in rows]
    return {"count": len(claims), "claims": claims}


@app.get("/api/claims/{claim_id}", tags=["认领"],
         summary="凭认领号查询负责人与接手时冻结的清单（移组/重启后仍可查）")
def get_claim(claim_id: str, conn: sqlite3.Connection = Depends(get_conn)) -> Dict[str, Any]:
    # 只读快照事务：认领单、冻结清单与当前归组位置取自同一份已提交状态。
    with transaction(conn, immediate=False):
        row = conn.execute("SELECT * FROM claims WHERE claim_id = ?", (claim_id,)).fetchone()
        if row is None:
            raise ApiError(
                404,
                "claim_not_found",
                f"认领号 {claim_id} 不存在",
                {"claim_id": claim_id},
            )
        items = _claim_items(conn, claim_id)

        # 标注冻结清单里每份报告在当前状态下的位置（移组后可对比）。
        _reports, _tables, grouping, current_fingerprint, _ac = _load_snapshot(conn)
        current_group_of = {
            r["report_id"]: g["group_id"]
            for g in grouping["groups"]
            for r in g["reports"]
        }

    item_list = []
    for item in items:
        current_gid = current_group_of.get(item["report_id"])
        item_list.append(
            {
                "report_id": item["report_id"],
                "content_hash": item["content_hash"],
                "current_resolved": current_gid is not None,
                "current_group_id": current_gid,
                "in_anchor_group": current_gid == row["group_id"],
            }
        )

    return {
        "claim_id": row["claim_id"],
        "owner_name": row["owner_name"],
        "anchor_report_id": row["anchor_report_id"],
        "group_id": row["group_id"],
        "signature_string": row["signature_string"],
        "state_fingerprint": row["state_fingerprint"],
        "status": row["status"],
        "created_at": row["created_at"],
        "returned_at": row["returned_at"],
        "item_count": len(item_list),
        "items": item_list,
        "current_state_fingerprint": current_fingerprint,
        "message": "items 为接手时冻结的整组清单：报告移组或服务重启后仍原样可查，"
                   "后来入组的报告不在其中；current_group_id 标注各报告当前所在组",
    }


@app.post("/api/claims/{claim_id}/return", tags=["认领"],
          summary="凭认领号交回：只释放这份认领冻结的清单")
def return_claim(claim_id: str, conn: sqlite3.Connection = Depends(get_conn)):
    with transaction(conn, immediate=True):
        row = conn.execute("SELECT * FROM claims WHERE claim_id = ?", (claim_id,)).fetchone()
        if row is None:
            raise ApiError(
                404,
                "claim_not_found",
                f"认领号 {claim_id} 不存在",
                {"claim_id": claim_id},
            )
        released = [item["report_id"] for item in _claim_items(conn, claim_id)]

        if row["status"] == "returned":
            # 重复交回：幂等，状态不变。
            return JSONResponse(
                status_code=200,
                content={
                    "status": "already_returned",
                    "claim_id": claim_id,
                    "owner_name": row["owner_name"],
                    "returned_at": row["returned_at"],
                    "released_report_ids": released,
                    "message": "该认领此前已交回，重复交回按幂等处理，不重复释放",
                },
            )

        conn.execute(
            """
            UPDATE claims
               SET status = 'returned',
                   returned_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')
             WHERE claim_id = ?
            """,
            (claim_id,),
        )
        returned_at = conn.execute(
            "SELECT returned_at FROM claims WHERE claim_id = ?", (claim_id,)
        ).fetchone()["returned_at"]

    return {
        "status": "returned",
        "claim_id": claim_id,
        "owner_name": row["owner_name"],
        "returned_at": returned_at,
        "released_report_ids": released,
        "message": "认领已交回，仅释放本认领冻结的清单；同组此后可被他人认领",
    }


# ---------------------------------------------------------------------------
# 短路径别名（不写入 OpenAPI；/docs 中展示的规范路径仍是 /api 前缀版本）。
# 让只记得 /reports、/maps、/groups 的调用方或外部探针也能直接工作。
# ---------------------------------------------------------------------------
for _alias_path, _alias_endpoint, _alias_methods in (
    ("/reports", create_report, ("POST",)),
    ("/reports", list_reports, ("GET",)),
    ("/maps", create_map, ("POST",)),
    ("/maps", list_maps, ("GET",)),
    ("/maps/{process_start_id}", get_map, ("GET",)),
    ("/groups", get_groups, ("GET",)),
    ("/claims", create_claim, ("POST",)),
    ("/claims", list_claims, ("GET",)),
    ("/claims/{claim_id}", get_claim, ("GET",)),
    ("/claims/{claim_id}/return", return_claim, ("POST",)),
):
    app.add_api_route(
        _alias_path,
        _alias_endpoint,
        methods=list(_alias_methods),
        include_in_schema=False,
    )
