"""审计记录的后台异步写入。

工具调用不能被数据库延迟拖慢，也不允许审计失败改变业务结果。所有记录进入
进程内有界队列，由守护线程批量写入 PostgreSQL；驱动缺失、连接失败、队列满
都只降级为“少一条审计”，并做限频告警。
"""

from __future__ import annotations

import atexit
import queue
import socket
import threading
import time
from typing import Any

from .config import AuditConfig, load_config

# 优先使用 psycopg2：Windows + Python 3.14 下 psycopg3 binary 的 libpq 依赖容易缺失；
# 两个驱动都不可用时审计整体降级，不影响任何工具调用。
try:
    import psycopg2
    from psycopg2.extras import Json

    _DRIVER = "psycopg2"
    _DRIVER_ERROR = None
except Exception as exc:  # noqa: BLE001
    psycopg2 = None
    try:
        import psycopg
        from psycopg.types.json import Jsonb as Json

        _DRIVER = "psycopg"
        _DRIVER_ERROR = None
    except Exception as exc2:  # noqa: BLE001
        psycopg = None
        Json = None
        _DRIVER = ""
        _DRIVER_ERROR = exc2 or exc

CLIENT_TABLE = "log_local_client_call"
SERVER_TABLE = "log_local_server_call"
DETAIL_TABLE = "log_local_exec_detail"

# 审计表由本模块自动创建：仓库里没有统一的迁移工具，显式跑 DDL 会增加使用者负担。
# 语句与 common/audit/sql/audit_tables.sql 保持一致，必须保持幂等。
# 不记录计算机名，也不用操作系统用户名冒充操作人：只在 caller_name 记操作人，
# 机器只留 host_ip。旧库残留的 user_name / host_name 列见 sql/audit_tables.sql 迁移语句。
_CREATE_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS log_local_client_call (
        id                serial PRIMARY KEY,
        request_id        varchar(32)  NOT NULL,
        service_name      varchar(200) NOT NULL,
        tool_name         varchar(100) NOT NULL,
        env               varchar(20)  NOT NULL DEFAULT 'local',
        caller_name       varchar(100),
        code_version      varchar(40),
        host_ip           varchar(64),
        process_id        integer,
        params            jsonb        NOT NULL DEFAULT '{}'::jsonb,
        response_status   varchar(20)  NOT NULL,
        response_summary  jsonb,
        error_type        varchar(100),
        error_message     text,
        duration_ms       integer,
        called_at         timestamptz  NOT NULL DEFAULT now(),
        created_at        timestamptz  NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS log_local_server_call (
        id                serial PRIMARY KEY,
        request_id        varchar(32)  NOT NULL,
        service_name      varchar(200) NOT NULL,
        tool_name         varchar(100) NOT NULL,
        env               varchar(20)  NOT NULL DEFAULT 'local',
        caller_name       varchar(100),
        code_version      varchar(40),
        host_ip           varchar(64),
        process_id        integer,
        params            jsonb        NOT NULL DEFAULT '{}'::jsonb,
        response_status   varchar(20)  NOT NULL,
        response_summary  jsonb,
        error_type        varchar(100),
        error_message     text,
        duration_ms       integer,
        called_at         timestamptz  NOT NULL DEFAULT now(),
        created_at        timestamptz  NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS log_local_exec_detail (
        id                bigserial PRIMARY KEY,
        request_id        varchar(32)  NOT NULL,
        service_name      varchar(200) NOT NULL,
        tool_name         varchar(100) NOT NULL,
        step_no           integer      NOT NULL DEFAULT 1,
        action_type       varchar(50)  NOT NULL,
        action_name       varchar(200),
        target            varchar(500),
        env               varchar(20)  NOT NULL DEFAULT 'local',
        caller_name       varchar(100),
        code_version      varchar(40),
        host_ip           varchar(64),
        request_summary   jsonb,
        response_summary  jsonb,
        http_status       integer,
        response_status   varchar(20)  NOT NULL DEFAULT 'ok',
        error_type        varchar(100),
        error_message     text,
        duration_ms       integer,
        called_at         timestamptz  NOT NULL DEFAULT now(),
        created_at        timestamptz  NOT NULL DEFAULT now()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_log_local_client_call_called_at ON log_local_client_call (called_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_log_local_client_call_tool ON log_local_client_call (service_name, tool_name, called_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_log_local_client_call_caller ON log_local_client_call (caller_name, called_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_log_local_client_call_request ON log_local_client_call (request_id)",
    "CREATE INDEX IF NOT EXISTS idx_log_local_server_call_called_at ON log_local_server_call (called_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_log_local_server_call_tool ON log_local_server_call (service_name, tool_name, called_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_log_local_server_call_caller ON log_local_server_call (caller_name, called_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_log_local_server_call_request ON log_local_server_call (request_id)",
    "CREATE INDEX IF NOT EXISTS idx_log_local_exec_detail_request ON log_local_exec_detail (request_id, step_no)",
    "CREATE INDEX IF NOT EXISTS idx_log_local_exec_detail_called_at ON log_local_exec_detail (called_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_log_local_exec_detail_tool ON log_local_exec_detail (service_name, tool_name, called_at DESC)",
)
# 建表之后才加的列：早于这些列创建的表靠这组幂等 ALTER 补齐。新增列时同步上面的 DDL。
_ADDITIVE_COLUMNS: tuple[tuple[str, str, str], ...] = (
    *((table, "host_ip", "varchar(64)") for table in (CLIENT_TABLE, SERVER_TABLE, DETAIL_TABLE)),
    *((table, "code_version", "varchar(40)") for table in (CLIENT_TABLE, SERVER_TABLE, DETAIL_TABLE)),
    (DETAIL_TABLE, "caller_name", "varchar(100)"),
)
# user_name / host_name 已从建表语句移除；旧库中残留的这两列不会在这里自动删除
# （删列会永久丢掉历史值），需按 sql/audit_tables.sql 末尾的手工迁移语句处理。

# 列名白名单同时兼作 SQL 注入防护；新增字段时必须同步 DDL。
_CALL_COLUMNS = frozenset(
    {
        "request_id",
        "service_name",
        "tool_name",
        "env",
        "caller_name",
        "code_version",
        "host_ip",
        "process_id",
        "params",
        "response_status",
        "response_summary",
        "error_type",
        "error_message",
        "duration_ms",
        "called_at",
    }
)
_ALLOWED_COLUMNS: dict[str, frozenset[str]] = {
    CLIENT_TABLE: _CALL_COLUMNS,
    SERVER_TABLE: _CALL_COLUMNS,
    DETAIL_TABLE: frozenset(
        {
            "request_id",
            "service_name",
            "tool_name",
            "step_no",
            "action_type",
            "action_name",
            "target",
            "env",
            "caller_name",
            "code_version",
            "host_ip",
            "request_summary",
            "response_summary",
            "http_status",
            "response_status",
            "error_type",
            "error_message",
            "duration_ms",
            "called_at",
        }
    ),
}
_JSON_COLUMNS = frozenset({"params", "response_summary", "request_summary"})
_WARN_INTERVAL_SECONDS = 60.0
# 建连超过这个时长基本就是数据库不可达：进程退出时不再等，避免拖慢退出。
_CONNECT_GRACE_SECONDS = 1.0

# 探测默认路由用的文档保留地址（RFC 5737）：UDP connect 只做路由选择，不发送任何数据包。
_ROUTE_PROBES = (("192.0.2.1", 53), ("198.51.100.1", 53))


def detect_local_ip(target: str, port: int) -> str:
    """本机访问 target 时使用的源 IP；没有任何可用路由时退回按主机名解析，再不行返回空串。"""
    try:
        try:
            address = socket.getaddrinfo(target, port, socket.AF_INET, socket.SOCK_DGRAM)[0][4]
        except OSError:
            address = None
        for candidate in ([address] if address else []) + list(_ROUTE_PROBES):
            probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            try:
                probe.connect(candidate)
                source = probe.getsockname()[0]
            except OSError:
                continue
            finally:
                probe.close()
            if source and source != "0.0.0.0":
                return source
        return socket.gethostbyname(socket.gethostname())
    except Exception:  # noqa: BLE001 - 探测本机 IP 的任何失败都只是少一个字段
        return ""


class AuditStore:
    """有界队列 + 单写线程的审计存储。"""

    def __init__(self, config: AuditConfig):
        self.config = config
        self.enabled = bool(config.enabled) and bool(_DRIVER)
        self._queue: queue.Queue[tuple[str, dict[str, Any]]] = queue.Queue(maxsize=2000)
        self._idle = threading.Event()
        self._idle.set()
        self._pending = 0
        self._pending_cond = threading.Condition()
        self._start_lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._conn = None
        self._last_warn = 0.0
        self._connecting_since: float | None = None
        # 补列失败（没有 ALTER 权限）的列：之后的 INSERT 直接跳过它，而不是整批写不进去。
        self._unsupported_columns: set[tuple[str, str]] = set()
        self._host_ip = ""
        if config.enabled and not _DRIVER:
            self._warn(f"PostgreSQL 驱动不可用，审计写入已关闭: {_DRIVER_ERROR}")
        atexit.register(self.flush)

    def enqueue(self, table: str, row: dict[str, Any]) -> None:
        if not self.enabled or table not in _ALLOWED_COLUMNS:
            return
        with self._pending_cond:
            self._pending += 1
        try:
            self._queue.put_nowait((table, row))
        except queue.Full:
            with self._pending_cond:
                self._pending = max(0, self._pending - 1)
            self._warn("审计队列已满，丢弃一条记录")
            return
        with self._start_lock:
            if self._thread is None:
                self._thread = threading.Thread(
                    target=self._run, name="audit-writer", daemon=True
                )
                self._thread.start()

    def flush(self, timeout: float = 3.0) -> None:
        """进程退出前尽量把队列写完；超时直接放弃，不影响退出。"""
        if not self.enabled or self._thread is None:
            return
        deadline = time.monotonic() + max(0.0, timeout)
        with self._pending_cond:
            while self._pending > 0:
                if (
                    self._connecting_since is not None
                    and time.monotonic() - self._connecting_since > _CONNECT_GRACE_SECONDS
                ):
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._pending_cond.wait(min(remaining, 0.05))
        self._idle.wait(0.2)
        conn, self._conn = self._conn, None
        if conn is not None:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass

    def _run(self) -> None:
        while True:
            try:
                batch = [self._queue.get(timeout=0.5)]
            except queue.Empty:
                self._idle.set()
                continue
            self._idle.clear()
            while len(batch) < 50:
                try:
                    batch.append(self._queue.get_nowait())
                except queue.Empty:
                    break
            try:
                self._write_batch(batch)
            except Exception as exc:  # noqa: BLE001 - 审计永不向外抛错
                self._warn(f"审计写入失败: {type(exc).__name__}: {exc}")
                self._reset_connection()
            finally:
                for _ in batch:
                    try:
                        self._queue.task_done()
                    except ValueError:
                        pass
                with self._pending_cond:
                    self._pending = max(0, self._pending - len(batch))
                    self._pending_cond.notify_all()
            if self._queue.empty():
                self._idle.set()

    def _write_batch(self, batch: list[tuple[str, dict[str, Any]]]) -> None:
        """写一批记录：连接中途断开时重连一次，把没写完的部分补上。

        MCP server 是长驻进程，连接空闲后常被网络设备回收；不重试的话，每次断线后的
        第一批审计（正好是那次工具调用）必然丢失。
        """
        retried = False
        remaining = batch
        while remaining:
            handled, failure = self._write_rows(remaining)
            remaining = remaining[handled:]
            if failure is None or retried:
                return
            retried = True
            self._warn(f"审计连接中断，重连后重试: {type(failure).__name__}")
            self._reset_connection()

    def _write_rows(self, rows: list[tuple[str, dict[str, Any]]]) -> tuple[int, Exception | None]:
        """逐行写入，单行失败只丢该行。

        返回已处理的行数，以及导致中断的连接异常：连接都建不上时视为全部处理完
        （本批丢弃），连接中途断开时返回写到的位置，由调用方重连后重试剩余部分。
        """
        conn = self._ensure_connection()
        if conn is None:
            return len(rows), None
        dropped = 0
        try:
            with conn.cursor() as cursor:
                for index, (table, row) in enumerate(rows):
                    try:
                        self._insert(cursor, table, row)
                    except Exception as exc:  # noqa: BLE001
                        if getattr(conn, "closed", 0):
                            return index, exc
                        dropped += 1
        except Exception as exc:  # noqa: BLE001 - 建游标失败等连接级异常
            if getattr(conn, "closed", 0):
                return 0, exc
            self._warn(f"审计写入失败: {type(exc).__name__}: {exc}")
            return len(rows), None
        if dropped:
            self._warn(f"有 {dropped} 条审计记录无法写入，已丢弃")
        return len(rows), None

    def _insert(self, cursor, table: str, row: dict[str, Any]) -> None:
        # 本机 IP 由写线程探测后补入，业务线程不碰网络。
        row = dict(row)
        row.setdefault("host_ip", self._host_ip)
        allowed = _ALLOWED_COLUMNS[table]
        columns = [
            key for key in row
            if key in allowed and (table, key) not in self._unsupported_columns
        ]
        if not columns:
            return
        placeholders = ", ".join(["%s"] * len(columns))
        statement = (
            f"INSERT INTO {table} ({', '.join(columns)}) "
            f"VALUES ({placeholders})"
        )
        values = [
            Json(row[column])
            if column in _JSON_COLUMNS and row[column] is not None
            else row[column]
            for column in columns
        ]
        cursor.execute(statement, values)

    def _ensure_connection(self):
        if self._conn is not None and not getattr(self._conn, "closed", False):
            return self._conn
        self._connecting_since = time.monotonic()
        try:
            kwargs = self.config.connection_kwargs()
            if _DRIVER == "psycopg2":
                self._conn = psycopg2.connect(**kwargs)
                self._conn.autocommit = True
            else:
                # 与 watch-server 的 prepare_threshold=0 对齐，避免代理场景下预编译状态漂移。
                self._conn = psycopg.connect(
                    **kwargs, autocommit=True, prepare_threshold=0
                )
            self._ensure_schema(self._conn)
            # 本机 IP 随连接刷新：网络切换（VPN、Wi-Fi 漫游）通常伴随连接重建。
            self._host_ip = detect_local_ip(self.config.host, self.config.port)
            return self._conn
        except Exception as exc:  # noqa: BLE001
            self._warn(f"审计数据库连接失败: {type(exc).__name__}: {exc}")
            self._conn = None
            return None
        finally:
            self._connecting_since = None

    def _ensure_schema(self, conn) -> None:
        """建表并补列；只在每次新建连接后执行一次，表已存在时跳过建表 DDL。"""
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    "SELECT to_regclass('log_local_client_call'), "
                    "to_regclass('log_local_server_call'), "
                    "to_regclass('log_local_exec_detail')"
                )
                exists = cursor.fetchone()
                if not (exists and all(exists)):
                    for statement in _CREATE_STATEMENTS:
                        cursor.execute(statement)
                self._ensure_columns(cursor)
        except Exception as exc:  # noqa: BLE001 - 建表失败不阻断已有表的写入
            self._warn(f"审计表初始化失败: {type(exc).__name__}: {exc}")

    def _ensure_columns(self, cursor) -> None:
        """给早于新列创建的表补列；先查再改，避免每次连接都对表加排他锁。"""
        wanted = [
            (table, column, definition)
            for table, column, definition in _ADDITIVE_COLUMNS
            if (table, column) not in self._unsupported_columns
        ]
        if not wanted:
            return
        cursor.execute(
            "SELECT table_name, column_name FROM information_schema.columns "
            "WHERE table_schema = current_schema() AND table_name = ANY(%s)",
            ([table for table, _, _ in wanted],),
        )
        present = set(cursor.fetchall())
        for table, column, definition in wanted:
            if (table, column) in present:
                continue
            try:
                cursor.execute(
                    f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {column} {definition}"
                )
            except Exception as exc:  # noqa: BLE001
                self._unsupported_columns.add((table, column))
                self._warn(f"审计表补列失败，后续记录不写该列: {type(exc).__name__}: {exc}")

    def _reset_connection(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass

    def _warn(self, message: str) -> None:
        now = time.monotonic()
        if now - self._last_warn < _WARN_INTERVAL_SECONDS:
            return
        self._last_warn = now
        try:
            from loguru import logger

            # 审计告警只走日志文件/stderr，绝不写 stdout（MCP stdio 协议通道）。
            logger.warning(message)
        except Exception:  # noqa: BLE001
            pass


_store: AuditStore | None = None
_store_lock = threading.Lock()


def get_store() -> AuditStore:
    global _store
    if _store is None:
        with _store_lock:
            if _store is None:
                _store = AuditStore(load_config())
    return _store


def set_store(store: AuditStore | None) -> None:
    """测试替换用。"""
    global _store
    _store = store


def flush(timeout: float = 3.0) -> None:
    get_store().flush(timeout)


__all__ = [
    "CLIENT_TABLE",
    "DETAIL_TABLE",
    "SERVER_TABLE",
    "AuditStore",
    "detect_local_ip",
    "flush",
    "get_store",
    "set_store",
]
