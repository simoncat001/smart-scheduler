"""Verify and copy the scheduler's mapped tables into an empty PostgreSQL target."""
from __future__ import annotations

import argparse
import base64
from datetime import date, datetime, time, timezone
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import sys
from uuid import UUID

from sqlalchemy import Integer, create_engine, func, inspect, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.sql.ddl import sort_tables_and_constraints

from app.database import Base
from app import models as _models
from app.workflows import models as _workflow_models


class MigrationError(RuntimeError):
    """An operator-readable message that does not include connection strings or row data."""


def _json_scalar(value):
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc)
        return value.isoformat(timespec="microseconds")
    if isinstance(value, (date, time)):
        return value.isoformat()
    if isinstance(value, (bytes, memoryview, bytearray)):
        return {"binary": base64.b64encode(value).decode("ascii")}
    if isinstance(value, (Decimal, UUID)):
        return str(value)
    raise MigrationError("数据包含不支持的列类型")


def _scan(connection, table, *, destination=None, batch_size):
    # Modulo addition of independent SHA-256 row hashes is invariant to database
    # collation and traversal order. Include the complete PK and every column.
    total = count = 0
    stmt = select(table).execution_options(yield_per=batch_size)
    with connection.execute(stmt) as result:
        for chunk in result.mappings().partitions(batch_size):
            for row in chunk:
                data = json.dumps(list(row.values()), sort_keys=True, separators=(",", ":"),
                                  ensure_ascii=False, default=_json_scalar).encode("utf-8")
                total = (total + int.from_bytes(hashlib.sha256(data).digest(), "big")) % (1 << 256)
            count += len(chunk)
            if destination is not None:
                destination.execute(table.insert(), [dict(row) for row in chunk])
    return {"rows": count, "content_digest": format(total, "064x")}


def _check_tables(conn, ordered, *, source):
    schema = inspect(conn)
    present = set(schema.get_table_names())
    if source and not {"schedules", "executions"}.issubset(present):
        raise MigrationError("源库缺少调度和执行表，请核对来源")
    for table in ordered:
        if table.name not in present:
            continue
        actual = {item["name"] for item in schema.get_columns(table.name)}
        if actual != set(table.columns.keys()):
            raise MigrationError(f"{'源' if source else '目标'}表 {table.name} 的列与当前版本不一致，已停止")
    return present


def _source_snapshot(conn):
    if conn.dialect.name == "mysql":
        conn.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        conn.exec_driver_sql("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
    else:
        conn.exec_driver_sql("PRAGMA query_only=ON")
        conn.exec_driver_sql("BEGIN")


def _quote(conn, ident):
    return conn.dialect.identifier_preparer.quote_identifier(ident)


def _constraint_plan(conn, deferred):
    """Temporarily defer real cyclic FKs; restore their original modes before commit."""
    modes = []
    for table in deferred:
        constraints = conn.execute(text("""
            SELECT conname, condeferrable, condeferred
            FROM pg_constraint WHERE conrelid=to_regclass(:relation) AND contype='f'
        """), {"relation": _quote(conn, table.name)})
        for name, deferrable, initially_deferred in constraints:
            clause = f"ALTER TABLE {_quote(conn, table.name)} ALTER CONSTRAINT {_quote(conn, name)} "
            restore = ("DEFERRABLE INITIALLY DEFERRED" if initially_deferred else
                       "DEFERRABLE INITIALLY IMMEDIATE" if deferrable else "NOT DEFERRABLE")
            modes.append((clause, restore))
    for clause, _ in modes:
        conn.exec_driver_sql(clause + "DEFERRABLE INITIALLY DEFERRED")
    if modes:
        conn.exec_driver_sql("SET CONSTRAINTS ALL DEFERRED")
    return modes


def _restart_sequences(conn, tables):
    for table in tables:
        for column in table.primary_key:
            if not isinstance(column.type, Integer):
                continue
            sequence = conn.execute(text("""
                SELECT n.nspname, c.relname FROM pg_class AS c
                JOIN pg_namespace AS n ON n.oid=c.relnamespace
                WHERE c.oid=pg_get_serial_sequence(:relation, :column)::regclass
            """), {"relation": _quote(conn, table.name), "column": column.name}).one_or_none()
            if sequence:
                high = conn.scalar(select(func.max(column)))
                if high is not None:
                    name = ".".join(_quote(conn, part) for part in sequence)
                    conn.exec_driver_sql(f"ALTER SEQUENCE {name} RESTART WITH {max(1, int(high) + 1)}")


def migrate(source_url, target_url, *, apply=False, batch_size=500):
    if not 1 <= batch_size <= 10000:
        raise MigrationError("每批行数须为 1 至 10000")
    src, dest = make_url(source_url), make_url(target_url)
    if dest.drivername in {"postgresql", "postgres"}:
        dest = dest.set(drivername="postgresql+psycopg")
    if dest.drivername != "postgresql+psycopg" or src.get_backend_name() not in {"mysql", "sqlite"}:
        raise MigrationError("迁移需要 MySQL 或 SQLite 源以及 PostgreSQL 目标")
    if src.get_backend_name() == "sqlite" and not (src.database and Path(src.database).is_file()):
        raise MigrationError("SQLite 源文件不存在")
    if src.get_backend_name() == "mysql" and "charset" not in src.query:
        src = src.update_query_dict({"charset": "utf8mb4"})

    source = create_engine(src, hide_parameters=True)
    target = create_engine(dest, hide_parameters=True)
    plan = list(sort_tables_and_constraints(Base.metadata.tables.values()))
    tables = [table for table, _ in plan if table is not None]
    cyclic = {fk.table for table, constraints in plan if table is None for fk in constraints}
    cyclic.update(table for table in tables if any(fk.column.table is table for fk in table.foreign_keys))
    empty = {"rows": 0, "content_digest": "0" * 64}

    try:
        with source.connect() as reader, target.begin() as writer:
            _source_snapshot(reader)
            existing_source = _check_tables(reader, tables, source=True)
            if apply:
                writer.exec_driver_sql("SELECT pg_advisory_xact_lock(82931521736)")
            else:
                writer.exec_driver_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            existing_target = _check_tables(writer, tables, source=False)
            if apply:
                Base.metadata.create_all(writer)
                quoted = ", ".join(_quote(writer, t.name) for t in tables)
                writer.exec_driver_sql(f"LOCK TABLE {quoted} IN SHARE ROW EXCLUSIVE MODE")
            nonempty = any(
                writer.execute(select(table.primary_key.columns.values()[0]).limit(1)).first() is not None
                for table in tables if table.name in existing_target
            )
            missing_target = {t.name for t in tables} - existing_target
            if nonempty and missing_target:
                raise MigrationError("目标库含业务数据且表结构不完整，已停止")
            copy = apply and not nonempty
            delayed = _constraint_plan(writer, cyclic) if copy else []
            signatures = {}
            for table in tables:
                signatures[table.name] = _scan(reader, table, destination=writer if copy else None, batch_size=batch_size
                                                ) if table.name in existing_source else empty.copy()
            if delayed:
                writer.exec_driver_sql("SET CONSTRAINTS ALL IMMEDIATE")
                for clause, mode in delayed:
                    writer.exec_driver_sql(clause + mode)
            if copy or nonempty:
                for table in tables:
                    actual = _scan(writer, table, batch_size=batch_size) if apply or table.name in existing_target else empty
                    if signatures[table.name] != actual:
                        raise MigrationError(f"表 {table.name} 内容校验不一致，目标已有数据或复制未通过校验，已停止")
            if copy:
                _restart_sequences(writer, tables)
            return {"status": "copied_and_verified" if copy else "already_verified" if nonempty else "ready_to_copy",
                    "tables": signatures, "absent_source_tables": sorted({t.name for t in tables} - existing_source),
                    "unmapped_source_tables": sorted(existing_source - {t.name for t in tables})}
    finally:
        source.dispose()
        target.dispose()


def main():
    parser = argparse.ArgumentParser(description="调度业务数据迁移到 PostgreSQL。默认只读预检。")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true", help="向空目标复制，并逐表验证后提交")
    mode.add_argument("--dry-run", action="store_true", help="只读检查（默认）")
    parser.add_argument("--source-env", help="源连接所在环境变量，默认 SMART_CHEDULER_MIGRATION_SOURCE_URL 或当前配置的原业务库")
    parser.add_argument("--target-env", help="目标连接所在环境变量，默认 SMART_CHEDULER_MIGRATION_TARGET_URL 或配置页的 PostgreSQL")
    parser.add_argument("--batch-size", type=int, default=500)
    args = parser.parse_args()
    try:
        from app.config import get_settings
        from app.workflows.assistant_settings import effective_assistant_settings

        settings = get_settings(use_configured_postgres=False)
        source = os.getenv(args.source_env) if args.source_env else (
            os.getenv("SMART_CHEDULER_MIGRATION_SOURCE_URL") or settings.database_url)
        target = os.getenv(args.target_env) if args.target_env else (
            os.getenv("SMART_CHEDULER_MIGRATION_TARGET_URL") or effective_assistant_settings(settings).database_url)
        if not source or not target:
            raise MigrationError("请通过环境变量或配置页指定源、目标数据库")
        report = migrate(source, target, apply=args.apply, batch_size=args.batch_size)
    except MigrationError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    except (SQLAlchemyError, ValueError, OSError, RuntimeError, ImportError):
        print("数据库或配置操作失败，请检查连接、权限、表结构和驱动；未提交本次迁移。", file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
