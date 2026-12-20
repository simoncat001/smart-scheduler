import os
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, inspect, select
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError

from app.database import Database
from app.migrate_postgres import MigrationError, migrate
from app.models import Execution, Schedule
from app.workflows.models import MessageInbox
from test_workflow_api import waiting_uploads


@pytest.fixture
def target():
    url = os.getenv("SMART_SCHEDULER_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("requires dedicated PostgreSQL test URL")
    address = make_url(url)
    if address.drivername == "postgresql":
        address = address.set(drivername="postgresql+psycopg")
    engine = create_engine(address)
    schema = "test_migration_" + uuid4().hex
    with engine.begin() as db:
        db.exec_driver_sql(f"CREATE SCHEMA {schema}")
    try:
        yield address.update_query_dict({"options": f"-csearch_path={schema}"}).render_as_string(hide_password=False)
    finally:
        with engine.begin() as db:
            db.exec_driver_sql(f"DROP SCHEMA {schema} CASCADE")
        engine.dispose()


@pytest.fixture
def source(tmp_path):
    url = f"sqlite:///{tmp_path / 'source.db'}"
    database = Database(url)
    database.create_schema()
    with database.session_factory() as session:
        run, _ = waiting_uploads(session)
        run.note = "实验结果 with trailing space "
        session.add(MessageInbox(handler="import", message_id="锆/1 ", digest="a" * 64, status="applied", envelope_json='{"证据":1}'))
        session.commit()
    database.dispose()
    return url


def test_full_copy_and_repeat_verification(source, target):
    engine = create_engine(target)
    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE assistant_test_sentinel (v integer)")
        conn.exec_driver_sql("INSERT INTO assistant_test_sentinel VALUES (42)")
    pre = migrate(source, target)
    assert pre["status"] == "ready_to_copy" and pre["tables"]["executions"]["rows"] == 1
    assert not inspect(engine).has_table("executions")
    copied = migrate(source, target, apply=True, batch_size=2)
    assert copied["tables"] == pre["tables"] and copied["status"] == "copied_and_verified"
    assert migrate(source, target, apply=True)["status"] == "already_verified"
    with engine.begin() as db:
        assert db.scalar(select(MessageInbox.message_id).where(MessageInbox.handler == "import")) == "锆/1 "
        assert db.scalar(select(Execution.note)) == "实验结果 with trailing space "
        assert db.exec_driver_sql("SELECT v FROM assistant_test_sentinel").scalar() == 42
        db.execute(Schedule.__table__.update().values(name="deliberately different"))
    with pytest.raises(MigrationError, match="校验不一致"):
        migrate(source, target, apply=True)
    with engine.connect() as db:
        assert db.scalar(select(Schedule.name)) == "deliberately different"
    engine.dispose()


def test_failure_rolls_back_the_entire_target(source, target):
    sqlite = create_engine(source)
    with sqlite.begin() as db:
        db.execute(Execution.__table__.update().values(schedule_id="missing-parent"))
    sqlite.dispose()
    with pytest.raises(IntegrityError):
        migrate(source, target, apply=True)
    engine = create_engine(target)
    assert not inspect(engine).get_table_names()
    engine.dispose()


def test_integer_sequence_and_cyclic_foreign_keys(tmp_path, target, monkeypatch):
    from types import SimpleNamespace
    from sqlalchemy import Column, ForeignKey, Integer, MetaData, Table
    from app import migrate_postgres

    meta = MetaData()
    first = Table("schedules", meta, Column("id", Integer, primary_key=True),
                  Column("execution_id", ForeignKey("executions.id"), nullable=False))
    second = Table("executions", meta, Column("id", Integer, primary_key=True),
                   Column("schedule_id", ForeignKey("schedules.id"), nullable=False))
    url = f"sqlite:///{tmp_path / 'cycle.db'}"
    source_engine = create_engine(url)
    with source_engine.begin() as db:
        meta.create_all(db)
        db.execute(first.insert(), {"id": 7, "execution_id": 11})
        db.execute(second.insert(), {"id": 11, "schedule_id": 7})
        db.exec_driver_sql("CREATE TABLE unmapped_legacy (v INT)")
    source_engine.dispose()
    monkeypatch.setattr(migrate_postgres, "Base", SimpleNamespace(metadata=meta))
    result = migrate(url, target, apply=True)
    assert result["unmapped_source_tables"] == ["unmapped_legacy"]
    engine = create_engine(target)
    with engine.begin() as db:
        assert db.execute(first.insert().values(execution_id=11).returning(first.c.id)).scalar() == 8
        assert not db.exec_driver_sql("SELECT condeferrable FROM pg_constraint "
                                      "WHERE conrelid=to_regclass('schedules') AND contype='f'").scalar_one()
    engine.dispose()
