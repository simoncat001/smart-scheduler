"""Reserve an immutable identity before acquiring its row lock."""

from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert


def insert_once(session, table, values, *, conflict_columns):
    dialect = session.get_bind().dialect.name
    if dialect == "mysql":
        primary_key = next(iter(table.__table__.primary_key.columns))
        statement = mysql_insert(table).values(**values).on_duplicate_key_update(
            **{primary_key.name: primary_key})
    elif dialect in {"postgresql", "sqlite"}:
        insert = pg_insert if dialect == "postgresql" else sqlite_insert
        statement = insert(table).values(**values).on_conflict_do_nothing(index_elements=conflict_columns)
    else:
        raise ValueError("workflow persistence requires PostgreSQL, MySQL or isolated SQLite")
    session.execute(statement)
