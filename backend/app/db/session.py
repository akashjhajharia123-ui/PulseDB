"""Database engine, session factory and a dialect-aware INSERT ... ON CONFLICT helper.

Production runs on PostgreSQL; unit tests run on SQLite. Both support ON CONFLICT, but
SQLAlchemy exposes it through dialect-specific insert() constructs.
"""

from typing import Any

from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import settings

engine = create_async_engine(settings.database_url, pool_pre_ping=True)
Session = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)


def upsert(session: AsyncSession, table: Any) -> Any:
    """Return an insert() for `table` that supports .on_conflict_do_nothing()/do_update()."""
    dialect = session.bind.dialect.name if session.bind else engine.dialect.name
    if dialect == "postgresql":
        return postgresql.insert(table)
    if dialect == "sqlite":
        return sqlite.insert(table)
    raise RuntimeError(f"unsupported database dialect: {dialect}")
