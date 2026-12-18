from alembic import context
from sqlalchemy import engine_from_config, pool
from app.models.base import Base
from app.models import entities

config = context.config
target_metadata = Base.metadata


def run_migrations_offline():
    context.configure(
        url=config.get_main_option("sqlalchemy.url"),
        target_metadata=target_metadata,
        literal_binds=True,
    )
    context.run_migrations()


def run_migrations_online():
    c = engine_from_config(
        config.get_section(config.config_ini_section), prefix="sqlalchemy.", poolclass=pool.NullPool
    )
    with c.connect() as conn:
        context.configure(connection=conn, target_metadata=target_metadata)
        context.run_migrations()


run_migrations_offline() if context.is_offline_mode() else run_migrations_online()
