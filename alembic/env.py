from logging.config import fileConfig

from sqlalchemy import engine_from_config, pool
from sqlalchemy.engine.url import URL

from alembic import context
from db.config import load_database_settings, resolve_environment
from db.models import db

# this is the Alembic Config object, which provides
# access to the values within the .ini file in use.
config = context.config

# Interpret the config file for Python logging.
# This line sets up loggers basically.
fileConfig(config.config_file_name)

# add your model's MetaData object here
# for 'autogenerate' support
# from myapp import mymodel
# target_metadata = mymodel.Base.metadata
target_metadata = db


exclude_tables = [name.strip() for name in config.get_section("alembic:exclude", {}).get("tables", "").split(",")]


db_settings = load_database_settings()


def _migration_database_url() -> str:
    return URL.create(
        drivername="postgresql+psycopg2",
        username=db_settings.user,
        password=db_settings.password,
        host=db_settings.host,
        port=db_settings.port,
        database=db_settings.database,
    ).render_as_string(hide_password=False)


def include_object(object, name, type_, reflected, compare_to):
    if type_ == "table" and name in exclude_tables:
        return False
    if hasattr(object, "schema") and object.schema != db_settings.schema:
        return False
    else:
        return True


# other values from the config, defined by the needs of env.py,
# can be acquired:
# my_important_option = config.get_main_option("my_important_option")
# ... etc.


def run_migrations_offline():
    """Run migrations in 'offline' mode.

    This configures the context with just a URL
    and not an Engine, though an Engine is acceptable
    here as well.  By skipping the Engine creation
    we don't even need a DBAPI to be available.

    Calls to context.execute() here emit the given string to the
    script output.

    """
    url = _migration_database_url()
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )

    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online():
    """Run migrations in 'online' mode.

    In this scenario we need to create an Engine
    and associate a connection with the context.

    """

    url = _migration_database_url()
    target_schema = db_settings.schema
    config_dict = {
        "sqlalchemy.url": url,
        "sqlalchemy.connect_args": {"options": f"-c search_path={target_schema},public"},
    }

    connectable = engine_from_config(config_dict, prefix="sqlalchemy.", poolclass=pool.NullPool)

    with connectable.connect() as connection:
        connection.dialect.default_schema_name = "public"
        context.configure(
            connection=connection,
            target_metadata=target_metadata,
            include_object=include_object,
            include_schemas=True,
            version_table_schema=target_schema,
            compare_type=True,
            compare_server_default=True,
        )
        with context.begin_transaction():
            if resolve_environment() == "test":
                context.execute(f"create schema if not exists {target_schema}")

            context.execute(f"SET search_path TO {target_schema},public")
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
