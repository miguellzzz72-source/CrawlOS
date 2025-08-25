import pytest
import sqlalchemy as sa

# Public API
from crawlos import CRAWLOS, CRAWLOSConfig
from crawlos._migration import crawlos_migrations, run_alembic_migrations

# Private API because this is a unit test
from crawlos._schemas.system_database import SystemSchema
from crawlos._sys_db import SystemDatabase


def test_systemdb_migration(crawlos: CRAWLOS) -> None:
    # Make sure all tables exist
    with crawlos._sys_db.engine.connect() as connection:
        sql = SystemSchema.workflow_status.select()
        result = connection.execute(sql)
        assert result.fetchall() == []

        sql = SystemSchema.operation_outputs.select()
        result = connection.execute(sql)
        assert result.fetchall() == []

        sql = SystemSchema.workflow_events.select()
        result = connection.execute(sql)
        assert result.fetchall() == []

        sql = SystemSchema.notifications.select()
        result = connection.execute(sql)
        assert result.fetchall() == []

        # Check crawlos_migrations table exists, has one row, and has the right version
        migrations_result = connection.execute(
            sa.text("SELECT version FROM crawlos.crawlos_migrations")
        )
        migrations_rows = migrations_result.fetchall()
        assert len(migrations_rows) == 1
        assert migrations_rows[0][0] == len(crawlos_migrations)


def test_alembic_migrations_compatibility(
    config: CRAWLOSConfig, postgres_db_engine: sa.Engine
) -> None:
    system_database_url = f"{config['database_url']}_crawlos_sys"
    sysdb_name = sa.make_url(system_database_url).database

    # Drop and recreate the system database
    with postgres_db_engine.connect() as connection:
        connection.execution_options(isolation_level="AUTOCOMMIT")
        connection.execute(sa.text(f'DROP DATABASE IF EXISTS "{sysdb_name}"'))
        connection.execute(sa.text(f'CREATE DATABASE "{sysdb_name}"'))

    sys_db = SystemDatabase(system_database_url=system_database_url, engine_kwargs={})
    # Run the deprecated Alembic migrations
    run_alembic_migrations(sys_db.engine)
    # Then, run the new migrations to verify they work from a system database
    # that started in Alembic.
    crawlos = CRAWLOS(config=config)
    CRAWLOS.launch()
    # Make sure all tables exist
    with crawlos._sys_db.engine.connect() as connection:
        sql = SystemSchema.workflow_status.select()
        result = connection.execute(sql)
        assert result.fetchall() == []

        sql = SystemSchema.operation_outputs.select()
        result = connection.execute(sql)
        assert result.fetchall() == []

        sql = SystemSchema.workflow_events.select()
        result = connection.execute(sql)
        assert result.fetchall() == []

        sql = SystemSchema.notifications.select()
        result = connection.execute(sql)
        assert result.fetchall() == []

        # Check crawlos_migrations table exists, has one row, and has the right version
        migrations_result = connection.execute(
            sa.text("SELECT version FROM crawlos.crawlos_migrations")
        )
        migrations_rows = migrations_result.fetchall()
        assert len(migrations_rows) == 1
        assert migrations_rows[0][0] == len(crawlos_migrations)

    assert CRAWLOS.list_workflows() == []


def test_custom_sysdb_name_migration(
    config: CRAWLOSConfig, postgres_db_engine: sa.Engine
) -> None:
    sysdb_name = "custom_sysdb_name"
    config["sys_db_name"] = sysdb_name

    # Clean up from previous runs
    with postgres_db_engine.connect() as connection:
        connection.execution_options(isolation_level="AUTOCOMMIT")
        connection.execute(sa.text(f"DROP DATABASE IF EXISTS {sysdb_name}"))

    # Test migrating up
    CRAWLOS.destroy()  # In case of other tests leaving it
    crawlos = CRAWLOS(config=config)
    CRAWLOS.launch()

    # Make sure all tables exist
    with crawlos._sys_db.engine.connect() as connection:
        sql = SystemSchema.workflow_status.select()
        result = connection.execute(sql)
        assert result.fetchall() == []

    CRAWLOS.destroy()


def test_reset(config: CRAWLOSConfig, postgres_db_engine: sa.Engine) -> None:
    CRAWLOS.destroy()
    crawlos = CRAWLOS(config=config)
    CRAWLOS.launch()

    # Make sure the system database exists
    with crawlos._sys_db.engine.connect() as c:
        sql = SystemSchema.workflow_status.select()
        result = c.execute(sql)
        assert result.fetchall() == []
    sysdb_name = crawlos._sys_db.engine.url.database

    CRAWLOS.destroy()
    crawlos = CRAWLOS(config=config)
    CRAWLOS.reset_system_database()

    with postgres_db_engine.connect() as c:
        c.execution_options(isolation_level="AUTOCOMMIT")
        count: int = c.execute(
            sa.text(f"SELECT COUNT(*) FROM pg_database WHERE datname = '{sysdb_name}'")
        ).scalar_one()
        assert count == 0

    CRAWLOS.launch()

    # Make sure the system database is recreated
    with crawlos._sys_db.engine.connect() as c:
        sql = SystemSchema.workflow_status.select()
        result = c.execute(sql)
        assert result.fetchall() == []

    # Verify that resetting after launch throws
    with pytest.raises(AssertionError):
        CRAWLOS.reset_system_database()
