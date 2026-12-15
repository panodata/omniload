import sqlalchemy

from omniload.target.cratedb.dialect import CrateDBDialect


def test_cratedb_dialect_defaults_to_autocommit():
    engine = sqlalchemy.create_engine("cratedb://crate@localhost:5432")
    try:
        assert isinstance(engine.dialect, CrateDBDialect)
        assert engine.dialect._on_connect_isolation_level == "AUTOCOMMIT"
    finally:
        engine.dispose()
