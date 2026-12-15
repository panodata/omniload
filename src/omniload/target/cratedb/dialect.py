from sqlalchemy_postgresql_relaxed.psycopg import PGDialect_psycopg_relaxed


class CrateDBDialect(PGDialect_psycopg_relaxed):
    """SQLAlchemy dialect for CrateDB over its PostgreSQL wire protocol.

    CrateDB does not support transaction control and rejects ``ROLLBACK``.
    Select SQLAlchemy's ``AUTOCOMMIT`` isolation level by default, so engines
    created from ``cratedb://`` URLs do not require per-call options.
    """

    def __init__(self, **kwargs):
        kwargs.setdefault("isolation_level", "AUTOCOMMIT")
        super().__init__(**kwargs)


dialect = CrateDBDialect
