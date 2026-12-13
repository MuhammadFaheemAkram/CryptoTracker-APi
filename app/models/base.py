"""
Shared building blocks for every database model (carried over from FlagKit).
"""

import uuid
from datetime import datetime

from sqlalchemy import DateTime, MetaData, Numeric, func
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

# Predictable constraint names (uq_users_email, fk_..., ck_...)
# make later migrations ("drop constraint X") easy. Without this, PostgreSQL invents names.
NAMING_CONVENTION = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_N_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


# EVERY MONEY COLUMN: NUMERIC(38, 18), exact (app/domain/money.py explains the
# 38 and the 18). asdecimal=True: SQLAlchemy hands back decimal.Decimal, never
# a float. One definition, so no column can be declared with a different scale.
Money = Numeric(38, 18, asdecimal=True)


class Base(DeclarativeBase):
    """Parent of all models. Alembic reads Base.metadata to generate migrations."""

    metadata = MetaData(naming_convention=NAMING_CONVENTION)


class UUIDPrimaryKeyMixin:
    """
    `id` holding a random UUID that the SERVER generates (accounts, tokens).

    Why UUIDs and not 1, 2, 3? Sequential ids leak business facts ("there are
    1,042 users") and invite guessing.

    COINS ARE DIFFERENT: their id is a readable, stable text key that the
    whole crypto world already uses ("bitcoin", CoinGecko's ids), and the
    apps have stored those ids since Phase 4 (stars, holdings). See
    app/models/coin.py.
    """

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)


class TimestampMixin:
    """
    created_at / updated_at, filled by PostgreSQL itself (TIMESTAMPTZ, UTC).

    eager_defaults=True: PostgreSQL computes updated_at during the UPDATE, and
    SQLAlchemy fetches it IN THE SAME STATEMENT (UPDATE ... RETURNING
    updated_at). Without it, reading `user.updated_at` after a commit would
    need a hidden SELECT, which async code can't run (MissingGreenlet).
    """

    __mapper_args__ = {"eager_defaults": True}

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )
