"""
Which database rule did a write break?

When PostgreSQL refuses an INSERT because of a UNIQUE index, SQLAlchemy
raises IntegrityError. To answer "email taken" vs "handle taken" we need the
NAME of the constraint. asyncpg puts it on its own exception
(UniqueViolationError.constraint_name), which SQLAlchemy keeps as the
`__cause__` of its wrapper. Our naming convention (app/models/base.py) makes
the names predictable: uq_users_email, uq_users_handle.
"""

from sqlalchemy.exc import IntegrityError


def violated_constraint(error: IntegrityError) -> str | None:
    """'uq_users_handle', or None when the driver didn't say."""
    driver_error = getattr(error.orig, "__cause__", None)
    return getattr(driver_error, "constraint_name", None)
