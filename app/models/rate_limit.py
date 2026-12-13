"""
The `rate_limit_counters` table (carried over from FlagKit; Evently Phase 7 first wrote it):
how many requests a "key" made in the current time window.

    key                         window_start           count
    login:ip:127.0.0.1          2026-12-01 10:15:00    7
    login:email:ali@x.com       2026-12-01 10:15:00    3

In PostgreSQL (not a Python dict) so every Uvicorn worker process shares it.

UNLOGGED: PostgreSQL skips the write-ahead log for this table: faster writes,
and after a crash the table is EMPTY. Right for counters that only matter
for a minute.
"""

from datetime import datetime

from sqlalchemy import DateTime, Integer, String
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class RateLimitCounter(Base):
    __tablename__ = "rate_limit_counters"
    __table_args__ = {"prefixes": ["UNLOGGED"]}

    key: Mapped[str] = mapped_column(String(200), primary_key=True)
    window_start: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)
    count: Mapped[int] = mapped_column(Integer, default=0)
