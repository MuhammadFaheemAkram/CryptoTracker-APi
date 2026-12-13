"""
The starting market and a demo account, for trying the API, Swagger and
(from 7A) the apps.

    python -m scripts.seed_demo_data

Creates, if missing (running it again changes nothing):

  1. THE MARKET: the apps' 32 coins with their opening prices
     (app/services/market_seed.py). Needed by every environment, demo or not,
     until Phase 3's catalogue refresher takes over.
  2. ONE DEMO ACCOUNT: demo@cryptotracker.app, "Demo Trader", with the
     password DEMO_USER_PASSWORD from .env (skipped, with a note, when it
     isn't set). From Phase 6 it gets a sample watchlist and portfolio.
"""

import asyncio
import sys

from sqlalchemy import select

from app.core.config import settings
from app.core.database import SessionLocal, engine
from app.core.security import hash_password
from app.models import Coin, User
from app.services.market_seed import seed_market

DEMO_EMAIL = "demo@cryptotracker.app"
DEMO_NAME = "Demo Trader"


async def seed_demo_user(session) -> bool:
    """True when the account was created now."""
    existing = await session.scalar(select(User).where(User.email == DEMO_EMAIL))
    if existing is not None:
        return False
    hashed = await hash_password(settings.demo_user_password)
    session.add(User(email=DEMO_EMAIL, name=DEMO_NAME, hashed_password=hashed))
    await session.commit()
    return True


async def main() -> int:
    async with SessionLocal() as session:
        new_coins = await seed_market(session)
        total = len((await session.scalars(select(Coin.id))).all())
        print(f"Market: {new_coins} new coins ({total} in the catalogue).")

        if settings.demo_user_password is None:
            print("Demo account: skipped (set DEMO_USER_PASSWORD in .env to create it).")
        elif await seed_demo_user(session):
            print(f"Demo account: created {DEMO_EMAIL} (password: DEMO_USER_PASSWORD from .env).")
        else:
            print(f"Demo account: {DEMO_EMAIL} already exists.")
    await engine.dispose()
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
