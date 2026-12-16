"""
Your portfolio (Phase 6B, login required).

    GET    /me/portfolio?currency=                    positions, cost basis, P/L (default: your settings' currency)
    GET    /me/portfolio/history?range=&currency=     the value over time
    GET    /me/portfolio/transactions?coinId=&limit=&cursor=   the ledger, newest first
    POST   /me/portfolio/transactions                 201 created · 200 the same one again (a retry)
    GET    /me/portfolio/transactions/{id}
    PATCH  /me/portfolio/transactions/{id}            only what changed
    DELETE /me/portfolio/transactions/{id}            204, also when already deleted
    POST   /me/portfolio/import                       the phone's holdings, once, at first sign-in

Any write that would make a coin's balance negative at ANY moment is
409 INSUFFICIENT_BALANCE (app/domain/ledger.py says why "at any moment").
"""

import base64
import binascii
import uuid
from datetime import datetime
from decimal import Decimal, localcontext
from typing import Annotated, Literal

from fastapi import APIRouter, Path, Query, Response, status

from app.api.deps import PortfolioHistoryServiceDep, PortfolioServiceDep, SettingsServiceDep
from app.api.openapi_errors import errors
from app.core.exceptions import BusinessRuleError
from app.domain.ledger import ZERO, money, percent
from app.domain.money import MONEY_CONTEXT
from app.schemas.account import CoinIdText, CurrencyCode
from app.schemas.portfolio import (
    DEFAULT_PAGE_SIZE,
    MAX_PAGE_SIZE,
    PortfolioHistoryResponse,
    PortfolioImportRequest,
    PortfolioImportResponse,
    PortfolioResponse,
    TransactionCreate,
    TransactionPageResponse,
    TransactionResponse,
    TransactionUpdate,
)
from app.services.portfolio_service import HoldingImport, PortfolioReport, TransactionData

router = APIRouter(prefix="/me/portfolio", tags=["Portfolio"])

TransactionId = Annotated[uuid.UUID, Path(description="The transaction's id (made on the phone).")]
HUNDRED = Decimal(100)


# ------------------------------------------------------------------ positions


@router.get("", response_model=PortfolioResponse, responses=errors(422))
async def read_portfolio(
    service: PortfolioServiceDep,
    settings_service: SettingsServiceDep,
    currency: Annotated[CurrencyCode | None, Query(description="Default: the currency in your settings.")] = None,
):
    """
    Every coin you have transactions for, valued now. Costs use each
    transaction's own day's rate; values use today's. Closed positions
    (all sold) are listed last, with their realized profit.
    """
    if currency is None:
        currency = (await settings_service.read()).currency
    return portfolio_body(await service.report(currency))


@router.get("/history", response_model=PortfolioHistoryResponse, responses=errors(422))
async def portfolio_history(
    service: PortfolioHistoryServiceDep,
    settings_service: SettingsServiceDep,
    range_name: Annotated[Literal["1D", "7D", "1M", "1Y", "ALL"], Query(alias="range")] = "1M",
    currency: Annotated[CurrencyCode | None, Query()] = None,
):
    """
    Your portfolio's value at the end of every closed bucket of the range
    (the coin charts' buckets). The phone appends the live value from
    GET /me/portfolio as the last point.
    """
    if currency is None:
        currency = (await settings_service.read()).currency
    body, _ = await service.history(range_name, currency)
    return Response(content=body, media_type="application/json")


# ------------------------------------------------------------------ the ledger


@router.get("/transactions", response_model=TransactionPageResponse, responses=errors(422))
async def list_transactions(
    service: PortfolioServiceDep,
    coin_id: Annotated[CoinIdText | None, Query(alias="coinId")] = None,
    limit: Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)] = DEFAULT_PAGE_SIZE,
    cursor: Annotated[str | None, Query(max_length=200)] = None,
):
    after = None
    if cursor is not None:
        after = decode_cursor(cursor)
    rows, next_after = await service.transactions(coin_id, limit, after)
    next_cursor = None
    if next_after is not None:
        next_cursor = encode_cursor(next_after)
    return TransactionPageResponse(items=rows, next_cursor=next_cursor)


@router.post(
    "/transactions",
    response_model=TransactionResponse,
    status_code=status.HTTP_201_CREATED,
    responses={200: {"model": TransactionResponse, "description": "The same transaction, sent again: nothing new."},
               **errors(404, 409)},
)
async def create_transaction(body: TransactionCreate, response: Response, service: PortfolioServiceDep):
    """
    **201** created. **200** the same id with the same content again (a
    retry): nothing new is stored. **409** `TRANSACTION_ID_TAKEN` (the id
    names a different transaction), `INSUFFICIENT_BALANCE`. **422**
    `FX_RATE_UNAVAILABLE`, `PORTFOLIO_FULL`.
    """
    data = TransactionData(
        coin_id=body.coin_id, type=body.type, amount=body.amount, price=body.price, fee=body.fee,
        currency=body.currency, executed_at=body.executed_at, note=body.note,
    )
    transaction, created = await service.create(body.id, data)
    if not created:
        response.status_code = status.HTTP_200_OK
    return transaction


@router.get("/transactions/{transaction_id}", response_model=TransactionResponse, responses=errors(404))
async def read_transaction(transaction_id: TransactionId, service: PortfolioServiceDep):
    return await service.get(transaction_id)


@router.patch("/transactions/{transaction_id}", response_model=TransactionResponse, responses=errors(404, 409))
async def update_transaction(transaction_id: TransactionId, body: TransactionUpdate, service: PortfolioServiceDep):
    """Only the fields sent change. A change of currency or time takes that day's rate."""
    changes = body.model_dump(exclude_unset=True)
    return await service.update(transaction_id, changes)


@router.delete(
    "/transactions/{transaction_id}", status_code=status.HTTP_204_NO_CONTENT, responses=errors(404, 409)
)
async def delete_transaction(transaction_id: TransactionId, service: PortfolioServiceDep):
    """**204**, also when it was deleted already. **409** `INSUFFICIENT_BALANCE`: a later sale needed these coins."""
    await service.delete(transaction_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.post("/import", response_model=PortfolioImportResponse)
async def import_holdings(body: PortfolioImportRequest, service: PortfolioServiceDep):
    """
    At first sign-in the phone uploads its holdings; each becomes a BUY with
    the phone's id. Safe to repeat (`alreadyThere`). Problems skip one
    holding (`skipped`, with the reason), never the whole import.
    """
    items = []
    for entry in body.items:
        items.append(HoldingImport(
            id=entry.id, coin_id=entry.coin_id, amount=entry.amount, buy_price=entry.buy_price,
            currency=entry.currency, added_at=entry.added_at,
        ))
    result = await service.import_holdings(items)
    skipped = []
    for item_id, reason in result.skipped:
        skipped.append({"id": item_id, "reason": reason})
    return PortfolioImportResponse(imported=result.imported, already_there=result.already_there, skipped=skipped)


# ------------------------------------------------------------------ helpers


def encode_cursor(after: tuple[datetime, uuid.UUID]) -> str:
    """An opaque cursor: the phone passes it back, never builds or reads it."""
    raw = f"{after[0].isoformat()}|{after[1]}".encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[datetime, uuid.UUID]:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        moment, transaction_id = base64.urlsafe_b64decode(padded).decode().split("|")
        at = datetime.fromisoformat(moment)
        if at.tzinfo is None:
            raise ValueError("naive")
        return at, uuid.UUID(transaction_id)
    except (ValueError, binascii.Error, UnicodeDecodeError):
        raise BusinessRuleError("That cursor isn't one this API gave out.") from None


def portfolio_body(report: PortfolioReport) -> dict:
    """The report, totalled and rounded for the wire (money to 18 places, percentages to 2)."""
    with localcontext(MONEY_CONTEXT):
        total_value = ZERO
        total_cost = ZERO
        priced_cost = ZERO
        unrealized = ZERO
        realized = ZERO
        value_24h_ago = ZERO
        has_24h = False
        complete = True
        for item in report.positions:
            realized = realized + item.position.realized
            total_cost = total_cost + item.position.cost_basis
            if item.position.amount == 0:
                continue
            if item.value.value is None:
                complete = False
                continue
            total_value = total_value + item.value.value
            priced_cost = priced_cost + item.position.cost_basis
            unrealized = unrealized + item.value.unrealized
            if item.value.value_24h_ago is not None:
                value_24h_ago = value_24h_ago + item.value.value_24h_ago
                has_24h = True
        positions = []
        for item in report.positions:
            position = item.position
            figures = item.value
            allocation = None
            if figures.value is not None and position.amount > 0 and total_value > 0:
                allocation = float(percent(figures.value / total_value * HUNDRED))
            positions.append({
                "coin_id": position.coin_id,
                "amount": position.amount,
                "average_cost": optional(money, position.average_cost),
                "cost_basis": money(position.cost_basis),
                "realized_pnl": money(position.realized),
                "price": optional(money, figures.price),
                "price_stale": None if item.quote is None else item.quote["stale"],
                "value": optional(money, figures.value),
                "unrealized_pnl": optional(money, figures.unrealized),
                "unrealized_pnl_pct": optional(percent_number, figures.unrealized_pct),
                "allocation_pct": allocation,
                "change_24h_pct": None if item.quote is None else item.quote.get("change24hPct"),
                "transactions": position.transactions,
            })
        unrealized_pct = None
        if priced_cost > 0:
            unrealized_pct = percent_number(unrealized / priced_cost * HUNDRED)
        change = None
        change_pct = None
        if has_24h:
            change = money(total_value - value_24h_ago)
            if value_24h_ago > 0:
                change_pct = percent_number((total_value - value_24h_ago) / value_24h_ago * HUNDRED)
        return {
            "currency": report.currency,
            "rate": report.rate,
            "rate_date": report.rate_date,
            "value": money(total_value),
            "cost_basis": money(total_cost),
            "unrealized_pnl": money(unrealized),
            "unrealized_pnl_pct": unrealized_pct,
            "realized_pnl": money(realized),
            "total_pnl": money(realized + unrealized),
            "change_24h": change,
            "change_24h_pct": change_pct,
            "complete": complete,
            "positions": positions,
            "as_of": report.as_of,
        }


def percent_number(value: Decimal) -> float:
    """A percentage for display: 2 decimals, as a JSON number (the market's change24hPct is one too)."""
    return float(percent(value))


def optional(rounding, value: Decimal | None):
    if value is None:
        return None
    return rounding(value)
