"""
Your watchlist (Phase 6A, login required: it lives under /v1/me).

    GET    /me/watchlist                     your coins, in your order
    PUT    /me/watchlist/{coinId}            star (201 new, 200 already starred)
    DELETE /me/watchlist/{coinId}            unstar (200 either way)
    POST   /me/watchlist/{coinId}/move       {"afterCoinId": "ethereum" | null}
    POST   /me/watchlist/import              the phone's local stars, once

Every answer is the whole list in order (app/services/watchlist_service.py
says why). PUT and DELETE are IDEMPOTENT, as HTTP says they must be: a
phone that retries after a timeout gets the same result, never a duplicate
or a 404. That's also why star is PUT /{coinId} and not POST: the coin id
names the thing being created.
"""

from typing import Annotated

from fastapi import APIRouter, Body, Path, Response, status

from app.api.deps import WatchlistServiceDep
from app.api.openapi_errors import errors
from app.models import WatchlistItem
from app.schemas import MoveRequest, StarRequest, WatchlistImportRequest, WatchlistImportResponse, WatchlistResponse
from app.services.watchlist_service import ImportItem

router = APIRouter(prefix="/me/watchlist", tags=["Watchlist"])

CoinId = Annotated[str, Path(min_length=1, max_length=64, description="A coin id, e.g. `bitcoin`.", examples=["bitcoin"])]


def watchlist_body(items: list[WatchlistItem]) -> WatchlistResponse:
    entries = []
    for item in items:
        entries.append({"coin_id": item.coin_id, "added_at": item.added_at})
    return WatchlistResponse(items=entries, count=len(entries))


@router.get("", response_model=WatchlistResponse)
async def read_watchlist(service: WatchlistServiceDep):
    return watchlist_body(await service.list())


@router.post("/import", response_model=WatchlistImportResponse)
async def import_watchlist(body: WatchlistImportRequest, service: WatchlistServiceDep):
    """
    At first sign-in the phone uploads its local stars, in its display order;
    they go after the coins already on the server. Safe to repeat: coins
    already starred keep their place (`alreadyThere`). Unknown ids and coins
    past the limit are listed in `skipped`, the rest are still imported.
    """
    wanted = []
    for entry in body.items:
        wanted.append(ImportItem(coin_id=entry.coin_id, added_at=entry.added_at))
    result = await service.import_items(wanted)
    skipped = []
    for coin_id, reason in result.skipped:
        skipped.append({"coin_id": coin_id, "reason": reason})
    listed = watchlist_body(result.items)
    return WatchlistImportResponse(
        items=listed.items, count=listed.count, imported=result.imported,
        already_there=result.already_there, skipped=skipped,
    )


@router.put(
    "/{coin_id}",
    response_model=WatchlistResponse,
    responses={201: {"model": WatchlistResponse, "description": "Newly starred."}, **errors(404)},
)
async def star_coin(
    coin_id: CoinId,
    response: Response,
    service: WatchlistServiceDep,
    body: Annotated[StarRequest | None, Body()] = None,
):
    """Star a coin. **201** when it's new, **200** when it was starred already (it keeps its place). **404** unknown coin, **422** `WATCHLIST_FULL`."""
    position = "BOTTOM"
    if body is not None:
        position = body.position
    items, created = await service.star(coin_id, position)
    if created:
        response.status_code = status.HTTP_201_CREATED
    return watchlist_body(items)


@router.delete("/{coin_id}", response_model=WatchlistResponse)
async def unstar_coin(coin_id: CoinId, service: WatchlistServiceDep):
    """Unstar a coin. **200** with the list, also when it wasn't starred (a retried DELETE must not fail)."""
    return watchlist_body(await service.unstar(coin_id))


@router.post("/{coin_id}/move", response_model=WatchlistResponse, responses=errors(404))
async def move_coin(coin_id: CoinId, body: MoveRequest, service: WatchlistServiceDep):
    """
    Put a starred coin right after another one: what the phone sees when the
    drag ends. `{"afterCoinId": null}` moves it to the top. **404** the coin
    isn't starred; **422** `NOT_IN_WATCHLIST` when `afterCoinId` isn't.
    """
    return watchlist_body(await service.move(coin_id, body.after_coin_id))
