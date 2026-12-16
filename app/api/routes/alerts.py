"""
Your price alerts and notifications (Phase 7A, login required).

    GET    /me/alerts                       all of them, newest first (at most 50)
    POST   /me/alerts                       201 created · 200 the same one again (a retry)
    GET    /me/alerts/{id}
    PATCH  /me/alerts/{id}                  only what changed; a new target or ACTIVE arms it again
    DELETE /me/alerts/{id}                  204, whether or not it existed
    GET    /me/notifications?limit=&cursor= what your alerts said, newest first, + the unread count
    POST   /me/notifications/{id}/read
    POST   /me/notifications/read-all

The ingester watches every ACTIVE alert and fires it within a second of a
change here (app/ingester/alerts.py). Phase 7B pushes each notification to
your phones and sends it on the open WebSocket.
"""

import uuid
from typing import Annotated

from fastapi import APIRouter, Path, Query, Response, status

from app.api.cursors import decode_cursor, encode_cursor
from app.api.deps import AlertServiceDep, NotificationServiceDep
from app.api.openapi_errors import errors
from app.core.config import settings
from app.models.alert import PRICE_KINDS, PriceAlert
from app.schemas.alerts import (
    DEFAULT_NOTIFICATION_PAGE,
    MAX_NOTIFICATION_PAGE,
    AlertCreate,
    AlertListResponse,
    AlertResponse,
    AlertUpdate,
    NotificationPageResponse,
    NotificationResponse,
    ReadAllResponse,
    percent_value,
)
from app.schemas.common import sent_fields
from app.services.alert_service import AlertData

router = APIRouter(prefix="/me", tags=["Alerts"])

AlertId = Annotated[uuid.UUID, Path(description="The alert's id (made on the phone).")]


def alert_body(alert: PriceAlert) -> AlertResponse:
    is_price = alert.kind in PRICE_KINDS
    last_price = None
    last_pct = None
    if alert.last_triggered_value is not None:
        if is_price:
            last_price = alert.last_triggered_value
        else:
            last_pct = float(alert.last_triggered_value)
    percent = None
    if alert.target_pct is not None:
        percent = float(alert.target_pct)
    return AlertResponse(
        id=alert.id,
        coin_id=alert.coin_id,
        kind=alert.kind,
        price=alert.target_price,
        currency=alert.currency,
        percent=percent,
        repeat=alert.repeat,
        status=alert.status,
        armed=alert.armed,
        trigger_count=alert.trigger_count,
        last_triggered_at=alert.last_triggered_at,
        last_triggered_price=last_price,
        last_triggered_pct=last_pct,
        created_at=alert.created_at,
        updated_at=alert.updated_at,
    )


# ------------------------------------------------------------------ alerts


@router.get("/alerts", response_model=AlertListResponse)
async def list_alerts(service: AlertServiceDep):
    alerts = []
    for alert in await service.list():
        alerts.append(alert_body(alert))
    return AlertListResponse(alerts=alerts, limit=settings.alerts_max_per_user)


@router.post(
    "/alerts",
    response_model=AlertResponse,
    status_code=status.HTTP_201_CREATED,
    responses={200: {"model": AlertResponse, "description": "The same alert, sent again: nothing new."}, **errors(409)},
)
async def create_alert(body: AlertCreate, response: Response, service: AlertServiceDep):
    data = AlertData(
        coin_id=body.coin_id,
        kind=body.kind,
        price=body.price,
        currency=body.currency,
        percent=percent_value(body.percent),
        repeat=body.repeat,
    )
    alert, created = await service.create(body.id, data)
    if not created:
        response.status_code = status.HTTP_200_OK
    return alert_body(alert)


@router.get("/alerts/{alert_id}", response_model=AlertResponse, responses=errors(404))
async def read_alert(alert_id: AlertId, service: AlertServiceDep):
    return alert_body(await service.get(alert_id))


@router.patch("/alerts/{alert_id}", response_model=AlertResponse, responses=errors(404))
async def update_alert(alert_id: AlertId, body: AlertUpdate, service: AlertServiceDep):
    changes = sent_fields(body)
    return alert_body(await service.update(alert_id, changes))


@router.delete("/alerts/{alert_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_alert(alert_id: AlertId, service: AlertServiceDep):
    await service.delete(alert_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


# ------------------------------------------------------------------ notifications


@router.get("/notifications", response_model=NotificationPageResponse, responses=errors(422))
async def list_notifications(
    service: NotificationServiceDep,
    limit: Annotated[int, Query(ge=1, le=MAX_NOTIFICATION_PAGE)] = DEFAULT_NOTIFICATION_PAGE,
    cursor: Annotated[str | None, Query(max_length=200)] = None,
):
    after = None
    if cursor is not None:
        after = decode_cursor(cursor)
    rows, unread, more = await service.page(limit, after)
    next_cursor = None
    if more and len(rows) > 0:
        next_cursor = encode_cursor((rows[-1].created_at, rows[-1].id))
    notifications = []
    for row in rows:
        notifications.append(NotificationResponse.model_validate(row, from_attributes=True))
    return NotificationPageResponse(notifications=notifications, unread_count=unread, next_cursor=next_cursor)


@router.post("/notifications/read-all", response_model=ReadAllResponse)
async def read_all_notifications(service: NotificationServiceDep):
    return ReadAllResponse(marked=await service.mark_all_read())


@router.post("/notifications/{notification_id}/read", response_model=NotificationResponse, responses=errors(404))
async def read_notification(notification_id: uuid.UUID, service: NotificationServiceDep):
    return NotificationResponse.model_validate(await service.mark_read(notification_id), from_attributes=True)
