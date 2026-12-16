"""
SENDING PUSH NOTIFICATIONS (Phase 7B, from RoamReady, which had it from
DevJourney and ConnectHub): Firebase Cloud Messaging, and stand-ins.

    PUSH_PROVIDER=fcm   the real thing: firebase-admin with the service-account key
                        (FIREBASE_CREDENTIALS_FILE) of the "CryptoTracker" Firebase
                        project. Android for sure; iOS only once the app has an
                        APNs key (it needs a paid Apple account, which we don't
                        have), so iPhones see alerts in the app and on the stream.
    PUSH_PROVIDER=log   (the default) writes each push to the log. Development
                        without a Firebase project: nothing leaves the machine.
    tests               FakePushSender (tests/conftest.py): records, and can
                        pretend tokens are dead or FCM is down.

ONE MESSAGE PER DEVICE. A person with a phone and a tablet gets two messages
(each device has its own token). send_each_async sends up to 500 in one
call, concurrently over HTTP/2, and answers one result per message.

WHAT AN ANSWER MEANS (the part that keeps the token list healthy):
    success                         -> FCM accepted it: the device will get it
    UNREGISTERED                    -> the app was uninstalled or the token expired:
                                       DELETE the token, never send to it again
    SENDER_ID_MISMATCH,
    "not a valid registration token"-> another Firebase project's token, or garbage:
                                       delete it too
    UNAVAILABLE, INTERNAL,
    QUOTA_EXCEEDED                  -> FCM's problem, temporary: retry later
    anything else (THIRD_PARTY_AUTH_ERROR, ...)
                                    -> a configuration problem: log it, don't
                                       retry, don't blame the token
Keeping dead tokens means sending into the void forever, and FCM may
throttle a sender with many invalid tokens.

WHAT'S NEW HERE: `ttl_seconds`. A price alert is about NOW: FCM keeps a
message for an offline phone for up to 4 weeks by default. We ask for an
hour (PUSH_TTL_SECONDS); a phone that comes back later sees it in the app's
list instead, where the price it fired at is written down.
"""

import logging
import time
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Protocol

from app.core.config import settings

logger = logging.getLogger(__name__)

FCM_BATCH = 500  # the most send_each_async accepts in one call
# The Android channel the app creates for alerts (people can mute it in the
# phone's settings without muting anything else).
ALERTS_CHANNEL = "price_alerts"


@dataclass(frozen=True)
class PushMessage:
    """One push to one device."""

    token: str
    title: str
    body: str
    # Strings only (FCM's rule): what the app needs to open the right screen.
    data: dict[str, str] = field(default_factory=dict)
    # The same key REPLACES an earlier notification on the phone instead of
    # stacking: a repeating alert's second firing replaces its first, and a
    # push sent twice (a worker died mid-send) is still one notification.
    collapse_key: str | None = None
    channel_id: str = ALERTS_CHANNEL
    ttl_seconds: int | None = None


@dataclass(frozen=True)
class PushResult:
    token: str
    ok: bool
    dead_token: bool = False  # delete this token
    retry: bool = False  # temporary failure: try again later
    error: str | None = None


class PushSender(Protocol):
    async def send(self, messages: list[PushMessage]) -> list[PushResult]: ...


class LogPushSender:
    """Development: every push goes to the log, and counts as delivered."""

    def __init__(self):
        self.sent = 0

    async def send(self, messages: list[PushMessage]) -> list[PushResult]:
        results = []
        for message in messages:
            logger.info("PUSH (log only) to ...%s: %s | %s %s", message.token[-6:], message.title, message.body, message.data)
            results.append(PushResult(token=message.token, ok=True))
        self.sent = self.sent + len(messages)
        return results


class FcmPushSender:
    """The real sender: firebase-admin, async."""

    def __init__(self, credentials_file: str):
        # Imported here: only processes that really send need the SDK loaded.
        import firebase_admin
        from firebase_admin import credentials

        self._app = firebase_admin.initialize_app(credentials.Certificate(credentials_file), name="cryptotracker-push")

    def _to_fcm(self, message: PushMessage):
        from firebase_admin import messaging

        ttl = None
        if message.ttl_seconds is not None:
            ttl = timedelta(seconds=message.ttl_seconds)
        headers = {}
        if message.collapse_key:
            # apns-collapse-id: iOS's version of Android's tag (64 bytes at most).
            headers["apns-collapse-id"] = message.collapse_key[:64]
        if message.ttl_seconds is not None:
            # APNs wants an absolute time; "0" would mean "now or never".
            headers["apns-expiration"] = str(int(time.time()) + message.ttl_seconds)
        return messaging.Message(
            token=message.token,
            notification=messaging.Notification(title=message.title, body=message.body or None),
            data=message.data,
            android=messaging.AndroidConfig(
                priority="high",
                ttl=ttl,
                collapse_key=message.collapse_key,
                notification=messaging.AndroidNotification(tag=message.collapse_key, channel_id=message.channel_id),
            ),
            apns=messaging.APNSConfig(
                headers=headers or None,
                payload=messaging.APNSPayload(aps=messaging.Aps(sound="default", thread_id=message.channel_id)),
            ),
        )

    async def send(self, messages: list[PushMessage], dry_run: bool = False) -> list[PushResult]:
        from firebase_admin import messaging

        results = []
        for start in range(0, len(messages), FCM_BATCH):
            chunk = messages[start : start + FCM_BATCH]
            fcm_messages = []
            for message in chunk:
                fcm_messages.append(self._to_fcm(message))
            batch = await messaging.send_each_async(fcm_messages, dry_run=dry_run, app=self._app)
            for message, response in zip(chunk, batch.responses):
                results.append(classify(message.token, response.success, response.exception))
        return results


    async def warm_up(self) -> str:
        """
        One dry run to a made-up token at the worker's start (Phase 7B, measured):
        the first call to FCM fetches an OAuth token from Google and opens a
        connection, ~1.1 s instead of ~0.2 s. Done here, the first ALERT
        doesn't pay for it, and a broken key is in the log at start instead of
        at the first alert. (The token lasts an hour; the connection closes
        when idle, so a push after a quiet minute still costs ~0.5 s.)
        """
        message = PushMessage(token="warm-up-not-a-real-token", title="warm-up", body="")
        [result] = await self.send([message], dry_run=True)
        error = result.error or ""
        if not error or "registration token" in error.lower():
            return "FCM ready"
        return f"FCM PROBLEM: {error}"


def classify(token: str, success: bool, error: Exception | None) -> PushResult:
    """FCM's answer for one message -> what we do about it (see the top)."""
    from firebase_admin import exceptions, messaging

    if success:
        return PushResult(token=token, ok=True)
    text = f"{type(error).__name__}: {error}"
    if isinstance(error, (messaging.UnregisteredError, messaging.SenderIdMismatchError)):
        return PushResult(token=token, ok=False, dead_token=True, error=text)
    if isinstance(error, exceptions.InvalidArgumentError) and "registration token" in str(error).lower():
        return PushResult(token=token, ok=False, dead_token=True, error=text)
    if isinstance(error, (messaging.QuotaExceededError, exceptions.UnavailableError, exceptions.InternalError)):
        return PushResult(token=token, ok=False, retry=True, error=text)
    return PushResult(token=token, ok=False, error=text)


_sender: PushSender | None = None


def get_sender() -> PushSender:
    """The configured sender, made once per process."""
    global _sender
    if _sender is None:
        if settings.push_provider == "fcm":
            if not settings.firebase_credentials_file:
                raise RuntimeError("PUSH_PROVIDER=fcm needs FIREBASE_CREDENTIALS_FILE (the service-account JSON).")
            _sender = FcmPushSender(settings.firebase_credentials_file)
        else:
            _sender = LogPushSender()
    return _sender


async def check_credentials() -> str:
    """
    A real call to FCM that sends nothing (dry_run=True) to a made-up token:
    if the key and the project are right, FCM answers "not a valid
    registration token" (that's SUCCESS for this check); if not, the error
    says why. Used by scripts/check_fcm.py.
    """
    sender = get_sender()
    if not isinstance(sender, FcmPushSender):
        return "PUSH_PROVIDER isn't fcm: nothing to check."
    # FCM looks at the token only AFTER accepting the key and the project, so
    # "not a valid registration token" for warm_up's made-up token means: all good.
    answer = await sender.warm_up()
    if answer == "FCM ready":
        return "OK: FCM accepted the key and the project (it refused the made-up token, as expected)."
    return answer
