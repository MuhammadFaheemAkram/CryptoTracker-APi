"""
Tuning Python's garbage collector for a long-running server (Phase 8B).

WHAT THE LOAD TEST FOUND
Under 4,000 sockets and 400 requests a second, each API replica ran a FULL
collection about every 20 s, and each one stopped the whole process for
~200 ms: every request and every socket on that replica waited. Both
replicas froze within a second of each other (equal load, equal allocation
rates), so for a moment nothing answered. ct_gc_pause_seconds shows it.

HOW CPYTHON'S COLLECTOR WORKS (the classic, generational one)
Reference counting frees most objects at once. The collector exists only for
CYCLES (a references b, b references a). It sorts tracked objects into three
generations; a new object starts in generation 0, and an object that
survives a collection moves to the next one. Generation 0 is collected after
`threshold0` (2,000) new objects; a FULL collection (generation 2) walks
EVERY tracked object, which is what costs ~200 ms with a few hundred
thousand of them.

TWO KNOBS
  - gc.freeze(), once the process is ready: everything alive at that moment
    (modules, the FastAPI app, routes, SQLAlchemy's metadata, Pydantic's
    schemas: ~156,000 objects here) moves to a "permanent" generation that no
    collection ever walks again. They live for the whole process anyway.
  - a larger generation-0 threshold: a request's objects live ~5 ms. With
    2,000, collections run so often that many of them are caught still in
    flight, survive, get promoted, then die in an older generation, where
    they count towards the next FULL collection. A larger threshold lets
    them die young.

Off by default (development, the tests); Docker Compose turns both on.
The numbers before and after are in docs/PHASE_8B_SUMMARY.md.

Android analogy: ART's "GC paused" lines in logcat, and the work Android
did to make its collector concurrent so the UI never stops for it.
"""

import gc
import logging

from app.core.config import settings

logger = logging.getLogger(__name__)


def tune_gc(process: str) -> None:
    """Call once, when the process has finished starting (imports done, app built)."""
    if settings.gc_young_threshold is not None:
        _, second, third = gc.get_threshold()
        gc.set_threshold(settings.gc_young_threshold, second, third)
    if settings.gc_freeze:
        gc.collect()  # garbage first: freezing it would keep it for ever
        gc.freeze()
    logger.info(
        "GC (%s): thresholds %s, %s objects frozen.", process, gc.get_threshold(), f"{gc.get_freeze_count():,}"
    )
