"""python -m app.worker: the same as `arq app.worker.WorkerSettings`, with our logging."""

from arq import run_worker

from app.core.config import settings
from app.core.logging import setup_logging
from app.core.metrics import start_metrics_server
from app.worker import WorkerSettings


def main() -> None:
    setup_logging(settings.log_level, settings.log_json)
    start_metrics_server(settings.metrics_port)  # Phase 8 (9101 in Compose)
    run_worker(WorkerSettings)


if __name__ == "__main__":
    main()
