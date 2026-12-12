import asyncio
import logging
import os
import sys
from multiprocessing import get_context
from multiprocessing.queues import Queue as ProcessQueue
from multiprocessing.synchronize import Event
from queue import Empty
from signal import SIG_IGN, SIGINT, signal

from calculate import IndicatorResult
from collect import RAW_DIR, main


LOG_PATH = RAW_DIR.parent / "orderflow.log"


def run_collection(results: ProcessQueue[IndicatorResult], stop_requested: Event) -> None:
    signal(SIGINT, SIG_IGN)
    logging.basicConfig(
        filename=LOG_PATH, level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    logging.info("Collection started")
    try:
        asyncio.run(main(results=results, stop_requested=stop_requested, dashboard_log=LOG_PATH))
    except Exception:
        logging.exception("Collection or calculation failed")
        raise SystemExit(1) from None
    finally:
        logging.info("Collection stopped")


def run() -> None:
    if sys.platform.startswith("linux") and not any(
        os.environ.get(name) for name in ("DISPLAY", "WAYLAND_DISPLAY", "QT_QPA_PLATFORM")
    ):
        raise SystemExit("Cannot open the chart window. For SSH, reconnect with the -X option.")

    from PySide6.QtCore import QTimer
    from PySide6.QtWidgets import QApplication

    from visualize import Dashboard

    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    application = QApplication(sys.argv)
    context = get_context("spawn")
    results = context.Queue()
    stop_requested = context.Event()
    collector = context.Process(target=run_collection, args=(results, stop_requested))
    window = Dashboard(results, collector, stop_requested, LOG_PATH)
    previous_handler = signal(SIGINT, lambda *_: QTimer.singleShot(0, window.request_stop))
    exit_code = 0
    try:
        collector.start()
        window.show()
        application.exec()
    finally:
        stop_requested.set()
        if collector.pid is not None:
            while collector.is_alive():
                try:
                    results.get(timeout=0.1)
                except Empty:
                    pass
            collector.join()
            exit_code = collector.exitcode
            collector.close()
        results.close()
        results.join_thread()
        signal(SIGINT, previous_handler)

    if exit_code != 0:
        raise SystemExit(f"Collection failed. See {LOG_PATH}")


if __name__ == "__main__":
    run()
