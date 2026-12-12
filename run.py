import asyncio
import logging
import os
import sys
from multiprocessing import get_context
from multiprocessing.queues import Queue as ProcessQueue
from multiprocessing.synchronize import Event
from queue import Empty, Queue
from signal import SIG_IGN, SIGINT, signal

from calculate import consume_calculation_messages
from collect import BASE_URL, RAW_DIR, receive, write_messages


LOG_PATH = RAW_DIR.parent / "orderflow.log"


async def collect_streams(
    calc_queue: ProcessQueue[tuple[str, str] | None], stop_requested: Event
) -> None:
    save_queue = Queue()
    writer = asyncio.get_running_loop().run_in_executor(None, write_messages, save_queue)
    receivers = [
        asyncio.create_task(receive(f"{BASE_URL}{path}", kind, save_queue, calc_queue))
        for kind, path in (
            ("trades", "/market/stream?streams=btcusdt@aggTrade"),
            ("quotes", "/public/stream?streams=btcusdt@bookTicker"),
        )
    ]
    receiving = asyncio.gather(*receivers)
    try:
        while not stop_requested.is_set():
            done, _ = await asyncio.wait(
                (receiving, writer), timeout=0.1, return_when=asyncio.FIRST_COMPLETED
            )
            if done:
                for task in done:
                    task.result()
                break
    finally:
        for receiver in receivers:
            receiver.cancel()
        await asyncio.gather(receiving, *receivers, return_exceptions=True)
        save_queue.put_nowait(None)
        await writer


def run_collection(
    calc_queue: ProcessQueue[tuple[str, str] | None], stop_requested: Event, writes_done: Event
) -> None:
    signal(SIGINT, SIG_IGN)
    logging.basicConfig(
        filename=LOG_PATH, level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    logging.info("Collection started")
    try:
        asyncio.run(collect_streams(calc_queue, stop_requested))
    except Exception:
        logging.exception("Collection failed")
        raise SystemExit(1) from None
    finally:
        logging.info("Collection stopped")
        writes_done.set()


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
    calc_queue = context.Queue()
    results = context.Queue()
    stop_requested = context.Event()
    writes_done = context.Event()
    collector = context.Process(target=run_collection, args=(calc_queue, stop_requested, writes_done))
    calculator = context.Process(target=consume_calculation_messages, args=(calc_queue, results, LOG_PATH))
    calculation_stop_sent = False

    def poll_workers() -> int | None:
        nonlocal calculation_stop_sent
        collection_exit = collector.exitcode
        calculation_exit = calculator.exitcode
        if calculation_exit is not None and not calculation_stop_sent:
            stop_requested.set()
            if collection_exit is not None:
                return calculation_exit or 1
            # The queue feeder can block on a full pipe after its reader exits.
            if writes_done.is_set():
                collector.terminate()
        elif collection_exit is not None:
            if not calculation_stop_sent:
                # The collector has flushed its queue feeder. None follows all messages.
                calc_queue.put_nowait(None)
                calculation_stop_sent = True
            if calculation_exit is not None:
                return collection_exit or calculation_exit
        return None

    window = Dashboard(results, poll_workers, stop_requested, LOG_PATH)
    previous_handler = signal(SIGINT, lambda *_: QTimer.singleShot(0, window.request_stop))
    try:
        calculator.start()
        collector.start()
        window.show()
        application.exec()
    finally:
        stop_requested.set()
        if collector.pid is not None:
            while (exit_code := poll_workers()) is None:
                try:
                    results.get(timeout=0.1)
                except Empty:
                    pass
            collector.join()
        elif calculator.pid is not None:
            calc_queue.put_nowait(None)
        if calculator.pid is not None:
            calculator.join()
        collector.close()
        calculator.close()
        calc_queue.close()
        calc_queue.join_thread()
        results.close()
        results.join_thread()
        signal(SIGINT, previous_handler)

    if exit_code != 0:
        raise SystemExit(f"Collection or calculation failed (exit code {exit_code}). See {LOG_PATH}")


if __name__ == "__main__":
    run()
