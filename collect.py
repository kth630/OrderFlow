import asyncio
from datetime import UTC, datetime
from multiprocessing import get_context
from multiprocessing.queues import Queue as ProcessQueue
from multiprocessing.synchronize import Event
from pathlib import Path
from queue import Empty, Queue
from time import monotonic
from typing import cast

from websockets.asyncio.client import connect

from calculate import IndicatorResult, consume_calculation_messages


BASE_URL = "wss://fstream.binance.com"
RAW_DIR = Path(__file__).resolve().parent / "data" / "raw"
FLUSH_INTERVAL = 1.0


async def receive(
    url: str,
    kind: str,
    save_queue: Queue[tuple[str, str] | None],
    calc_queue: ProcessQueue[tuple[str, str] | None],
) -> None:
    async with connect(url) as websocket:
        async for message in websocket:
            item = (kind, cast(str, message))
            save_queue.put_nowait(item)
            calc_queue.put_nowait(item)


def write_messages(messages: Queue[tuple[str, str] | None]) -> None:
    started_at = datetime.now(UTC).strftime("%Y%m%dT%H%M%S.%fZ")
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    with (
        (RAW_DIR / f"trades_{started_at}.jsonl").open("x", encoding="utf-8") as trades,
        (RAW_DIR / f"quotes_{started_at}.jsonl").open("x", encoding="utf-8") as quotes,
    ):
        files = {"trades": trades, "quotes": quotes}
        next_flush = monotonic() + FLUSH_INTERVAL

        while True:
            try:
                item = messages.get(timeout=max(0, next_flush - monotonic())) #Queue에서  get
            except Empty:
                pass
            else:
                if item is None: # Queue에 None 들어오면 while문 종료
                    break
                kind, message = item        # kind확인 후 수신
                files[kind].write(message + "\n")

            now = monotonic()
            if now >= next_flush:
                for file in files.values():
                    file.flush()
                next_flush = now + FLUSH_INTERVAL


async def wait_for_stop(stop_requested: Event) -> None:
    while not stop_requested.is_set():
        await asyncio.sleep(0.1)


async def main(
    *,
    results: ProcessQueue[IndicatorResult] | None = None,
    stop_requested: Event | None = None,
    dashboard_log: Path | None = None,
) -> None:
    trade_url = f"{BASE_URL}/market/stream?streams=btcusdt@aggTrade"
    quote_url = f"{BASE_URL}/public/stream?streams=btcusdt@bookTicker"
    save_queue = Queue()
    context = get_context("spawn")
    calc_queue = context.Queue()
    calculator = context.Process(
        target=consume_calculation_messages, args=(calc_queue, results, dashboard_log)
    )
    calculator.start()
    calculator_done = asyncio.create_task(asyncio.to_thread(calculator.join))

    writer = asyncio.get_running_loop().run_in_executor(None, write_messages, save_queue)
    receivers = (
        asyncio.create_task(receive(trade_url, "trades", save_queue, calc_queue)),
        asyncio.create_task(receive(quote_url, "quotes", save_queue, calc_queue)),
    )
    receiving = asyncio.gather(*receivers)
    watched = [receiving, writer, calculator_done]
    stop_waiter = None
    if stop_requested is not None:
        stop_waiter = asyncio.create_task(wait_for_stop(stop_requested))
        watched.append(stop_waiter)

    try:
        await asyncio.wait(watched, return_when=asyncio.FIRST_COMPLETED)
        if receiving.done():
            receiving.result()
    finally:
        if stop_waiter is not None:
            stop_waiter.cancel()
        for receiver in receivers:
            receiver.cancel()
        pending = [receiving, *receivers]
        if stop_waiter is not None:
            pending.append(stop_waiter)
        await asyncio.gather(*pending, return_exceptions=True)

        save_queue.put_nowait(None)
        calculator_running = calculator.is_alive()
        if calculator_running:
            calc_queue.put_nowait(None)

        await calculator_done
        exit_code = calculator.exitcode
        calculator_failed = not calculator_running or exit_code != 0
        if calculator_failed:
            calc_queue.cancel_join_thread()
        calc_queue.close()
        calc_queue.join_thread()
        calculator.close()
        await writer

        if calculator_failed:
            raise RuntimeError(f"계산 프로세스가 비정상 종료됐습니다 (종료 코드 {exit_code}).")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
