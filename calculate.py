from collections import deque
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from json import loads
from logging import INFO, basicConfig, getLogger
from multiprocessing.queues import Queue as ProcessQueue
from pathlib import Path
from queue import Empty, Queue
from signal import SIG_IGN, SIGINT, signal
from threading import Lock
from time import time_ns
from typing import NamedTuple


TRADE_CLOSE_GRACE_MS = 200


class IndicatorResult(NamedTuple):
    kind: str
    timestamp_ms: int
    buy: float
    sell: float
    imbalance: float


def consume_quote_messages(
    messages: Queue[str | None],
    output_lock: Lock,
    results: ProcessQueue[IndicatorResult] | None = None,
) -> int:
    count = 0
    while (message := messages.get()) is not None:
        quote = loads(message)["data"]
        timestamp_ms = quote["T"]
        bid_size = float(quote["B"])
        ask_size = float(quote["A"])
        total_size = bid_size + ask_size
        imbalance = float("nan") if total_size == 0 else (bid_size - ask_size) / total_size

        if results is None:
            with output_lock:
                print(f"[호가 불균형] {timestamp_ms} {imbalance:.6f}", flush=True)
        else:
            results.put_nowait(IndicatorResult("quotes", timestamp_ms, bid_size, ask_size, imbalance))
        count += 1
    return count


def consume_trade_messages(
    messages: Queue[str | None],
    close_trade_second: Callable[[int, float, float], None] | None = None,
) -> int:
    count = 0
    next_end_ms: int | None = None
    open_totals: dict[int, tuple[float, float]] = {}

    while True:
        timeout = None # 큐에서 메시지를 최대 몇 초 기다릴지 정하는 변수
        if next_end_ms is not None: 
        # 다음에 마감할 구간의 끝 시각이 정해졌는지 확인, 마감까지 남은 시간 계산
            now_ms = time_ns() // 1_000_000
            wait_ms = next_end_ms + TRADE_CLOSE_GRACE_MS - now_ms
            timeout = max(0, wait_ms) / 1_000

        try:
            message = messages.get(timeout=timeout)
        except Empty:
            pass
        else:
            if message is None:
                return count

            trade = loads(message)["data"]
            end_ms = (trade["T"] // 1_000 + 1) * 1_000
            if next_end_ms is None:
                next_end_ms = end_ms
            if end_ms >= next_end_ms:
                # 큐에서 꺼낸 메세지가 아직 마감되지 않은 구간에 속한다면 해당 구간의 매수,매도 거래 대금에 누적
                buy, sell = open_totals.get(end_ms, (0.0, 0.0))
                notional = float(trade["p"]) * float(trade["q"])
                if trade["m"]:
                    sell += notional
                else:
                    buy += notional
                open_totals[end_ms] = buy, sell
            count += 1  

        now_ms = time_ns() // 1_000_000
        while next_end_ms is not None and now_ms >= next_end_ms + TRADE_CLOSE_GRACE_MS:
            buy, sell = open_totals.pop(next_end_ms, (0.0, 0.0))
            if close_trade_second is not None:
                close_trade_second(next_end_ms, buy, sell)
            next_end_ms += 1_000


def consume_calculation_messages(
    calc_queue: ProcessQueue[tuple[str, str] | None],
    results: ProcessQueue[IndicatorResult] | None = None,
    dashboard_log: Path | None = None,
) -> None:
    signal(SIGINT, SIG_IGN)
    if dashboard_log is not None:
        basicConfig(filename=dashboard_log, level=INFO, format="%(asctime)s %(levelname)s %(message)s")

    trade_messages = Queue[str | None]()
    quote_messages = Queue[str | None]()
    output_lock = Lock()
    queues = {"trades": trade_messages, "quotes": quote_messages}
    trade_seconds: deque[tuple[float, float]] = deque(maxlen=5)

    def close_trade_second(end_ms: int, buy: float, sell: float) -> None:
        trade_seconds.append((buy, sell))
        buy_total = sum(buy for buy, _ in trade_seconds)
        sell_total = sum(sell for _, sell in trade_seconds)
        total = buy_total + sell_total
        imbalance = float("nan")
        if len(trade_seconds) == 5 and total != 0:
            imbalance = (buy_total - sell_total) / total

        if results is None:
            with output_lock:
                print(f"[체결 불균형] {end_ms} {imbalance:.6f}", flush=True)
        else:
            results.put_nowait(IndicatorResult("trades", end_ms, buy_total, sell_total, imbalance))

    with ThreadPoolExecutor(max_workers=2) as executor:
        trade_consumer = executor.submit(
            consume_trade_messages, trade_messages, close_trade_second
        )
        quote_consumer = executor.submit(consume_quote_messages, quote_messages, output_lock, results)
        try:
            while (item := calc_queue.get()) is not None:
                kind, message = item
                queues[kind].put_nowait(message)
        finally:
            trade_messages.put_nowait(None)
            quote_messages.put_nowait(None)

        trade_count = trade_consumer.result()
        quote_count = quote_consumer.result()

    summary = f"계산 프로세스 수신 완료 (체결 {trade_count}건, 호가 {quote_count}건)"
    if dashboard_log is None:
        print(summary, flush=True)
    else:
        getLogger(__name__).info(summary)
