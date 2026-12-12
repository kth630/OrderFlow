from datetime import UTC, datetime
from multiprocessing.queues import Queue as ProcessQueue
from pathlib import Path
from queue import Empty, Queue
from time import monotonic
from typing import cast

from websockets.asyncio.client import connect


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
