import asyncio
from datetime import UTC, datetime
from pathlib import Path
from queue import Empty, Queue
from time import monotonic
from typing import cast

from websockets.asyncio.client import connect


BASE_URL = "wss://fstream.binance.com"
RAW_DIR = Path(__file__).resolve().parent / "data" / "raw"
FLUSH_INTERVAL = 1.0


async def receive(url: str, kind: str, messages: Queue[tuple[str, str] | None]) -> None:
    async with connect(url) as websocket:
        async for message in websocket:
            messages.put_nowait((kind, cast(str, message)))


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


async def main():
    trade_url = f"{BASE_URL}/market/stream?streams=btcusdt@aggTrade"
    quote_url = f"{BASE_URL}/public/stream?streams=btcusdt@bookTicker"
    messages = Queue()
    writer = asyncio.get_running_loop().run_in_executor(None, write_messages, messages) # 쓰기 스레드 생성
    receivers = (
        asyncio.create_task(receive(trade_url, "trades", messages)),
        asyncio.create_task(receive(quote_url, "quotes", messages)),
    )
    receiving = asyncio.gather(*receivers)

    try:
        await asyncio.wait((receiving, writer), return_when=asyncio.FIRST_COMPLETED) #receiving, writing둘중 하나가 멈출때까지 main 대기
    finally: # 수신을 먼저 중단하고, 큐에 남아 있는 데이터를 모두 저장한 뒤 저장 작업을 종료
        for receiver in receivers:
            receiver.cancel()
        await asyncio.gather(receiving, *receivers, return_exceptions=True)
        messages.put_nowait(None)
        await writer

    receiving.result()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
