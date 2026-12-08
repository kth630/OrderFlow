# 파일 설명
## 작성 목적
각 함수의 역할과 책임, 입출력, 동작 방식 및 다른 함수와의 관계를 명확하게 파악하고, 향후 개발 및 유지보수에 활용하기 위함이다.
## 문서 구성

모듈(소스 파일)별로 구분하고, 각 모듈에 정의된 함수와 클래스 메서드를 정리한다.

각 함수는 다음 항목을 포함한다.

Signature: 함수명, 매개변수, 반환 타입

Purpose: 함수의 목적과 책임

Parameters: 매개변수의 자료형과 의미

Returns: 반환값의 자료형과 의미

Behavior: 주요 동작 과정을 순서대로 설명

Dependencies: 호출하는 주요 함수 및 의존하는 객체

Side Effects: 파일 쓰기, 큐 변경, 외부 상태 변경 등

Exceptions: 발생 가능한 주요 예외 및 처리 방식

Execution Context: 실행되는 프로세스, 스레드 또는 비동기 이벤트 루프

Constraints: 함수가 준수해야 하는 제약사항

## 작성 원칙

실제 구현된 코드를 근거로 작성할 것.

구현되지 않은 기능을 구현된 것처럼 설명하지 말 것.

확인할 수 없는 내용은 미확정으로 표시할 것.

단순한 함수는 불필요하게 길게 설명하지 말 것.

세부 코드를 반복하기보다는 함수의 책임과 동작을 중심으로 설명할 것.

모든 설명은 한국어로 작성하되 함수명과 변수명은 원문을 유지할 것.

기존 소스 코드는 수정하지 말 것.

작성 완료 후 함수 누락 여부와 실제 코드와의 일치 여부를 검토할 것.

## [collect.py](../collect.py)

### `receive()`

#### Signature

```python
async def receive(url: str, kind: str, messages: Queue[tuple[str, str] | None]) -> None:
```

#### Purpose

WebSocket 한 연결에서 BTCUSDT의 체결 또는 최우선 호가를 수신하고 저장 큐에 전달한다.

#### Parameters

| 이름 | 자료형 | 의미 |
| --- | --- | --- |
| `url` | `str` | 구독할 Binance WebSocket 주소 |
| `kind` | `str` | 저장할 파일을 구분하는 값. 체결은 `"trades"`, 호가는 `"quotes"` |
| `messages` | `Queue[tuple[str, str] \| None]` | 수신 작업과 저장 스레드가 공유하는 큐 |

#### Returns

수신 루프가 정상적으로 끝나면 `None`을 반환한다.

#### Behavior

1. `connect(url)`로 WebSocket에 연결한다.
2. `async for`로 메시지를 기다리고, 수신할 때마다 `(kind, message)`를 `put_nowait()`으로 큐에 넣는다.
3. 수신 루프가 끝나거나 작업이 취소되면 `async with`가 연결을 닫는다.

#### Dependencies

`websockets.asyncio.client.connect()`와 `queue.Queue.put_nowait()`을 사용한다.

#### Side Effects

WebSocket 연결을 열고, 수신한 메시지를 공유 큐에 추가한다.

#### Exceptions

연결 수립이나 수신 중 발생한 오류는 호출자에게 전파된다.

#### Execution Context

메인 스레드의 `asyncio` 이벤트 루프에서 실행된다. `main()`이 체결과 호가에 대해 각각 하나의 Task를 생성한다.

#### Constraints

수신 데이터는 JSON 텍스트를 전제로 하며, 큐에는 원본 문자열을 그대로 넣는다. 호출자는 `kind`에 저장 함수가 처리하는 `"trades"` 또는 `"quotes"`를 전달한다.

### `write_messages()`

#### Signature

```python
def write_messages(messages: Queue[tuple[str, str] | None]) -> None:
```

#### Purpose

공유 큐에서 메시지를 읽어 데이터 종류에 맞는 JSONL 파일에 저장한다.

#### Parameters

| 이름 | 자료형 | 의미 |
| --- | --- | --- |
| `messages` | `Queue[tuple[str, str] \| None]` | `(kind, 원본 JSON 문자열)`을 전달하는 큐. `None`은 `main()`이 넣는 종료 신호 |

#### Returns

종료 신호를 받고 두 파일을 닫으면 `None`을 반환한다.

#### Behavior

1. `OrderFlow/data/raw/`를 준비하고, 같은 UTC 시작 시각을 붙인 `trades_<시각>.jsonl`과 `quotes_<시각>.jsonl`을 연다.
2. `messages.get()`으로 큐에서 항목을 하나씩 꺼낸다. `(kind, message)`를 받으면 종류에 맞는 파일에 원본 문자열과 줄바꿈을 기록한다.
3. `monotonic()`으로 다음 `flush()`까지 남은 시간을 계산해 큐의 대기 시간으로 사용한다. 메시지가 없는 동안에도 대기 시간이 끝나면 `Empty`를 처리하고, 버퍼를 비울 시각이 되면 두 파일을 `flush()`한다. 메시지가 계속 들어올 때도 한 줄을 쓸 때마다 시각을 확인한다. 현재 주기는 1초다.
4. `None`을 받으면 루프를 끝낸다. `main()`은 두 수신 작업을 멈춘 뒤 큐 뒤에 `None`을 넣으므로, 앞에 쌓인 메시지가 먼저 기록된다. 루프가 끝나면 `with`가 남은 파일 버퍼를 비우고 파일을 닫는다.

#### Dependencies

`queue.Queue.get()`, `datetime.now(UTC)`, `Path.mkdir()`, `Path.open()`, `time.monotonic()`을 사용한다.

#### Side Effects

저장 디렉터리와 UTF-8 파일 두 개를 만들고, 공유 큐에서 항목을 제거하며 파일에 기록한다.

#### Exceptions

큐 대기 시간이 끝나 발생한 `Empty`는 함수 안에서 처리한다. 파일 생성이나 저장 중 발생한 `OSError`는 `main()`이 기다리는 작업을 통해 전파된다.

#### Execution Context

수신 작업과 같은 프로세스의 별도 스레드에서 실행된다. `main()`이 `run_in_executor()`로 시작한다.

#### Constraints

파일을 배타적 생성 모드(`"x"`)로 열어 기존 수집 파일을 보호한다. 종료 전에 수신 작업이 모두 멈춰야 `None` 앞에 저장할 메시지를 모두 넣을 수 있다.
