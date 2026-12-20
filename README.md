# OrderFlow

Binance WebSocket을 통해 BTCUSDT 선물 시장의 실시간 체결 및 호가 데이터를 수집하고, 시장 미시구조 지표를 계산하여 시각화하는 Python 기반 시스템입니다.

Multiprocessing, Threading, Asyncio를 활용하여 데이터 수집, 저장, 지표 계산 및 시각화 작업을 병렬·동시성 처리하도록 설계하였습니다.

## 주요 기능

- 실시간 체결 및 최우선 호가 데이터 수집
- 수신한 원본 데이터의 JSONL 파일 저장
- 체결 불균형(Trade Imbalance) 및 호가 불균형(Order Book Imbalance) 계산
- 실시간 그래프 및 지표 시각화

## 파일 구성

| 파일 | 설명 |
|---|---|
| `run.py` | 프로그램 실행 진입점. 프로세스 생성, 프로세스 간 통신 및 전체 시스템의 실행·종료 관리 |
| `collect.py` | Binance WebSocket을 통한 비동기 데이터 수집 및 원본 데이터 저장 |
| `calculate.py` | 체결·호가 데이터 분배, 체결 데이터 집계 및 불균형 지표 계산 |
| `visualize.py` | PySide6와 PyQtGraph를 활용한 실시간 대시보드 구성 및 화면 갱신 |
| `pyproject.toml` | 프로젝트 정보 및 Python 패키지 의존성 관리 |
