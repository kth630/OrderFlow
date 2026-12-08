## project overview
- Python 병렬 처리를 활용한 실시간 암호화폐 선물 시장 미시구조 분석 시스템 구현

## Goal

- Binance BTCUSDT 무기한 선물의 체결과 최우선 호가를 실시간으로 수집한다.
- 거래대금 급증, 체결 불균형, 최우선 호가 잔량 불균형을 실시간으로 분석하고 시각화한다.

## Core Features

- 실시간 데이터 수집 — Binance에서 BTCUSDT 무기한 선물의 체결과 최우선 호가를 받아 원본 데이터를 저장한다.
- 시장 데이터 분석 — 거래대금 급증을 감지하고, 매수·매도 주도 체결의 불균형과 최우선 매수·매도 호가의 잔량 불균형을 계산한다.
- 분석 결과 시각화 — BTCUSDT의 지표가 시간에 따라 어떻게 변하는지 그래프로 보여준다.

## Technical Decisions

- 구현 언어는 Python을 사용한다.
- Binance USDⓈ-M Futures WebSocket의 `aggTrade`와 `bookTicker`로 체결과 최우선 호가를 수집한다.

## Open Questions

- 지표 계산 기준과 갱신 주기
- 시각화 도구
- 저장한 원본 데이터를 재생해 순차 처리와 병렬 처리의 처리량 및 지연시간을 비교할지 여부
