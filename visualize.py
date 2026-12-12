from collections import deque
from collections.abc import Callable
from datetime import UTC, datetime
from math import isfinite
from multiprocessing.queues import Queue as ProcessQueue
from multiprocessing.synchronize import Event
from pathlib import Path
from queue import Empty
from time import monotonic, time_ns

from PySide6.QtCore import Qt, QTimer, Slot
from PySide6.QtGui import QBrush, QColor, QCloseEvent, QFontDatabase
from PySide6.QtWidgets import (
    QAbstractItemView,
    QGridLayout,
    QGroupBox,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QMainWindow,
    QPushButton,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)
import pyqtgraph as pg

from calculate import IndicatorResult


WINDOW_MS = 60_000
REFRESH_MS = 150
RECENT_ROWS = 8
TRADE_COLOR = "#5eead4"
QUOTE_COLOR = "#fbbf64"


class Dashboard(QMainWindow):
    def __init__(
        self,
        results: ProcessQueue[IndicatorResult],
        poll_workers: Callable[[], int | None],
        stop_requested: Event,
        log_path: Path,
    ) -> None:
        super().__init__()
        self.results = results
        self.poll_workers = poll_workers
        self.finished = False
        self.close_requested = False
        self.stop_requested = stop_requested
        self.log_path = log_path
        self.histories: dict[str, deque[IndicatorResult]] = {"trades": deque(), "quotes": deque()}

        self.setWindowTitle("OrderFlow - BTCUSDT")
        self.resize(1180, 740)
        self.setMinimumSize(760, 480)
        self.setStyleSheet("""
            QMainWindow, QWidget#dashboard { background: #0c111a; color: #e4edf7; }
            QLabel { color: #e4edf7; }
            QLabel#market { font-size: 19px; font-weight: 700; }
            QLabel#status { color: #a7b6c9; }
            QGroupBox { background: #101824; border: 1px solid #2b3748; border-radius: 6px;
                        margin-top: 12px; padding-top: 5px; }
            QGroupBox::title { subcontrol-origin: margin; left: 11px; padding: 0 5px; }
            QGroupBox[series="trades"]::title { color: #5eead4; }
            QGroupBox[series="quotes"]::title { color: #fbbf64; }
            QTableWidget { background: #101824; alternate-background-color: #131e2c;
                           color: #e4edf7; border: 0; }
            QHeaderView::section { background: #182434; color: #b5c4d6; padding: 5px;
                                   border: 0; border-bottom: 1px solid #2b3748; }
            QPushButton { background: #452331; color: #ffe5ea; border: 1px solid #834258;
                          border-radius: 5px; padding: 6px 13px; }
            QPushButton:hover { background: #603044; }
            QPushButton:disabled { background: #202a39; color: #a7b6c9; border-color: #354358; }
        """)

        central = QWidget(objectName="dashboard")
        self.setCentralWidget(central)
        layout = QVBoxLayout(central)
        layout.setContentsMargins(14, 12, 14, 14)
        header = QHBoxLayout()
        header.addWidget(QLabel("BTCUSDT  /  ORDER FLOW", objectName="market"))
        self.status = QLabel("Connecting... | Last 60s | UTC", objectName="status")
        header.addWidget(self.status, stretch=1)
        self.exit_button = QPushButton("Exit Program")
        self.exit_button.clicked.connect(self.request_stop)
        header.addWidget(self.exit_button)
        layout.addLayout(header)

        grid = QGridLayout()
        grid.setColumnStretch(0, 3)
        grid.setColumnStretch(1, 2)
        grid.setRowStretch(0, 1)
        grid.setRowStretch(1, 1)
        layout.addLayout(grid, stretch=1)
        self.curves: dict[str, pg.PlotDataItem] = {}
        self.tables: dict[str, QTableWidget] = {}

        for row, (kind, label, detail, color) in enumerate((
            ("trades", "Trade", "5s Trade Notional", TRADE_COLOR),
            ("quotes", "Quote", "Best Bid/Ask Size", QUOTE_COLOR),
        )):
            plot = pg.PlotWidget(background="#101824")
            plot.setMouseEnabled(x=False, y=False)
            plot.setMenuEnabled(False)
            plot.hideButtons()
            plot.setRange(xRange=(-60, 0), yRange=(-1, 1), padding=0, disableAutoRange=True)
            plot.showGrid(x=True, y=True, alpha=0.18)
            plot.getAxis("bottom").setTicks([[(-60, "-60s"), (-30, "-30s"), (0, "now")]])
            plot.getAxis("left").setTicks([[(-1, "-1"), (0, "0"), (1, "+1")]])
            for side in ("left", "bottom"):
                plot.getAxis(side).setPen(pg.mkPen("#405167"))
                plot.getAxis(side).setTextPen(pg.mkPen("#b5c4d6"))
            if kind == "trades":
                self.curves[kind] = plot.plot(pen=None, symbol="o", symbolSize=5, symbolPen=None, symbolBrush=color)
            else:
                self.curves[kind] = plot.plot(pen=pg.mkPen(color, width=2), stepMode="left", connect="finite")

            table = QTableWidget(0, 3)
            table.setHorizontalHeaderLabels(["UTC", "Formula", "Result"])
            table.setFont(QFontDatabase.systemFont(QFontDatabase.SystemFont.FixedFont))
            table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
            table.setSelectionMode(QAbstractItemView.SelectionMode.NoSelection)
            table.setAlternatingRowColors(True)
            table.setShowGrid(False)
            table.verticalHeader().hide()
            columns = table.horizontalHeader()
            columns.setSectionResizeMode(0, QHeaderView.ResizeMode.ResizeToContents)
            columns.setSectionResizeMode(1, QHeaderView.ResizeMode.Stretch)
            columns.setSectionResizeMode(2, QHeaderView.ResizeMode.ResizeToContents)
            self.tables[kind] = table

            for column, widget, title in (
                (0, plot, f"{label} Imbalance"),
                (1, table, f"{label} Calculations / {detail}"),
            ):
                frame = QGroupBox(title)
                frame.setProperty("series", kind)
                frame_layout = QVBoxLayout(frame)
                frame_layout.setContentsMargins(6, 5, 6, 6)
                frame_layout.addWidget(widget)
                grid.addWidget(frame, row, column)

        self.timer = QTimer(self)
        self.timer.timeout.connect(self.refresh)
        self.timer.start(REFRESH_MS)

    @Slot()
    def request_stop(self) -> None:
        if self.finished:
            self.close()
            return
        self.close_requested = True
        self.stop_requested.set()
        self.exit_button.setEnabled(False)
        self.exit_button.setText("Exiting...")
        self.status.setText("Finishing writes and calculations...")

    def closeEvent(self, event: QCloseEvent) -> None:
        if not self.finished:
            self.request_stop()
            event.ignore()
        else:
            event.accept()

    @Slot()
    def refresh(self) -> None:
        exit_code = self.poll_workers()
        deadline = monotonic() + 0.025
        drained = False
        while monotonic() < deadline:
            try:
                result = self.results.get_nowait()
            except Empty:
                drained = True
                break
            self.histories[result.kind].append(result)

        end_ms = time_ns() // 1_000_000
        for kind, history in self.histories.items():
            while history and history[0].timestamp_ms < end_ms - WINDOW_MS:
                history.popleft()
            visible = sorted(
                (entry for entry in history if end_ms - WINDOW_MS <= entry.timestamp_ms <= end_ms),
                key=lambda entry: entry.timestamp_ms,
            )
            self.curves[kind].setData(
                [(entry.timestamp_ms - end_ms) / 1_000 for entry in visible],
                [entry.imbalance for entry in visible],
            )
            update_calculations(self.tables[kind], visible[-RECENT_ROWS:][::-1])

        if exit_code is not None and drained:
            self.finished = True
            self.timer.stop()
            if self.close_requested:
                self.close()
            elif exit_code == 0:
                self.status.setText("Collection stopped")
            else:
                self.status.setText(f"Collection or calculation error. See {self.log_path}")
        elif not self.stop_requested.is_set() and any(self.histories.values()):
            self.status.setText("Live | Last 60s | UTC")


def update_calculations(table: QTableWidget, entries: list[IndicatorResult]) -> None:
    table.setRowCount(len(entries))
    for row, entry in enumerate(entries):
        clock = datetime.fromtimestamp(entry.timestamp_ms // 1_000, UTC)
        timestamp = f"{clock:%H:%M:%S}.{entry.timestamp_ms % 1_000:03d}"
        buy, sell = f"{entry.buy:.9g}", f"{entry.sell:.9g}"
        formula = f"({buy} - {sell}) / ({buy} + {sell})"
        result = f"{entry.imbalance:+.6f}" if isfinite(entry.imbalance) else "NaN"
        formula_item = QTableWidgetItem(formula)
        formula_item.setToolTip(formula)
        value_item = QTableWidgetItem(result)
        value_item.setTextAlignment(Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter)
        if entry.imbalance > 0:
            value_item.setForeground(QBrush(QColor("#86efac")))
        elif entry.imbalance < 0:
            value_item.setForeground(QBrush(QColor("#fda4af")))
        table.setItem(row, 0, QTableWidgetItem(timestamp))
        table.setItem(row, 1, formula_item)
        table.setItem(row, 2, value_item)
