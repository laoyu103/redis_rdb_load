import datetime
import sys
import time
import traceback
from dataclasses import dataclass

from PySide6.QtCore import Qt, QThread, Signal
from PySide6.QtGui import QFont
from PySide6.QtWidgets import (
    QApplication,
    QFileDialog,
    QGroupBox,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QMessageBox,
    QPushButton,
    QProgressBar,
    QPlainTextEdit,
    QVBoxLayout,
    QWidget,
)

try:
    import redis
except ImportError:  # pragma: no cover
    redis = None

try:
    from rdbtools import RdbCallback, RdbParser
except ImportError:  # pragma: no cover
    RdbCallback = None
    RdbParser = None


@dataclass
class RedisConnectionInfo:
    address: str
    password: str | None


def create_redis_client(conn: RedisConnectionInfo):
    if redis is None:
        raise RuntimeError("redis package is not installed.")
    address = conn.address.strip()
    password = conn.password or None
    if address.startswith("redis://") or address.startswith("rediss://"):
        return redis.Redis.from_url(address, password=password, decode_responses=False)
    if ":" in address:
        host, port_str = address.split(":", 1)
        port = int(port_str)
    else:
        host = address
        port = 6379
    return redis.Redis(host=host, port=port, password=password, decode_responses=False)


class RedisLoadCallback(RdbCallback):
    def __init__(self, client, log_func, progress_func=None, batch_size=500):
        super().__init__(string_escape=None)
        self.client = client
        self.log = log_func
        self.progress = progress_func
        self.batch_size = batch_size
        self.pipe = self.client.pipeline()
        self.pending = 0
        self._expiry_by_key = {}
        self._keys_imported = 0

    def _maybe_flush(self):
        if self.pending >= self.batch_size:
            self.pipe.execute()
            self.pending = 0

    def _apply_expiry(self, key, expiry):
        if expiry is None:
            return
        if isinstance(expiry, datetime.datetime):
            expiry = int(expiry.timestamp() * 1000)
        now_ms = int(time.time() * 1000)
        if expiry > 1_000_000_000_000:
            self.pipe.pexpireat(key, expiry)
        elif expiry > 1_000_000_000:
            self.pipe.expireat(key, expiry)
        elif expiry > 0:
            if expiry > now_ms:
                self.pipe.pexpireat(key, expiry)
            else:
                self.pipe.expire(key, int(expiry))

    def set(self, key, value, expiry, info):
        self.pipe.set(key, value)
        self._apply_expiry(key, expiry)
        self.pending += 1
        self._maybe_flush()
        self._record_key_done()

    def start_hash(self, key, length, expiry, info):
        self._expiry_by_key[key] = expiry

    def hset(self, key, field, value):
        self.pipe.hset(key, field, value)
        self.pending += 1
        self._maybe_flush()

    def end_hash(self, key):
        self._apply_expiry(key, self._expiry_by_key.pop(key, None))
        self._record_key_done()

    def start_list(self, key, length, expiry, info):
        self._expiry_by_key[key] = expiry

    def rpush(self, key, value):
        self.pipe.rpush(key, value)
        self.pending += 1
        self._maybe_flush()

    def end_list(self, key):
        self._apply_expiry(key, self._expiry_by_key.pop(key, None))
        self._record_key_done()

    def start_set(self, key, cardinality, expiry, info):
        self._expiry_by_key[key] = expiry

    def sadd(self, key, member):
        self.pipe.sadd(key, member)
        self.pending += 1
        self._maybe_flush()

    def end_set(self, key):
        self._apply_expiry(key, self._expiry_by_key.pop(key, None))
        self._record_key_done()

    def start_sorted_set(self, key, length, expiry, info):
        self._expiry_by_key[key] = expiry

    def zadd(self, key, score, member):
        self.pipe.zadd(key, {member: score})
        self.pending += 1
        self._maybe_flush()

    def end_sorted_set(self, key):
        self._apply_expiry(key, self._expiry_by_key.pop(key, None))
        self._record_key_done()

    def start_module(self, key, module_name, expiry, info):
        self.log(f"Skipping module key {key!r} (module={module_name!r}).")

    def handle_module_data(self, key, op_code, data):
        return

    def end_module(self, key):
        self._record_key_done()
        return

    def end_rdb(self):
        if self.pending:
            self.pipe.execute()
            self.pending = 0

    def _record_key_done(self):
        self._keys_imported += 1
        if self.progress:
            self.progress(self._keys_imported)


class RdbKeyCountCallback(RdbCallback):
    def __init__(self):
        super().__init__(string_escape=None)
        self.total_keys = 0

    def set(self, key, value, expiry, info):
        self.total_keys += 1

    def end_hash(self, key):
        self.total_keys += 1

    def end_list(self, key):
        self.total_keys += 1

    def end_set(self, key):
        self.total_keys += 1

    def end_sorted_set(self, key):
        self.total_keys += 1

    def end_module(self, key):
        self.total_keys += 1


class ImportWorker(QThread):
    log = Signal(str)
    progress_range = Signal(int, int)
    progress_value = Signal(int)
    finished = Signal(bool, str)

    def __init__(self, conn_info: RedisConnectionInfo, rdb_paths: list[str]):
        super().__init__()
        self.conn_info = conn_info
        self.rdb_paths = rdb_paths

    def run(self):
        try:
            if RdbParser is None or RdbCallback is None:
                raise RuntimeError("rdbtools package is not installed.")
            self.log.emit("Counting keys...")
            self.progress_range.emit(0, 0)
            total_keys = 0
            for rdb_path in self.rdb_paths:
                self.log.emit(f"Counting keys for: {rdb_path}")
                count_callback = RdbKeyCountCallback()
                RdbParser(count_callback).parse(rdb_path)
                total_keys += count_callback.total_keys
            total_keys = max(total_keys, 1)
            self.log.emit(f"Total keys: {total_keys}")
            self.progress_range.emit(0, total_keys)
            self.progress_value.emit(0)

            client = create_redis_client(self.conn_info)

            def on_progress(value: int):
                self.progress_value.emit(value)

            callback = RedisLoadCallback(client, self.log.emit, on_progress)
            parser = RdbParser(callback)
            for rdb_path in self.rdb_paths:
                self.log.emit(f"Parsing RDB file: {rdb_path}")
                parser.parse(rdb_path)
            # self.log.emit("Import completed.")
            self.finished.emit(True, "Import completed.")
        except Exception as exc:
            details = traceback.format_exc()
            self.log.emit(details)
            self.finished.emit(False, str(exc))


class MainWindow(QWidget):
    def __init__(self):
        super().__init__()
        self.setWindowTitle("Redis RDB Importer")
        self.setMinimumSize(980, 600)

        self.conn_info = None
        self.redis_client = None
        self.worker = None
        self.selected_rdb_files = []

        main_layout = QHBoxLayout(self)

        left_panel = QVBoxLayout()
        right_panel = QVBoxLayout()

        main_layout.addLayout(left_panel, 3)
        main_layout.addLayout(right_panel, 4)

        self._build_connection_group(left_panel)
        self._build_actions_group(left_panel)
        left_panel.addStretch(1)

        self.log_view = QPlainTextEdit()
        self.log_view.setReadOnly(True)
        self.log_view.setStyleSheet(
            "background-color: #0b0b0b; color: #f1f1f1; border-radius: 8px;"
        )
        self.log_view.setFont(QFont("Consolas", 10))
        right_panel.addWidget(QLabel("Logs"))
        right_panel.addWidget(self.log_view, 1)

        self._set_enabled_actions(False)

    def _build_connection_group(self, parent_layout):
        group = QGroupBox("Connection")
        layout = QVBoxLayout(group)

        self.address_input = QLineEdit()
        self.address_input.setPlaceholderText("127.0.0.1:6379 or redis://host:6379/0")
        layout.addWidget(QLabel("Redis Address"))
        layout.addWidget(self.address_input)

        self.password_input = QLineEdit()
        self.password_input.setPlaceholderText("Password (optional)")
        self.password_input.setEchoMode(QLineEdit.Password)
        layout.addWidget(QLabel("Password"))
        layout.addWidget(self.password_input)

        self.connect_button = QPushButton("Connect")
        self.connect_button.clicked.connect(self.on_connect)
        layout.addWidget(self.connect_button)

        self.status_label = QLabel("Not connected")
        self.status_label.setStyleSheet("color: #b00020;")
        layout.addWidget(self.status_label)

        parent_layout.addWidget(group)

    def _build_actions_group(self, parent_layout):
        group = QGroupBox("Actions")
        layout = QVBoxLayout(group)

        self.rdb_path_input = QLineEdit()
        self.rdb_path_input.setPlaceholderText("Select .rdb file(s)")
        self.browse_button = QPushButton("Browse")
        self.browse_button.clicked.connect(self.on_browse)

        browse_layout = QHBoxLayout()
        browse_layout.addWidget(self.rdb_path_input, 1)
        browse_layout.addWidget(self.browse_button)

        layout.addWidget(QLabel("RDB File"))
        layout.addLayout(browse_layout)

        self.import_button = QPushButton("Import RDB")
        self.import_button.clicked.connect(self.on_import)
        layout.addWidget(self.import_button)

        self.progress_label = QLabel("Progress: -")
        self.progress_bar = QProgressBar()
        self.progress_bar.setRange(0, 100)
        self.progress_bar.setValue(0)
        layout.addWidget(self.progress_label)
        layout.addWidget(self.progress_bar)

        self.clear_button = QPushButton("Clear Database")
        self.clear_button.clicked.connect(self.on_clear_db)
        layout.addWidget(self.clear_button)

        parent_layout.addWidget(group)

    def _set_enabled_actions(self, enabled: bool):
        self.import_button.setEnabled(enabled)
        self.clear_button.setEnabled(enabled)
        self.browse_button.setEnabled(enabled)
        self.rdb_path_input.setEnabled(enabled)

    def log(self, message: str):
        timestamp = time.strftime("%H:%M:%S")
        self.log_view.appendPlainText(f"[{timestamp}] {message}")

    def on_connect(self):
        address = self.address_input.text().strip()
        if not address:
            QMessageBox.warning(self, "Missing address", "Please enter Redis address.")
            return
        self.log("Connecting to Redis...")
        self.conn_info = RedisConnectionInfo(
            address=address, password=self.password_input.text().strip() or None
        )
        try:
            self.redis_client = create_redis_client(self.conn_info)
            self.redis_client.ping()
            self.status_label.setText("Connected")
            self.status_label.setStyleSheet("color: #2e7d32;")
            self.log("Connection successful.")
            self._set_enabled_actions(True)
            self.connect_button.setText("Connected")
            self.connect_button.setEnabled(False)
        except Exception as exc:
            self.status_label.setText("Connection failed")
            self.status_label.setStyleSheet("color: #b00020;")
            self.log(f"Connection failed: {exc}")
            self._set_enabled_actions(False)
            self.connect_button.setText("Connect")
            self.connect_button.setEnabled(True)

    def on_browse(self):
        paths, _ = QFileDialog.getOpenFileNames(
            self, "Select RDB file(s)", "", "RDB Files (*.rdb);;All Files (*)"
        )
        if paths:
            self.selected_rdb_files = paths
            self.rdb_path_input.setText("; ".join(paths))

    def _get_rdb_paths_from_input(self):
        if self.selected_rdb_files:
            return self.selected_rdb_files
        raw = self.rdb_path_input.text().strip()
        if not raw:
            return []
        parts = [p.strip() for p in raw.replace("\n", ";").split(";")]
        return [p for p in parts if p]

    def on_import(self):
        if not self.conn_info:
            QMessageBox.warning(self, "Not connected", "Please connect first.")
            return
        rdb_paths = self._get_rdb_paths_from_input()
        if not rdb_paths:
            QMessageBox.warning(self, "Missing file", "Please select RDB file(s).")
            return
        self.import_button.setEnabled(False)
        self.clear_button.setEnabled(False)
        self.log(f"Starting import for {len(rdb_paths)} file(s).")
        self.progress_bar.setRange(0, 0)
        self.progress_label.setText("Progress: counting keys...")
        self.worker = ImportWorker(self.conn_info, rdb_paths)
        self.worker.log.connect(self.log)
        self.worker.progress_range.connect(self.on_progress_range)
        self.worker.progress_value.connect(self.on_progress_value)
        self.worker.finished.connect(self.on_import_finished)
        self.worker.start()

    def on_import_finished(self, success: bool, message: str):
        if success:
            self.log(message)
        else:
            QMessageBox.critical(self, "Import failed", message)
            self.log(f"Import failed: {message}")
        self.import_button.setEnabled(True)
        self.clear_button.setEnabled(True)
        if self.progress_bar.maximum() > 0:
            self.progress_bar.setValue(self.progress_bar.maximum())
            self.progress_label.setText(
                f"Progress: {self.progress_bar.maximum()}/{self.progress_bar.maximum()}"
            )

    def on_clear_db(self):
        if not self.redis_client:
            QMessageBox.warning(self, "Not connected", "Please connect first.")
            return
        confirm = QMessageBox.question(
            self,
            "Confirm clear",
            "This will delete all keys in the selected database. Continue?",
        )
        if confirm != QMessageBox.Yes:
            return
        try:
            self.redis_client.flushdb()
            self.log("Database cleared.")
        except Exception as exc:
            self.log(f"Clear failed: {exc}")
            QMessageBox.critical(self, "Clear failed", str(exc))

    def on_progress_range(self, minimum: int, maximum: int):
        self.progress_bar.setRange(minimum, maximum)
        if maximum == 0:
            self.progress_label.setText("Progress: counting keys...")
        else:
            self.progress_label.setText(f"Progress: 0/{maximum}")

    def on_progress_value(self, value: int):
        self.progress_bar.setValue(value)
        maximum = self.progress_bar.maximum()
        if maximum > 0:
            self.progress_label.setText(f"Progress: {value}/{maximum}")


def apply_styles(app: QApplication):
    app.setStyle("Fusion")
    app.setFont(QFont("Segoe UI", 10))
    app.setStyleSheet(
        """
        QWidget { background-color: #f5f6fa; color: #1f1f1f; }
        QGroupBox { border: 1px solid #d0d4db; border-radius: 8px; margin-top: 12px; }
        QGroupBox::title { subcontrol-origin: margin; left: 12px; padding: 0 4px; }
        QLineEdit { background-color: #ffffff; border: 1px solid #c8ccd3; border-radius: 6px; padding: 6px; }
        QPushButton { background-color: #2d6cdf; color: #ffffff; border-radius: 6px; padding: 8px; }
        QPushButton:disabled { background-color: #a8b7d9; }
        QPushButton:hover { background-color: #1f5dc6; }
        QProgressBar { border: 1px solid #c8ccd3; border-radius: 7px; background-color: #ffffff; text-align: center; height: 18px; }
        QProgressBar::chunk { background-color: #2d6cdf; border-radius: 7px; margin: 1px; }
        QLabel { font-weight: 500; }
        """
    )


def main():
    app = QApplication(sys.argv)
    apply_styles(app)
    window = MainWindow()
    window.show()
    sys.exit(app.exec())


if __name__ == "__main__":
    main()
