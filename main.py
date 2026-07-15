import json
import os
import queue
import sqlite3
import subprocess
import sys
import threading
import time
import webbrowser
import uuid
from dataclasses import asdict, dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from multiprocessing import Pipe, Process, freeze_support
from pathlib import Path
from urllib.parse import urlparse


APP_NAME = "PurePythonMT5Copier"
MAX_MASTERS = 5
HTTP_PORT = 8766
MAGIC = 260714
ROOT = Path(sys.executable).resolve().parent if getattr(sys, "frozen", False) else Path(__file__).resolve().parent
CONFIG_PATH = ROOT / "config.json"
DATA_DIR = ROOT / "data"
DB_PATH = DATA_DIR / "copier.sqlite"
COMMON_FILES = Path(os.environ.get("APPDATA", ".")) / "MetaQuotes" / "Terminal" / "Common" / "Files"
ASYNC_CLOSE_DIR = COMMON_FILES / APP_NAME / "async_close"
ASYNC_CLOSE_REQUESTS = ASYNC_CLOSE_DIR / "requests"
ASYNC_CLOSE_ACKS = ASYNC_CLOSE_DIR / "acks"
LOG_LINES = []
CORE = None


@dataclass
class Terminal:
    pid: int | None
    exe: str
    data_dir: str
    account: str = "unknown"
    server: str = "unknown server"

    @property
    def running(self):
        return self.pid is not None

    @property
    def label(self):
        status = f"PID {self.pid}" if self.pid else "not running"
        broker = Path(self.exe).parent.name if self.exe else "MT5"
        return f"{status} | {broker} | account {self.account} | {self.server}"


def worker_main(conn, terminal):
    try:
        import numpy  # noqa: F401 - required by MetaTrader5 binary extension in frozen builds.
        import MetaTrader5 as mt5
    except Exception as exc:
        conn.send({"type": "ready", "ok": False, "error": f"MetaTrader5 import failed: {exc}"})
        while True:
            msg = conn.recv()
            if msg.get("cmd") == "shutdown":
                return
            conn.send({"id": msg.get("id"), "ok": False, "error": f"MetaTrader5 import failed: {exc}"})

    exe = terminal.get("exe") or ""
    initialized = False

    def init():
        nonlocal initialized
        if initialized:
            return True, ""
        kwargs = {}
        if exe and Path(exe).exists():
            kwargs["path"] = exe
        if not mt5.initialize(**kwargs):
            return False, str(mt5.last_error())
        initialized = True
        return True, ""

    def account_info():
        ok, err = init()
        if not ok:
            return {"ok": False, "error": err}
        info = mt5.account_info()
        if info is None:
            return {"ok": False, "error": str(mt5.last_error())}
        return {"ok": True, "account": int(info.login), "server": str(info.server), "name": str(info.name)}

    def side_from_position(pos):
        return "buy" if pos.type == mt5.POSITION_TYPE_BUY else "sell"

    def positions_snapshot():
        ok, err = init()
        if not ok:
            return {"ok": False, "error": err}
        info = mt5.account_info()
        positions = mt5.positions_get()
        if positions is None:
            return {"ok": False, "error": str(mt5.last_error())}
        data = []
        for pos in positions:
            data.append({
                "ticket": int(pos.ticket),
                "symbol": str(pos.symbol),
                "side": side_from_position(pos),
                "volume": float(pos.volume),
                "magic": int(pos.magic),
                "time": int(pos.time),
                "comment": str(pos.comment),
            })
        return {
            "ok": True,
            "account": int(info.login) if info else int(terminal.get("account") or 0),
            "positions": data,
        }

    def resolve_symbol(symbol):
        if mt5.symbol_select(symbol, True):
            return symbol
        symbols = mt5.symbols_get()
        if symbols:
            wanted = symbol.upper()
            for item in symbols:
                candidate = item.name
                cup = candidate.upper()
                if wanted in cup or cup in wanted:
                    if mt5.symbol_select(candidate, True):
                        return candidate
        return ""

    def find_position_by_comment(comment, symbol):
        positions = mt5.positions_get(symbol=symbol)
        if positions is None:
            return None
        for pos in positions:
            if str(pos.comment) == comment:
                return pos
        return None

    def tick_price(symbol, order_type):
        tick = mt5.symbol_info_tick(symbol)
        if tick is None:
            return 0.0
        return float(tick.ask if order_type == mt5.ORDER_TYPE_BUY else tick.bid)

    def filling_candidates():
        values = []
        for name in ("ORDER_FILLING_IOC", "ORDER_FILLING_FOK", "ORDER_FILLING_RETURN"):
            value = getattr(mt5, name, None)
            if value is not None and value not in values:
                values.append(value)
        return values or [mt5.ORDER_FILLING_IOC]

    def order_send(request):
        result = mt5.order_send(request)
        if result is None:
            return {"ok": False, "error": str(mt5.last_error()), "retcode": 0}
        ok = result.retcode in (mt5.TRADE_RETCODE_DONE, getattr(mt5, "TRADE_RETCODE_PLACED", -1))
        return {
            "ok": bool(ok),
            "retcode": int(result.retcode),
            "message": str(result.comment),
            "order": int(getattr(result, "order", 0) or 0),
            "deal": int(getattr(result, "deal", 0) or 0),
        }

    def open_position(cmd):
        ok, err = init()
        if not ok:
            return {"ok": False, "error": err}
        symbol = resolve_symbol(cmd["symbol"])
        if not symbol:
            return {"ok": False, "error": f"symbol not found: {cmd['symbol']}"}
        comment = cmd["comment"]
        existing = find_position_by_comment(comment, symbol)
        if existing is not None:
            return {"ok": True, "slave_ticket": int(existing.ticket), "message": "already open"}
        order_type = mt5.ORDER_TYPE_BUY if cmd["side"] == "buy" else mt5.ORDER_TYPE_SELL
        base_request = {
            "action": mt5.TRADE_ACTION_DEAL,
            "symbol": symbol,
            "volume": float(cmd["volume"]),
            "type": order_type,
            "price": tick_price(symbol, order_type),
            "deviation": int(cmd.get("deviation_points", 20)),
            "magic": MAGIC,
            "comment": comment,
            "type_time": mt5.ORDER_TIME_GTC,
        }
        result = None
        messages = []
        for filling in filling_candidates():
            request = dict(base_request)
            request["type_filling"] = filling
            result = order_send(request)
            if result["ok"]:
                break
            messages.append(f"fill={filling}: {result.get('error') or result.get('message') or result.get('retcode')}")
        if result is not None and not result["ok"] and messages:
            result["message"] = "; ".join(messages)
        if not result["ok"]:
            return result
        time.sleep(0.15)
        opened = find_position_by_comment(comment, symbol)
        result["slave_ticket"] = int(opened.ticket) if opened is not None else int(result.get("order") or 0)
        return result

    def close_volume(position, volume, deviation):
        order_type = mt5.ORDER_TYPE_SELL if position.type == mt5.POSITION_TYPE_BUY else mt5.ORDER_TYPE_BUY
        base_request = {
            "action": mt5.TRADE_ACTION_DEAL,
            "symbol": position.symbol,
            "volume": min(float(volume), float(position.volume)),
            "type": order_type,
            "position": int(position.ticket),
            "price": tick_price(position.symbol, order_type),
            "deviation": int(deviation),
            "magic": MAGIC,
            "comment": "COPY_CLOSE",
            "type_time": mt5.ORDER_TIME_GTC,
        }
        result = None
        messages = []
        for filling in filling_candidates():
            request = dict(base_request)
            request["type_filling"] = filling
            result = order_send(request)
            if result["ok"]:
                break
            messages.append(f"fill={filling}: {result.get('error') or result.get('message') or result.get('retcode')}")
        if result is not None and not result["ok"] and messages:
            result["message"] = "; ".join(messages)
        return result

    def close_position(cmd):
        ok, err = init()
        if not ok:
            return {"ok": False, "error": err}
        ticket = int(cmd["slave_ticket"])
        positions = mt5.positions_get(ticket=ticket)
        if not positions:
            return {"ok": True, "message": "already closed"}
        return close_volume(positions[0], float(positions[0].volume), int(cmd.get("deviation_points", 20)))

    def position_status(cmd):
        ok, err = init()
        if not ok:
            return {"ok": False, "error": err}
        ticket = int(cmd["slave_ticket"])
        positions = mt5.positions_get(ticket=ticket)
        if not positions:
            return {"ok": True, "exists": False, "volume": 0.0}
        pos = positions[0]
        return {
            "ok": True,
            "exists": True,
            "volume": float(pos.volume),
            "symbol": str(pos.symbol),
            "side": side_from_position(pos),
        }

    def partial_close(cmd):
        ok, err = init()
        if not ok:
            return {"ok": False, "error": err}
        ticket = int(cmd["slave_ticket"])
        positions = mt5.positions_get(ticket=ticket)
        if not positions:
            return {"ok": True, "message": "already closed"}
        return close_volume(positions[0], float(cmd["volume"]), int(cmd.get("deviation_points", 20)))

    def bulk_close(cmd):
        ok, err = init()
        if not ok:
            return {"ok": False, "error": err, "items": []}
        results = []
        for item in cmd.get("items", []):
            ticket = int(item["slave_ticket"])
            close_result = close_position({
                "slave_ticket": ticket,
                "deviation_points": int(item.get("deviation_points", 20)),
            })
            results.append({"slave_ticket": ticket, "close": close_result})
        time.sleep(0.03)
        for item in results:
            status = position_status({"slave_ticket": item["slave_ticket"]})
            item["status"] = status
        return {"ok": True, "items": results}

    conn.send({"type": "ready", "ok": True, "terminal": account_info()})
    while True:
        msg = conn.recv()
        cmd = msg.get("cmd")
        try:
            if cmd == "shutdown":
                if initialized:
                    mt5.shutdown()
                return
            if cmd == "account":
                response = account_info()
            elif cmd == "snapshot":
                response = positions_snapshot()
            elif cmd == "open":
                response = open_position(msg)
            elif cmd == "close":
                response = close_position(msg)
            elif cmd == "bulk_close":
                response = bulk_close(msg)
            elif cmd == "position_status":
                response = position_status(msg)
            elif cmd == "partial_close":
                response = partial_close(msg)
            else:
                response = {"ok": False, "error": f"unknown worker command: {cmd}"}
        except Exception as exc:
            response = {"ok": False, "error": str(exc)}
        response["id"] = msg.get("id")
        conn.send(response)


class TerminalWorker:
    def __init__(self, terminal):
        self.terminal = terminal
        self.parent, child = Pipe()
        self.proc = Process(target=worker_main, args=(child, terminal), daemon=True)
        self.seq = 0
        self.request_lock = threading.Lock()
        self.proc.start()
        self.ready = self.parent.recv() if self.parent.poll(10) else {"ok": False, "error": "worker start timeout"}

    def request(self, cmd, **payload):
        with self.request_lock:
            if not self.proc.is_alive():
                return {"ok": False, "error": "worker is not running"}
            self.seq += 1
            payload.update({"id": self.seq, "cmd": cmd})
            self.parent.send(payload)
            if not self.parent.poll(8):
                return {"ok": False, "error": f"{cmd} timeout"}
            return self.parent.recv()

    def stop(self):
        try:
            if self.proc.is_alive():
                with self.request_lock:
                    self.parent.send({"cmd": "shutdown"})
                self.proc.join(2)
        except Exception:
            pass
        if self.proc.is_alive():
            self.proc.terminate()


class CopierCore:
    def __init__(self):
        self.stop_event = threading.Event()
        self.thread = None
        self.close_thread = None
        self.config = {}
        self.lock = threading.Lock()
        self.mappings = {}
        self.open_retry_after = {}
        self.close_queue = queue.Queue()
        self.closing_keys = set()
        self.prev_positions = {}
        self.current_positions = {}
        self.master_accounts = {}
        self.workers = {}
        self.last_backup = 0.0
        self.last_close_poll = 0.0
        self.last_open_poll = 0.0

    def start(self):
        if self.thread and self.thread.is_alive():
            log("Core already running.")
            return
        self.config = load_config()
        ensure_dirs()
        self._load_from_db()
        self._start_workers()
        self.stop_event.clear()
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.close_thread = threading.Thread(target=self._close_dispatcher, daemon=True)
        self.thread.start()
        self.close_thread.start()
        log("Pure Python core started.")

    def stop(self):
        self.stop_event.set()
        if self.close_thread and self.close_thread.is_alive():
            self.close_thread.join(2)
        for worker in list(self.workers.values()):
            worker.stop()
        self.workers = {}
        log("Pure Python core stopped.")

    def _start_workers(self):
        for item in self.config.get("masters", []) + self.config.get("slaves", []):
            if not item.get("enabled", True):
                continue
            tid = item["id"]
            terminal = {"id": tid, "exe": item.get("exe", ""), "data_dir": item.get("data_dir", ""), "account": item.get("account", 0)}
            worker = TerminalWorker(terminal)
            self.workers[tid] = worker
            if worker.ready.get("ok"):
                log(f"Worker ready: {tid}")
            else:
                log(f"Worker error {tid}: {worker.ready.get('error')}")

    def _run(self):
        close_poll_s = max(int(self.config.get("close_poll_ms", self.config.get("poll_ms", 20))), 20) / 1000.0
        open_poll_s = max(int(self.config.get("open_poll_ms", self.config.get("poll_ms", 100))), 20) / 1000.0
        sleep_s = min(close_poll_s, open_poll_s, 0.05)
        while not self.stop_event.is_set():
            try:
                now = time.time()
                if now - self.last_close_poll >= close_poll_s:
                    self.last_close_poll = now
                    self._poll_close_paths()
                if now - self.last_open_poll >= open_poll_s:
                    self.last_open_poll = now
                    self._poll_open_paths()
                if time.time() - self.last_backup > 10:
                    self.last_backup = time.time()
                    self._backup_to_db()
            except Exception as exc:
                log(f"Core loop error: {exc}")
            time.sleep(sleep_s)

    def _read_master_snapshot(self, master):
        mid = master["id"]
        worker = self.workers.get(mid)
        if worker is None:
            return None
        snapshot = worker.request("snapshot")
        if not snapshot.get("ok"):
            log(f"Snapshot error {mid}: {snapshot.get('error')}")
            return None
        account = int(snapshot.get("account") or master.get("account") or 0)
        current = {int(pos["ticket"]): pos for pos in snapshot.get("positions", [])}
        self.master_accounts[mid] = account
        self.current_positions[mid] = current
        return account, current

    def _poll_close_paths(self):
        for master in self.config.get("masters", []):
            if not master.get("enabled", True):
                continue
            mid = master["id"]
            data = self._read_master_snapshot(master)
            if data is None:
                continue
            account, current = data
            self._copy_closes(mid, account, current)

    def _poll_open_paths(self):
        for master in self.config.get("masters", []):
            if not master.get("enabled", True):
                continue
            mid = master["id"]
            data = self._read_master_snapshot(master)
            if data is None:
                continue
            account, current = data
            previous = self.prev_positions.get(mid, {})
            self._copy_opens_and_reductions(mid, account, current, previous)
            self.prev_positions[mid] = current

    def _copy_opens_and_reductions(self, master_id, master_account, current, previous):
        for ticket, pos in current.items():
            mkey = f"{master_id}|{master_account}|{ticket}"
            for slave in self.config.get("slaves", []):
                if not self._slave_accepts(slave, master_id):
                    continue
                sid = slave["id"]
                sticket = self._get_mapping(mkey, sid)
                if sticket is None:
                    self._open_slave(slave, master_id, master_account, ticket, pos)
                    continue
                prev = previous.get(ticket)
                if prev is not None:
                    delta = round(float(prev.get("volume", 0.0)) - float(pos.get("volume", 0.0)), 8)
                    if delta > 0:
                        self._partial_close_slave(slave, master_id, master_account, ticket, sticket, delta)

    def _copy_closes(self, master_id, master_account, current):
        active_keys = {f"{master_id}|{master_account}|{ticket}" for ticket in current}
        prefix = f"{master_id}|{master_account}|"
        with self.lock:
            mapping_items = [(mkey, dict(by_slave)) for mkey, by_slave in self.mappings.items()]
        for mkey, by_slave in mapping_items:
            if not mkey.startswith(prefix) or mkey in active_keys:
                continue
            master_ticket = int(mkey.split("|")[2])
            for slave_id, slave_ticket in list(by_slave.items()):
                slave = self._slave_config(slave_id)
                if slave:
                    self._enqueue_close(slave, master_id, master_account, master_ticket, slave_ticket, reason="master_closed")

    def _enqueue_close(self, slave, master_id, master_account, master_ticket, slave_ticket, reason):
        sid = slave["id"]
        mkey = f"{master_id}|{master_account}|{master_ticket}"
        close_key = f"{mkey}|{sid}|{int(slave_ticket)}"
        with self.lock:
            if close_key in self.closing_keys:
                return
            self.closing_keys.add(close_key)
        self.close_queue.put({
            "close_key": close_key,
            "slave": dict(slave),
            "master_id": master_id,
            "master_account": master_account,
            "master_ticket": master_ticket,
            "slave_ticket": int(slave_ticket),
            "reason": reason,
            "attempt": 1,
        })

    def _close_dispatcher(self):
        while not self.stop_event.is_set() or not self.close_queue.empty():
            try:
                job = self.close_queue.get(timeout=0.05)
            except queue.Empty:
                continue
            jobs = [job]
            time.sleep(0.01)
            while len(jobs) < 100:
                try:
                    jobs.append(self.close_queue.get_nowait())
                except queue.Empty:
                    break
            try:
                grouped = {}
                for item in jobs:
                    grouped.setdefault(item["slave"]["id"], []).append(item)
                for group in grouped.values():
                    if len(group) == 1:
                        self._run_close_job(group[0])
                    else:
                        self._run_bulk_close_jobs(group)
            except Exception as exc:
                log(f"Close dispatcher error: {exc}")
                with self.lock:
                    for item in jobs:
                        self.closing_keys.discard(item.get("close_key"))
            finally:
                for _ in jobs:
                    self.close_queue.task_done()

    def _run_bulk_close_jobs(self, jobs):
        slave = jobs[0]["slave"]
        sid = slave["id"]
        worker = self.workers.get(sid)
        if worker is None:
            with self.lock:
                for job in jobs:
                    self.closing_keys.discard(job["close_key"])
            return

        request_items = [
            {
                "slave_ticket": int(job["slave_ticket"]),
                "deviation_points": int(job["slave"].get("max_slippage_points", 20)),
            }
            for job in jobs
        ]
        if self._run_service_close_jobs(jobs, worker, request_items):
            return

        response = worker.request("bulk_close", items=request_items)
        results = {int(item.get("slave_ticket", 0)): item for item in response.get("items", [])}
        if not response.get("ok"):
            results = {}

        closed_count = 0
        for job in jobs:
            slave_ticket = int(job["slave_ticket"])
            mkey = f"{job['master_id']}|{job['master_account']}|{job['master_ticket']}"
            item = results.get(slave_ticket, {})
            result = item.get("close", {})
            status = item.get("status", {})
            status_ok = status.get("ok")
            still_open = (not status_ok) or bool(status.get("exists"))

            if result.get("ok") and status_ok and not still_open:
                self._delete_mapping(mkey, sid)
                with self.lock:
                    self.closing_keys.discard(job["close_key"])
                closed_count += 1
                continue

            attempt = int(job.get("attempt", 1))
            if attempt < 5 and still_open:
                job["attempt"] = attempt + 1
                self.close_queue.put(job)
                continue

            with self.lock:
                self.closing_keys.discard(job["close_key"])
            detail = (
                response.get("error")
                or result.get("error")
                or result.get("message")
                or status.get("error")
                or "still open"
            )
            log(f"Close failed {mkey} -> {sid}:{slave_ticket}: {detail}")

        if closed_count:
            log(f"Bulk closed {closed_count}/{len(jobs)} positions on {sid}")

    def _run_service_close_jobs(self, jobs, worker, request_items):
        batch_id = f"{int(time.time() * 1000)}_{uuid.uuid4().hex[:10]}"
        try:
            ASYNC_CLOSE_REQUESTS.mkdir(parents=True, exist_ok=True)
            ASYNC_CLOSE_ACKS.mkdir(parents=True, exist_ok=True)
            request_path = ASYNC_CLOSE_REQUESTS / f"{batch_id}.csv"
            temp_path = ASYNC_CLOSE_REQUESTS / f"{batch_id}.tmp"
            ack_path = ASYNC_CLOSE_ACKS / f"{batch_id}.ack"
            lines = [f"{item['slave_ticket']};{item['deviation_points']}" for item in request_items]
            temp_path.write_text("\n".join(lines) + "\n", encoding="ascii")
            os.replace(temp_path, request_path)
        except Exception as exc:
            log(f"Async close service command failed: {exc}")
            return False

        deadline = time.time() + 0.15
        while time.time() < deadline:
            if ack_path.exists():
                break
            time.sleep(0.01)
        if not ack_path.exists():
            try:
                request_path.unlink(missing_ok=True)
            except Exception:
                pass
            return False
        try:
            ack_path.unlink(missing_ok=True)
        except Exception:
            pass

        time.sleep(0.20)
        sid = jobs[0]["slave"]["id"]
        closed_count = 0
        fallback_jobs = []
        for job in jobs:
            slave_ticket = int(job["slave_ticket"])
            mkey = f"{job['master_id']}|{job['master_account']}|{job['master_ticket']}"
            status = worker.request("position_status", slave_ticket=slave_ticket)
            status_ok = status.get("ok")
            still_open = (not status_ok) or bool(status.get("exists"))
            if status_ok and not still_open:
                self._delete_mapping(mkey, sid)
                with self.lock:
                    self.closing_keys.discard(job["close_key"])
                closed_count += 1
            else:
                fallback_jobs.append(job)

        if closed_count:
            log(f"Async service closed {closed_count}/{len(jobs)} positions on {sid}")
        if not fallback_jobs:
            return True

        response = worker.request("bulk_close", items=[
            {
                "slave_ticket": int(job["slave_ticket"]),
                "deviation_points": int(job["slave"].get("max_slippage_points", 20)),
            }
            for job in fallback_jobs
        ])
        results = {int(item.get("slave_ticket", 0)): item for item in response.get("items", [])}
        for job in fallback_jobs:
            slave_ticket = int(job["slave_ticket"])
            mkey = f"{job['master_id']}|{job['master_account']}|{job['master_ticket']}"
            item = results.get(slave_ticket, {})
            result = item.get("close", {})
            status = item.get("status", {})
            status_ok = status.get("ok")
            still_open = (not status_ok) or bool(status.get("exists"))
            if result.get("ok") and status_ok and not still_open:
                self._delete_mapping(mkey, sid)
                with self.lock:
                    self.closing_keys.discard(job["close_key"])
            else:
                attempt = int(job.get("attempt", 1))
                if attempt < 5 and still_open:
                    job["attempt"] = attempt + 1
                    self.close_queue.put(job)
                else:
                    with self.lock:
                        self.closing_keys.discard(job["close_key"])
                    detail = result.get("error") or result.get("message") or status.get("error") or "still open"
                    log(f"Close failed {mkey} -> {sid}:{slave_ticket}: {detail}")
        return True

    def _run_close_job(self, job):
        slave = job["slave"]
        sid = slave["id"]
        worker = self.workers.get(sid)
        if worker is None:
            with self.lock:
                self.closing_keys.discard(job["close_key"])
            return

        slave_ticket = int(job["slave_ticket"])
        mkey = f"{job['master_id']}|{job['master_account']}|{job['master_ticket']}"
        result = worker.request("close", slave_ticket=slave_ticket, deviation_points=slave.get("max_slippage_points", 20))
        time.sleep(0.03)
        status = worker.request("position_status", slave_ticket=slave_ticket)
        status_ok = status.get("ok")
        still_open = (not status_ok) or bool(status.get("exists"))

        if result.get("ok") and status_ok and not still_open:
            self._delete_mapping(mkey, sid)
            with self.lock:
                self.closing_keys.discard(job["close_key"])
            log(f"Closed {mkey} -> {sid}:{slave_ticket}")
            return

        attempt = int(job.get("attempt", 1))
        if attempt < 5 and still_open:
            job["attempt"] = attempt + 1
            time.sleep(min(0.05 * attempt, 0.25))
            self.close_queue.put(job)
            return

        with self.lock:
            self.closing_keys.discard(job["close_key"])
        detail = result.get("error") or result.get("message") or status.get("error") or "still open"
        log(f"Close failed {mkey} -> {sid}:{slave_ticket}: {detail}")

    def _open_slave(self, slave, master_id, master_account, master_ticket, pos):
        sid = slave["id"]
        worker = self.workers.get(sid)
        if worker is None:
            return
        mkey = f"{master_id}|{master_account}|{master_ticket}"
        retry_key = f"{mkey}|{sid}"
        if time.time() < self.open_retry_after.get(retry_key, 0.0):
            return
        symbol = self._map_symbol(master_id, pos.get("symbol", ""))
        side = self._copied_side(pos.get("side", ""), slave)
        volume = self._normalize_lot(float(pos.get("volume", 0.0)), slave)
        comment = f"COPY:{master_id}:{master_ticket}"
        result = worker.request(
            "open",
            symbol=symbol,
            side=side,
            volume=volume,
            comment=comment,
            deviation_points=slave.get("max_slippage_points", 20),
        )
        if result.get("ok") and int(result.get("slave_ticket") or 0) > 0:
            self.open_retry_after.pop(retry_key, None)
            self._save_mapping(mkey, sid, int(result["slave_ticket"]))
            log(f"Opened {mkey} -> {sid}:{result['slave_ticket']}")
        else:
            self.open_retry_after[retry_key] = time.time() + 5.0
            log(f"Open failed {master_id}:{master_ticket} -> {sid}: {result.get('error') or result.get('message')}")

    def _close_slave(self, slave, master_id, master_account, master_ticket, slave_ticket):
        sid = slave["id"]
        worker = self.workers.get(sid)
        if worker is None:
            return
        result = worker.request("close", slave_ticket=int(slave_ticket), deviation_points=slave.get("max_slippage_points", 20))
        mkey = f"{master_id}|{master_account}|{master_ticket}"
        if result.get("ok"):
            self._delete_mapping(mkey, sid)
            log(f"Closed {mkey} -> {sid}:{slave_ticket}")
        else:
            log(f"Close failed {mkey} -> {sid}:{slave_ticket}: {result.get('error') or result.get('message')}")

    def _partial_close_slave(self, slave, master_id, master_account, master_ticket, slave_ticket, master_delta):
        sid = slave["id"]
        worker = self.workers.get(sid)
        if worker is None:
            return
        volume = self._normalize_lot(master_delta, slave)
        result = worker.request(
            "partial_close",
            slave_ticket=int(slave_ticket),
            volume=volume,
            deviation_points=slave.get("max_slippage_points", 20),
        )
        mkey = f"{master_id}|{master_account}|{master_ticket}"
        if result.get("ok"):
            log(f"Partial close {mkey} -> {sid}:{slave_ticket} volume={volume}")
        else:
            log(f"Partial close failed {mkey}: {result.get('error') or result.get('message')}")

    def _slave_accepts(self, slave, master_id):
        return slave.get("enabled", True) and master_id in slave.get("allowed_masters", [])

    def _slave_config(self, slave_id):
        for slave in self.config.get("slaves", []):
            if slave.get("id") == slave_id:
                return slave
        return None

    def _map_symbol(self, master_id, symbol):
        for item in self.config.get("symbol_map", []):
            item_master_id = item.get("master_id", "")
            if item_master_id and item_master_id != master_id:
                continue
            if item.get("master", "").upper() == symbol.upper():
                return item.get("slave", symbol)
        for item in self.config.get("symbol_map", []):
            if item.get("master_id", ""):
                continue
            if item.get("master", "").upper() == symbol.upper():
                return item.get("slave", symbol)
        return symbol

    def _normalize_lot(self, master_lot, slave):
        mode = slave.get("lot_mode", "multiplier")
        if mode == "same":
            return master_lot
        if mode == "fixed":
            return float(slave.get("fixed_lot", 0.01))
        return master_lot * float(slave.get("lot_multiplier", 1.0))

    def _copied_side(self, side, slave):
        s = (side or "").lower()
        if slave.get("reverse_direction"):
            return "sell" if s == "buy" else ("buy" if s == "sell" else s)
        return s

    def _get_mapping(self, master_key, slave_id):
        with self.lock:
            by_slave = self.mappings.get(master_key)
            return None if by_slave is None else by_slave.get(slave_id)

    def _save_mapping(self, master_key, slave_id, slave_ticket):
        with self.lock:
            self.mappings.setdefault(master_key, {})[slave_id] = slave_ticket

    def _delete_mapping(self, master_key, slave_id):
        with self.lock:
            by_slave = self.mappings.get(master_key)
            if by_slave is None:
                return
            by_slave.pop(slave_id, None)
            if not by_slave:
                self.mappings.pop(master_key, None)

    def _backup_to_db(self):
        try:
            with self.lock:
                mapping_items = [(mkey, dict(by_slave)) for mkey, by_slave in self.mappings.items()]
            with sqlite3.connect(DB_PATH) as db:
                db.execute("delete from mappings")
                for mkey, by_slave in mapping_items:
                    for sid, st in by_slave.items():
                        db.execute(
                            "insert into mappings(master_key,slave_id,slave_ticket) values(?,?,?)",
                            (mkey, sid, str(st)),
                        )
                db.commit()
        except Exception as exc:
            log(f"DB backup error: {exc}")

    def _load_from_db(self):
        with sqlite3.connect(DB_PATH) as db:
            db.execute(
                "create table if not exists mappings(master_key text, slave_id text, slave_ticket text, primary key(master_key, slave_id))"
            )
            rows = db.execute("select master_key, slave_id, slave_ticket from mappings").fetchall()
        for mkey, sid, st in rows:
            try:
                with self.lock:
                    self.mappings.setdefault(mkey, {})[sid] = int(st)
            except (TypeError, ValueError):
                pass
        if rows:
            log(f"Loaded {len(rows)} mappings from DB")


HTML = r"""<!doctype html>
<html><head><meta charset="utf-8"><title>Pure Python MT5 Copier</title>
<style>
:root{--blue:#155eef;--ink:#172033;--muted:#667085;--line:#d8dee8;--panel:#fff;--bg:#eef3f8}
*{box-sizing:border-box}body{font-family:Segoe UI,Arial,sans-serif;margin:0;background:var(--bg);color:var(--ink)}
header{display:flex;gap:8px;align-items:center;padding:12px 16px;border-bottom:1px solid var(--line);background:#fff;position:sticky;top:0;z-index:2}
h1{font-size:20px;margin:0 18px 0 0;font-weight:650}.wrap{padding:16px;max-width:1180px}
button{padding:8px 12px;border:1px solid #b9c3d1;background:#fff;border-radius:6px;cursor:pointer;color:#172033;font-weight:500}
button:hover{border-color:#7ea6ff;background:#f6f9ff}button.primary{background:var(--blue);color:#fff;border-color:var(--blue)}
button.running{background:#15803d;color:#fff;border-color:#15803d}
button.stop-active{background:#b42318;color:#fff;border-color:#b42318}
button:disabled{opacity:.55;cursor:not-allowed}
button:disabled:hover{background:inherit;border-color:inherit}
section{background:var(--panel);border:1px solid var(--line);border-radius:8px;margin-bottom:14px;padding:14px;box-shadow:0 1px 2px rgba(15,23,42,.05)}
label{display:block;font-size:12px;margin:8px 0 5px;color:var(--muted);font-weight:600}
select,input{width:100%;padding:9px 10px;border:1px solid #bdc7d4;border-radius:6px;background:#fff;color:#111827}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:14px}.row{display:grid;grid-template-columns:repeat(4,1fr);gap:12px}
.tabs{display:flex;gap:8px;margin-bottom:10px}.tabs button.active{background:#dceaff;border-color:#7aa7ff;color:#123d9a}.hidden{display:none}
.hint{font-size:12px;color:var(--muted);margin:0 0 8px 0}pre{background:#0f172a;color:#dbeafe;padding:12px;height:240px;overflow:auto;border-radius:8px;border:1px solid #1e293b}
</style></head><body>
<header><h1>Pure Python MT5 Copier</h1><button onclick="refresh()">Refresh</button><button onclick="save()">Save Config</button><button id="startBtn" class="primary" onclick="startCore()">Start Core</button><button id="stopBtn" onclick="stopCore()">Stop Core</button></header>
<div class="wrap">
<div class="tabs"><button id="tabSingle" class="active" onclick="showTab('single')">Single Master</button><button id="tabMulti" onclick="showTab('multi')">Multiple Masters</button></div>
<section id="single"><div class="grid"><div><label>Master terminal</label><select id="singleMaster"></select></div><div><label>Slave terminal</label><select id="singleSlave"></select></div></div></section>
<section id="multi" class="hidden"><p class="hint">Choose only the master slots you need. Leave the rest as Not used.</p><div class="grid">
<div><label>Master 1</label><select id="m0"></select></div><div><label>Master 2</label><select id="m1"></select></div>
<div><label>Master 3</label><select id="m2"></select></div><div><label>Master 4</label><select id="m3"></select></div>
<div><label>Master 5</label><select id="m4"></select></div><div><label>Slave terminal</label><select id="multiSlave"></select></div>
</div></section>
<section id="singleMap"><p class="hint">Single Master uses one optional symbol mapping pair.</p><div class="grid">
<div><label>Master symbol</label><input id="singleSymbolMaster"></div><div><label>Slave symbol</label><input id="singleSymbolSlave"></div>
</div></section>
<section id="multiMap" class="hidden"><p class="hint">Multiple Masters can use one mapping pair per master slot.</p><div class="row">
<div><label>MASTER_1 master symbol</label><input id="multiSymbolMaster0"></div><div><label>MASTER_1 slave symbol</label><input id="multiSymbolSlave0"></div>
<div><label>MASTER_2 master symbol</label><input id="multiSymbolMaster1"></div><div><label>MASTER_2 slave symbol</label><input id="multiSymbolSlave1"></div>
<div><label>MASTER_3 master symbol</label><input id="multiSymbolMaster2"></div><div><label>MASTER_3 slave symbol</label><input id="multiSymbolSlave2"></div>
<div><label>MASTER_4 master symbol</label><input id="multiSymbolMaster3"></div><div><label>MASTER_4 slave symbol</label><input id="multiSymbolSlave3"></div>
<div><label>MASTER_5 master symbol</label><input id="multiSymbolMaster4"></div><div><label>MASTER_5 slave symbol</label><input id="multiSymbolSlave4"></div>
</div></section>
<section><div class="row">
<div><label>Direction mode</label><select id="directionMode"><option value="same">Same direction</option><option value="reverse">Reverse direction</option></select></div>
<div><label>Lot mode</label><select id="lotMode"><option value="multiplier">Multiplier</option><option value="same">Same lot</option><option value="fixed">Fixed lot</option></select></div>
<div><label>Lot multiplier</label><input id="lotMultiplier" type="number" step="0.01" value="1.0"></div>
<div><label>Fixed lot</label><input id="fixedLot" type="number" step="0.01" value="0.10"></div>
<div><label>Open poll ms</label><input id="openPollMs" type="number" min="20" step="10" value="100"></div>
<div><label>Close poll ms</label><input id="closePollMs" type="number" min="20" step="10" value="20"></div>
<div><label>Max spread points</label><input id="maxSpread" type="number" value="30"></div>
<div><label>Max slippage points</label><input id="maxSlippage" type="number" value="20"></div>
</div></section>
<section><pre id="log"></pre></section></div>
<script>
let terminals=[], mode='single';
function showTab(t){mode=t;single.classList.toggle('hidden',t!=='single');multi.classList.toggle('hidden',t!=='multi');singleMap.classList.toggle('hidden',t!=='single');multiMap.classList.toggle('hidden',t!=='multi');tabSingle.classList.toggle('active',t==='single');tabMulti.classList.toggle('active',t==='multi')}
function fill(sel, allowUnused=false){sel.innerHTML=''; if(allowUnused){let n=document.createElement('option');n.value='';n.textContent='Not used';sel.appendChild(n)} terminals.forEach((t,i)=>{let o=document.createElement('option');o.value=i;o.textContent=t.label;sel.appendChild(o)})}
async function refresh(){let r=await fetch('/api/terminals');terminals=await r.json();let running=terminals.map((t,i)=>t.running?i:null).filter(x=>x!==null);[singleMaster,singleSlave,multiSlave].forEach(s=>fill(s,false));[m0,m1,m2,m3,m4].forEach(s=>fill(s,true)); if(running[0]!==undefined){singleMaster.value=running[0];m0.value=running[0]} if(running[1]!==undefined){singleSlave.value=running[1];multiSlave.value=running[1]} [m1,m2,m3,m4].forEach(s=>s.value=''); logs()}
function symbolMaps(){let maps=[]; if(mode==='single'){let m=singleSymbolMaster.value.trim();let s=singleSymbolSlave.value.trim(); if(m&&s)maps.push({master_id:'MASTER_1',master:m,slave:s}); return maps} for(let i=0;i<5;i++){let m=document.getElementById('multiSymbolMaster'+i).value.trim();let s=document.getElementById('multiSymbolSlave'+i).value.trim(); if(m&&s)maps.push({master_id:'MASTER_'+(i+1),master:m,slave:s})} return maps}
function payload(){let masters=mode==='single'?[singleMaster.value]:[m0.value,m1.value,m2.value,m3.value,m4.value].filter((v,i,a)=>v!==''&&a.indexOf(v)===i&&v!==multiSlave.value);let slave=mode==='single'?singleSlave.value:multiSlave.value;return {masters:masters.map(Number),slave:Number(slave),direction_mode:directionMode.value,lot_mode:lotMode.value,lot_multiplier:Number(lotMultiplier.value),fixed_lot:Number(fixedLot.value),open_poll_ms:Number(openPollMs.value),close_poll_ms:Number(closePollMs.value),max_spread_points:Number(maxSpread.value),max_slippage_points:Number(maxSlippage.value),symbol_map:symbolMaps()}}
function setCoreRunning(running){startBtn.disabled=running;stopBtn.disabled=!running;startBtn.classList.toggle('running',running);stopBtn.classList.toggle('stop-active',running);startBtn.textContent=running?'Core Running':'Start Core';stopBtn.textContent=running?'Stop Core':'Core Stopped'}
async function coreStatus(){let r=await fetch('/api/core/status');let j=await r.json();setCoreRunning(!!j.running)}
async function post(url){let r=await fetch(url,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload())});let j=await r.json();if(!j.ok)alert(j.error);await logs();await coreStatus()}
function save(){post('/api/save')} async function startCore(){startBtn.disabled=true;let r=await fetch('/api/core/start',{method:'POST'});let j=await r.json();if(!j.ok)alert(j.error);await logs();await coreStatus()} async function stopCore(){stopBtn.disabled=true;await fetch('/api/core/stop',{method:'POST'});await logs();await coreStatus()}
async function logs(){let r=await fetch('/api/logs');log.textContent=await r.text();log.scrollTop=log.scrollHeight}
setInterval(()=>{logs();coreStatus()},1000); refresh(); coreStatus();
</script></body></html>"""


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/":
            self.send(200, HTML, "text/html")
        elif path == "/api/terminals":
            self.send_json([dict(asdict(t), running=t.running, label=t.label) for t in detect_terminals()])
        elif path == "/api/logs":
            self.send(200, "\n".join(LOG_LINES[-300:]), "text/plain")
        elif path == "/api/core/status":
            running = bool(CORE and CORE.thread and CORE.thread.is_alive())
            self.send_json({"ok": True, "running": running})
        else:
            self.send(404, "not found", "text/plain")

    def do_POST(self):
        global CORE
        path = urlparse(self.path).path
        try:
            if path == "/api/save":
                cfg = config_from_payload(self.body_json())
                ensure_dirs()
                CONFIG_PATH.write_text(json.dumps(cfg, indent=2), encoding="utf-8")
                log(f"Config saved: {CONFIG_PATH}")
                if CORE and CORE.thread and CORE.thread.is_alive():
                    CORE.stop()
                    CORE = CopierCore()
                    CORE.start()
                self.send_json({"ok": True})
            elif path == "/api/core/start":
                if CORE is None:
                    CORE = CopierCore()
                if CORE.thread and CORE.thread.is_alive():
                    self.send_json({"ok": True, "message": "already running"})
                else:
                    CORE.start()
                    self.send_json({"ok": True})
            elif path == "/api/core/stop":
                if CORE:
                    CORE.stop()
                    CORE = None
                self.send_json({"ok": True})
            else:
                self.send_json({"ok": False, "error": "unknown endpoint"}, 404)
        except Exception as exc:
            log(f"Error: {exc}")
            self.send_json({"ok": False, "error": str(exc)}, 500)

    def body_json(self):
        length = int(self.headers.get("Content-Length", "0"))
        return json.loads(self.rfile.read(length).decode("utf-8")) if length else {}

    def send_json(self, obj, status=200):
        self.send(status, json.dumps(obj), "application/json")

    def send(self, status, body, content_type):
        raw = body.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", f"{content_type}; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def log_message(self, fmt, *args):
        return


def log(message):
    LOG_LINES.append(f"[{time.strftime('%H:%M:%S')}] {message}")


def ensure_dirs():
    DATA_DIR.mkdir(parents=True, exist_ok=True)


def load_config():
    try:
        return json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    except Exception:
        return {"open_poll_ms": 100, "close_poll_ms": 20, "masters": [], "slaves": [], "symbol_map": []}


def detect_terminals():
    installed = installed_terminals()
    by_exe = {norm(t.exe): t for t in installed}
    for pid, exe in running_terminal_processes():
        key = norm(exe)
        terminal = by_exe.get(key)
        if terminal:
            terminal.pid = pid
        else:
            terminal = Terminal(pid, exe, infer_data_dir(exe))
            installed.append(terminal)
            by_exe[key] = terminal
        account, server = account_from_logs(Path(terminal.data_dir))
        terminal.account = account or terminal.account
        terminal.server = server or terminal.server
    installed.sort(key=lambda t: (not t.running, t.label))
    return installed


def running_terminal_processes():
    script = "Get-Process terminal64 -ErrorAction SilentlyContinue | Select-Object Id,Path | ConvertTo-Json -Compress"
    try:
        out = subprocess.check_output(["powershell", "-NoProfile", "-Command", script], text=True, stderr=subprocess.DEVNULL).strip()
        if not out:
            return []
        data = json.loads(out)
        if isinstance(data, dict):
            data = [data]
        return [(int(p["Id"]), p.get("Path", "")) for p in data if p.get("Path")]
    except Exception:
        return []


def installed_terminals():
    root = Path(os.environ.get("APPDATA", ".")) / "MetaQuotes" / "Terminal"
    terminals = []
    for data_dir in root.iterdir() if root.exists() else []:
        if not (data_dir / "MQL5").exists():
            continue
        origin = read_text_auto(data_dir / "origin.txt").strip() if (data_dir / "origin.txt").exists() else ""
        exe = str(Path(origin) / "terminal64.exe") if origin else "terminal64.exe"
        account, server = account_from_logs(data_dir)
        terminals.append(Terminal(None, exe, str(data_dir), account or "unknown", server or "unknown server"))
    return terminals


def infer_data_dir(exe):
    root = Path(os.environ.get("APPDATA", ".")) / "MetaQuotes" / "Terminal"
    exe_dir = str(Path(exe).parent).lower()
    for data_dir in root.iterdir() if root.exists() else []:
        origin = read_text_auto(data_dir / "origin.txt").lower() if (data_dir / "origin.txt").exists() else ""
        if exe_dir in origin:
            return str(data_dir)
    return str(root)


def account_from_logs(data_dir):
    found_account = None
    for log_path in sorted((data_dir / "logs").glob("*.log"), reverse=True)[:10]:
        for line in reversed(read_text_auto(log_path).splitlines()):
            if "authorized on" not in line and "trading has been enabled" not in line:
                continue
            parts = line.split("'")
            if len(parts) >= 2 and parts[1].isdigit():
                found_account = found_account or parts[1]
                if "authorized on " in line:
                    server = line.split("authorized on ", 1)[1].split(" through", 1)[0].strip()
                    return parts[1], server
    return found_account, None


def config_from_payload(payload):
    terminals = detect_terminals()
    masters = [terminals[i] for i in payload.get("masters", []) if 0 <= i < len(terminals)]
    slave_idx = payload.get("slave")
    slave = terminals[slave_idx] if isinstance(slave_idx, int) and 0 <= slave_idx < len(terminals) else None
    if not masters or not slave:
        raise ValueError("Select at least one master and one slave.")
    master_cfg = []
    for i, terminal in enumerate(masters[:MAX_MASTERS]):
        master_cfg.append({
            "id": f"MASTER_{i + 1}",
            "account": int(terminal.account) if str(terminal.account).isdigit() else 0,
            "exe": terminal.exe,
            "data_dir": terminal.data_dir,
            "enabled": True,
        })
    slave_cfg = {
        "id": "SLAVE_1",
        "account": int(slave.account) if str(slave.account).isdigit() else 0,
        "exe": slave.exe,
        "data_dir": slave.data_dir,
        "enabled": True,
        "allowed_masters": [m["id"] for m in master_cfg],
        "reverse_direction": payload.get("direction_mode") == "reverse",
        "lot_mode": payload.get("lot_mode", "multiplier"),
        "lot_multiplier": float(payload.get("lot_multiplier", 1.0)),
        "fixed_lot": float(payload.get("fixed_lot", 0.10)),
        "max_spread_points": int(payload.get("max_spread_points", 30)),
        "max_slippage_points": int(payload.get("max_slippage_points", 20)),
    }
    symbol_map = []
    for item in payload.get("symbol_map", []):
        master_symbol = str(item.get("master", "")).strip()
        slave_symbol = str(item.get("slave", "")).strip()
        if master_symbol and slave_symbol:
            mapped = {"master": master_symbol, "slave": slave_symbol}
            master_id = str(item.get("master_id", "")).strip()
            if master_id:
                mapped["master_id"] = master_id
            symbol_map.append(mapped)
    if payload.get("symbol_master") and payload.get("symbol_slave"):
        symbol_map.append({"master": payload["symbol_master"].strip(), "slave": payload["symbol_slave"].strip()})
    open_poll_ms = max(int(payload.get("open_poll_ms", payload.get("poll_ms", 100))), 20)
    close_poll_ms = max(int(payload.get("close_poll_ms", payload.get("poll_ms", 20))), 20)
    return {
        "open_poll_ms": open_poll_ms,
        "close_poll_ms": close_poll_ms,
        "masters": master_cfg,
        "slaves": [slave_cfg],
        "symbol_map": symbol_map,
    }


def norm(path):
    return str(path).lower().replace("/", "\\")


def read_text_auto(path):
    try:
        raw = Path(path).read_bytes()
    except Exception:
        return ""
    for encoding in ("utf-8-sig", "utf-16", "utf-16-le", "cp1252"):
        try:
            text = raw.decode(encoding)
            if "\x00" not in text:
                return text
        except UnicodeDecodeError:
            pass
    return raw.decode("utf-8", errors="ignore").replace("\x00", "")


def get_port():
    for i, arg in enumerate(sys.argv):
        if arg in ("--port", "-p") and i + 1 < len(sys.argv):
            try:
                return int(sys.argv[i + 1])
            except ValueError:
                pass
    env_port = os.environ.get("MT5_COPIER_PORT", "").strip()
    if env_port:
        try:
            return int(env_port)
        except ValueError:
            pass
    if "--default-port" in sys.argv:
        return HTTP_PORT
    while True:
        try:
            raw = input(f"Enter manager port [{HTTP_PORT}]: ").strip()
        except EOFError:
            return HTTP_PORT
        if not raw:
            return HTTP_PORT
        try:
            port = int(raw)
        except ValueError:
            print("Please enter a number from 1024 to 65535.")
            continue
        if 1024 <= port <= 65535:
            return port
        print("Please enter a port from 1024 to 65535.")
    return HTTP_PORT


def main():
    freeze_support()
    if "--self-test-import" in sys.argv:
        import numpy
        import MetaTrader5
        print(f"numpy OK {numpy.__version__}")
        print("MetaTrader5 OK")
        return
    if "--self-test-worker" in sys.argv:
        worker = TerminalWorker({"id": "SELF_TEST", "exe": "", "data_dir": "", "account": 0})
        print(json.dumps(worker.ready))
        worker.stop()
        return
    ensure_dirs()
    port = get_port()
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    url = f"http://127.0.0.1:{port}/"
    log(f"Manager running at {url}")
    if "--no-browser" not in sys.argv:
        webbrowser.open(url)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        global CORE
        if CORE:
            CORE.stop()


if __name__ == "__main__":
    main()
