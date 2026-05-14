import argparse
import json
import math
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any


DEFAULT_SENDER_LOOP_1 = "192.168.0.11"
DEFAULT_SENDER_LOOP_2 = "192.168.0.12"
DEFAULT_SENDER_PORT = 9999

DEFAULT_PING_STREAM_HOST = "127.0.0.1"
DEFAULT_PING_STREAM_PORT_1 = 9997
DEFAULT_PING_STREAM_PORT_2 = 9995

DEFAULT_PING_CONTROL_HOST = "127.0.0.1"
DEFAULT_PING_CONTROL_PORT_1 = 9998
DEFAULT_PING_CONTROL_PORT_2 = 9996
DEFAULT_TARGET_IP_1 = "192.168.0.13"
DEFAULT_TARGET_IP_2 = "192.168.0.14"
DEFAULT_TARGET_PORT = 80
REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.append(str(REPO_ROOT))

from paths import BASELINES_DIR, SINGLE_PING_SCRIPT

DEFAULT_SINGLE_PING_SCRIPT = os.fspath(SINGLE_PING_SCRIPT)
DEFAULT_PING_LOG_1 = os.fspath(BASELINES_DIR / "preds/multi/multi_ping_1.csv")
DEFAULT_PING_LOG_2 = os.fspath(BASELINES_DIR / "preds/multi/multi_ping_2.csv")
DEFAULT_SENDER_SLEEP = 0.08
DEFAULT_MIN_OTHER_WORKERS = 2


def _connect_sender(addr: tuple[str, int], retries: int = 30, delay: float = 2.0) -> socket.socket:
    for attempt in range(1, retries + 1):
        try:
            conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            conn.connect(addr)
            print(f"Connected to sender_loop at {addr}")
            return conn
        except ConnectionRefusedError:
            print(f"sender_loop not ready ({attempt}/{retries}), retrying in {delay}s...")
            time.sleep(delay)
    raise RuntimeError(f"Could not connect to sender_loop at {addr} after {retries} attempts")


def _send_sender_control(conn: socket.socket, cmd: str, arg: float | int | None = None) -> int:
    payload: dict[str, Any] = {"cmd": cmd}
    if arg is not None:
        payload["arg"] = arg
    conn.sendall(json.dumps(payload).encode() + b"\n")

    buf = b""
    conn.settimeout(2.0)
    while b"\n" not in buf:
        chunk = conn.recv(4096)
        if not chunk:
            raise ConnectionResetError("sender_loop closed control socket")
        buf += chunk
    conn.settimeout(None)
    reply = json.loads(buf.split(b"\n")[0])
    return int(reply["n"])


def _connect_ping_stream(host: str, port: int, retries: int = 30, delay: float = 0.2) -> socket.socket:
    for attempt in range(1, retries + 1):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            s.settimeout(1.0)
            s.connect((host, port))
            s.settimeout(0.0)
            print(f"Connected to single_ping stream at {host}:{port}")
            return s
        except Exception:
            try:
                s.close()
            except Exception:
                pass
            print(f"single_ping stream not ready ({attempt}/{retries}), retrying in {delay}s...")
            time.sleep(delay)
    raise RuntimeError(f"Could not connect to single_ping stream at {host}:{port}")


def _wait_for_control_socket(host: str, port: int, retries: int = 20, delay: float = 0.5) -> bool:
    for _ in range(retries):
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(0.5)
            s.connect((host, port))
            s.close()
            return True
        except Exception:
            time.sleep(delay)
    return False


def _send_ping_control(host: str, port: int, cmd: str, **payload: Any) -> bool:
    data = {"cmd": cmd}
    data.update(payload)
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(1.0)
        s.connect((host, port))
        s.sendall(json.dumps(data).encode() + b"\n")
        try:
            s.recv(4096)
        except Exception:
            pass
        s.close()
        return True
    except Exception:
        return False


def _launch_single_ping(
    script_path: str,
    target_ip: str,
    target_port: int,
    control_host: str,
    control_port: int,
    stream_host: str,
    stream_port: int,
    ping_log_csv: str,
    reset_log: bool = False,
) -> subprocess.Popen:
    os.makedirs(os.path.dirname(ping_log_csv), exist_ok=True)
    reset_mode = "truncate" if reset_log else "append"
    proc = subprocess.Popen(
        [
            sys.executable,
            script_path,
            target_ip,
            str(target_port),
            control_host,
            str(control_port),
            stream_host,
            str(stream_port),
            ping_log_csv,
            reset_mode,
        ]
    )
    if not _wait_for_control_socket(control_host, control_port):
        raise RuntimeError(f"single_ping did not open control socket at {control_host}:{control_port}")
    return proc


class PingStreamReader:
    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.sock = _connect_ping_stream(host, port)
        self.buf = ""
        self.latest_ping_ts = 0.0
        self.last_delay: float | None = None
        self.delay_source = "none"
        self.total_messages = 0
        self.last_message_time = 0.0

    def reconnect(self) -> None:
        try:
            self.sock.close()
        except Exception:
            pass
        self.sock = _connect_ping_stream(self.host, self.port)
        self.buf = ""

    def drain(self) -> int:
        new_count = 0
        while True:
            try:
                chunk = self.sock.recv(4096)
                if not chunk:
                    self.reconnect()
                    break
                self.buf += chunk.decode("utf-8", errors="ignore")
            except BlockingIOError:
                break
            except Exception:
                self.reconnect()
                break

        if "\n" not in self.buf:
            return 0

        lines = self.buf.split("\n")
        self.buf = lines[-1]

        for raw in lines[:-1]:
            line = raw.strip()
            if not line:
                continue
            try:
                payload = json.loads(line)
            except Exception:
                continue

            try:
                if "delay" in payload:
                    delay = float(payload["delay"])
                    if math.isfinite(delay) and delay >= 0.0:
                        self.last_delay = delay
                        self.delay_source = "delay"
                        if "ts" in payload:
                            self.latest_ping_ts = float(payload["ts"])
                        new_count += 1
                        continue

                ts = float(payload.get("ts", 0.0))
                if ts > 0.0:
                    self.latest_ping_ts = ts
                    self.last_delay = max(0.0, time.time() - ts)
                    self.delay_source = "timestamp_age"
                    new_count += 1
            except Exception:
                continue

                if new_count > 0:
                    self.total_messages += new_count
                    self.last_message_time = time.time()
        return new_count

    def read_latest_delay(self) -> tuple[float, float | None, str]:
        self.drain()

        if self.last_delay is None:
            return 0.0, None, self.delay_source

        if self.delay_source == "timestamp_age" and self.latest_ping_ts > 0.0:
            return self.latest_ping_ts, max(0.0, time.time() - self.latest_ping_ts), self.delay_source

        return self.latest_ping_ts, float(self.last_delay), self.delay_source

    def get_status(self) -> tuple[float | None, str, float | None, int]:
        _, delay, source = self.read_latest_delay()
        age = None
        if self.last_message_time > 0.0:
            age = max(0.0, time.time() - self.last_message_time)
        return delay, source, age, self.total_messages


class SenderSwitch:
    def __init__(
        self,
        conn_1: socket.socket,
        conn_2: socket.socket,
        ping_1: PingStreamReader,
        ping_2: PingStreamReader,
        target_delay: float,
        max_workers: int,
        min_other_workers: int,
        min_hold_s: float,
        poll_s: float,
    ):
        self.conn_1 = conn_1
        self.conn_2 = conn_2
        self.ping_1 = ping_1
        self.ping_2 = ping_2
        self.target_delay = float(target_delay)
        self.max_workers = int(max_workers)
        self.min_other_workers = int(min_other_workers)
        self.min_hold_s = float(min_hold_s)
        self.poll_s = float(poll_s)
        self.active_idx = 0
        self.last_switch = 0.0

    def _send(self, idx: int, cmd: str, arg: float | int | None = None) -> int:
        conn = self.conn_1 if idx == 0 else self.conn_2
        return _send_sender_control(conn, cmd, arg)

    def _set_active(self, idx: int) -> None:
        inactive = 1 - idx
        keep_other = max(0, self.min_other_workers)
        active_workers = max(0, self.max_workers - keep_other)
        self._send(inactive, "reset", keep_other)
        self._send(idx, "reset", active_workers)
        self.active_idx = idx
        self.last_switch = time.time()
        print(
            f"Switched active target -> {idx} "
            f"(active={active_workers}, other={keep_other})"
        )

    def _read_active_delay(self) -> tuple[float | None, str]:
        reader = self.ping_1 if self.active_idx == 0 else self.ping_2
        _, delay, source = reader.read_latest_delay()
        return delay, source

    def _read_delays(self) -> tuple[float | None, str, float | None, int, float | None, str, float | None, int]:
        delay_1, source_1, age_1, total_1 = self.ping_1.get_status()
        delay_2, source_2, age_2, total_2 = self.ping_2.get_status()
        return delay_1, source_1, age_1, total_1, delay_2, source_2, age_2, total_2

    @staticmethod
    def _fmt_delay(delay: float | None, age: float | None) -> str:
        if delay is None:
            if age is None:
                return "none"
            return f"none age={age:.1f}s"
        if age is None:
            return f"{delay:.4f}s"
        return f"{delay:.4f}s age={age:.1f}s"

    def run(self) -> None:
        self._set_active(self.active_idx)
        print(f"Target delay={self.target_delay}s, min_hold={self.min_hold_s}s")

        while True:
            delay_1, source_1, age_1, total_1, delay_2, source_2, age_2, total_2 = self._read_delays()
            active_delay = delay_1 if self.active_idx == 0 else delay_2
            active_source = source_1 if self.active_idx == 0 else source_2
            now = time.time()

            print(
                f"t0={self._fmt_delay(delay_1, age_1)} ({source_1}, n={total_1}) | "
                f"t1={self._fmt_delay(delay_2, age_2)} ({source_2}, n={total_2}) | "
                f"active={self.active_idx}",
                flush=True,
            )

            if now - self.last_switch >= self.min_hold_s:
                if active_delay is not None and math.isfinite(active_delay) and active_delay >= self.target_delay:
                    self._set_active(1 - self.active_idx)
            else:
                remaining = self.min_hold_s - (now - self.last_switch)
                if active_delay is not None and math.isfinite(active_delay) and active_delay >= self.target_delay:
                    print(f"Delay {active_delay:.4f}s >= target; hold {remaining:.2f}s more", flush=True)
            time.sleep(self.poll_s)


def main() -> None:
    parser = argparse.ArgumentParser(description="Switch max workers between two sender_loop instances.")
    parser.add_argument("--target-delay", type=float, default=1.0, help="Delay threshold in seconds.")
    parser.add_argument("--max-workers", type=int, default=14, help="Max workers to assign to active target.")
    parser.add_argument("--sender-sleep", type=float, default=DEFAULT_SENDER_SLEEP, help="Per-worker sleep time.")
    parser.add_argument(
        "--min-other-workers",
        type=int,
        default=DEFAULT_MIN_OTHER_WORKERS,
        help="Minimum workers to keep on the inactive target.",
    )
    parser.add_argument("--sender-1", default=DEFAULT_SENDER_LOOP_1)
    parser.add_argument("--sender-2", default=DEFAULT_SENDER_LOOP_2)
    parser.add_argument("--sender-port", type=int, default=DEFAULT_SENDER_PORT)

    parser.add_argument("--target-ip-1", default=DEFAULT_TARGET_IP_1)
    parser.add_argument("--target-ip-2", default=DEFAULT_TARGET_IP_2)
    parser.add_argument("--target-port", type=int, default=DEFAULT_TARGET_PORT)
    parser.add_argument("--single-ping-script", default=DEFAULT_SINGLE_PING_SCRIPT)
    parser.add_argument("--ping-control-host", default=DEFAULT_PING_CONTROL_HOST)
    parser.add_argument("--ping-control-port-1", type=int, default=DEFAULT_PING_CONTROL_PORT_1)
    parser.add_argument("--ping-control-port-2", type=int, default=DEFAULT_PING_CONTROL_PORT_2)
    parser.add_argument("--ping-stream-host", default=DEFAULT_PING_STREAM_HOST)
    parser.add_argument("--ping-stream-port-1", type=int, default=DEFAULT_PING_STREAM_PORT_1)
    parser.add_argument("--ping-stream-port-2", type=int, default=DEFAULT_PING_STREAM_PORT_2)
    parser.add_argument("--ping-log-1", default=DEFAULT_PING_LOG_1)
    parser.add_argument("--ping-log-2", default=DEFAULT_PING_LOG_2)
    parser.add_argument("--reset-ping-log", action="store_true", help="Truncate ping logs at start.")
    parser.add_argument("--no-launch-ping", action="store_true", help="Do not start single_ping.")
    parser.add_argument("--force-restart-ping", action="store_true", help="Restart single_ping even if running.")
    parser.add_argument("--start-target", type=int, choices=[0, 1], default=0)
    parser.add_argument("--min-hold-s", type=float, default=0.0, help="Minimum seconds to hold before switching again.")
    parser.add_argument("--poll-s", type=float, default=0.2)
    args = parser.parse_args()

    conn_1 = _connect_sender((args.sender_1, args.sender_port))
    conn_2 = _connect_sender((args.sender_2, args.sender_port))

    _send_sender_control(conn_1, "start", args.sender_sleep)
    _send_sender_control(conn_2, "start", args.sender_sleep)

    ping_procs: list[subprocess.Popen] = []
    if not args.no_launch_ping:
        control_1_ready = _wait_for_control_socket(args.ping_control_host, args.ping_control_port_1, retries=2, delay=0.1)
        control_2_ready = _wait_for_control_socket(args.ping_control_host, args.ping_control_port_2, retries=2, delay=0.1)

        if args.force_restart_ping and control_1_ready:
            _send_ping_control(args.ping_control_host, args.ping_control_port_1, "shutdown")
            control_1_ready = _wait_for_control_socket(args.ping_control_host, args.ping_control_port_1, retries=3, delay=0.2)

        if args.force_restart_ping and control_2_ready:
            _send_ping_control(args.ping_control_host, args.ping_control_port_2, "shutdown")
            control_2_ready = _wait_for_control_socket(args.ping_control_host, args.ping_control_port_2, retries=3, delay=0.2)

        if not control_1_ready:
            ping_procs.append(
                _launch_single_ping(
                    script_path=args.single_ping_script,
                    target_ip=args.target_ip_1,
                    target_port=args.target_port,
                    control_host=args.ping_control_host,
                    control_port=args.ping_control_port_1,
                    stream_host=args.ping_stream_host,
                    stream_port=args.ping_stream_port_1,
                    ping_log_csv=args.ping_log_1,
                    reset_log=args.reset_ping_log,
                )
            )
        else:
            _send_ping_control(args.ping_control_host, args.ping_control_port_1, "resume")

        if not control_2_ready:
            ping_procs.append(
                _launch_single_ping(
                    script_path=args.single_ping_script,
                    target_ip=args.target_ip_2,
                    target_port=args.target_port,
                    control_host=args.ping_control_host,
                    control_port=args.ping_control_port_2,
                    stream_host=args.ping_stream_host,
                    stream_port=args.ping_stream_port_2,
                    ping_log_csv=args.ping_log_2,
                    reset_log=args.reset_ping_log,
                )
            )
        else:
            _send_ping_control(args.ping_control_host, args.ping_control_port_2, "resume")

    ping_1 = PingStreamReader(args.ping_stream_host, args.ping_stream_port_1)
    ping_2 = PingStreamReader(args.ping_stream_host, args.ping_stream_port_2)

    switcher = SenderSwitch(
        conn_1=conn_1,
        conn_2=conn_2,
        ping_1=ping_1,
        ping_2=ping_2,
        target_delay=args.target_delay,
        max_workers=args.max_workers,
        min_other_workers=args.min_other_workers,
        min_hold_s=args.min_hold_s,
        poll_s=args.poll_s,
    )
    switcher.active_idx = int(args.start_target)
    switcher.run()


if __name__ == "__main__":
    main()
