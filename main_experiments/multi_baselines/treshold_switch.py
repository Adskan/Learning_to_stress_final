import argparse
import csv
import json
import math
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from collections import deque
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

DEFAULT_PING_LOG_1 = os.fspath(
    BASELINES_DIR / "preds/multi/treshold_switch/multi_ping_1.csv"
)
DEFAULT_PING_LOG_2 = os.fspath(
    BASELINES_DIR / "preds/multi/treshold_switch/multi_ping_2.csv"
)

DEFAULT_SWITCH_LOG = os.fspath(
    BASELINES_DIR / "preds/multi/treshold_switch/threshold_switch_14_0.csv"
)

DEFAULT_SENDER_SLEEP = 0.08


def _connect_sender(
    addr: tuple[str, int],
    retries: int = 30,
    delay: float = 2.0,
) -> socket.socket:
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


def _send_sender_control(
    conn: socket.socket,
    cmd: str,
    arg: float | int | None = None,
) -> int:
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


def _connect_ping_stream(
    host: str,
    port: int,
    retries: int = 30,
    delay: float = 0.2,
) -> socket.socket:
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


def _wait_for_control_socket(
    host: str,
    port: int,
    retries: int = 20,
    delay: float = 0.5,
) -> bool:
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


def _send_ping_control(
    host: str,
    port: int,
    cmd: str,
    **payload: Any,
) -> bool:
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
        raise RuntimeError(
            f"single_ping did not open control socket at {control_host}:{control_port}"
        )

    return proc


def _cleanup_ping_processes(ping_procs: list[subprocess.Popen]) -> None:
    for proc in ping_procs:
        if proc.poll() is None:
            proc.terminate()

    deadline = time.time() + 3.0

    for proc in ping_procs:
        if proc.poll() is None:
            try:
                remaining = max(0.0, deadline - time.time())
                proc.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                proc.kill()

    for proc in ping_procs:
        try:
            proc.wait(timeout=1.0)
        except Exception:
            pass


class PingStreamReader:
    def __init__(
        self,
        host: str,
        port: int,
        history_size: int = 3,
    ):
        self.host = host
        self.port = port
        self.sock = _connect_ping_stream(host, port)

        self.buf = ""

        self.latest_ping_ts = 0.0
        self.last_delay: float | None = None
        self.delay_source = "none"

        self.total_messages = 0
        self.last_message_time = 0.0

        self.history: deque[float] = deque(maxlen=max(1, int(history_size)))

    def close(self) -> None:
        try:
            self.sock.close()
        except Exception:
            pass

    def reconnect(self) -> None:
        self.close()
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

                        self.history.append(delay)
                        new_count += 1

                    continue

                ts = float(payload.get("ts", 0.0))

                if ts > 0.0:
                    delay = max(0.0, time.time() - ts)

                    self.latest_ping_ts = ts
                    self.last_delay = delay
                    self.delay_source = "timestamp_age"

                    self.history.append(delay)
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
            return (
                self.latest_ping_ts,
                max(0.0, time.time() - self.latest_ping_ts),
                self.delay_source,
            )

        return self.latest_ping_ts, float(self.last_delay), self.delay_source

    def get_status(self) -> tuple[float | None, float | None, str, float | None, int]:
        _, delay, source = self.read_latest_delay()

        age = None

        if self.last_message_time > 0.0:
            age = max(0.0, time.time() - self.last_message_time)

        smoothed = self.smoothed_delay()

        return delay, smoothed, source, age, self.total_messages

    def smoothed_delay(self) -> float | None:
        if not self.history:
            return None

        return sum(self.history) / len(self.history)


# ============================================================
# Threshold switch controller, pure 14/0, 20 episodes
# ============================================================

class ThresholdSwitch14Zero:
    def __init__(
        self,
        conn_1: socket.socket,
        conn_2: socket.socket,
        ping_1: PingStreamReader,
        ping_2: PingStreamReader,
        target_delay: float,
        max_workers: int,
        min_hold_s: float,
        max_hold_s: float,
        poll_s: float,
        max_ping_age_s: float,
        switch_log_path: str,
    ):
        self.conn_1 = conn_1
        self.conn_2 = conn_2

        self.ping_1 = ping_1
        self.ping_2 = ping_2

        self.target_delay = float(target_delay)
        self.max_workers = int(max_workers)

        self.min_hold_s = float(min_hold_s)
        self.max_hold_s = float(max_hold_s)
        self.poll_s = float(poll_s)
        self.max_ping_age_s = float(max_ping_age_s)

        self.switch_log_path = switch_log_path

        self.active_idx = 0
        self.last_switch = 0.0

        self.current_workers_1 = 0
        self.current_workers_2 = 0

        self._log_file = None
        self._log_writer = None

    def _send(self, idx: int, cmd: str, arg: float | int | None = None) -> int:
        conn = self.conn_1 if idx == 0 else self.conn_2
        return _send_sender_control(conn, cmd, arg)

    def _open_log(self) -> None:
        os.makedirs(os.path.dirname(self.switch_log_path), exist_ok=True)

        file_exists = os.path.exists(self.switch_log_path)
        file_nonempty = file_exists and os.path.getsize(self.switch_log_path) > 0

        self._log_file = open(self.switch_log_path, "a", newline="")
        self._log_writer = csv.DictWriter(
            self._log_file,
            fieldnames=[
                "time_stamp",
                "episode",
                "phase",
                "active_target",
                "workers_target_1",
                "workers_target_2",
                "delay_1",
                "smooth_delay_1",
                "source_1",
                "age_1",
                "messages_1",
                "delay_2",
                "smooth_delay_2",
                "source_2",
                "age_2",
                "messages_2",
                "reason",
            ],
        )

        if not file_nonempty:
            self._log_writer.writeheader()

        self._log_file.flush()

    def _close_log(self) -> None:
        if self._log_file is not None:
            self._log_file.flush()
            self._log_file.close()

        self._log_file = None
        self._log_writer = None

    def _log_marker(self, episode: int, phase: str, reason: str) -> None:
        if self._log_writer is None:
            return

        self._log_writer.writerow(
            {
                "time_stamp": time.time(),
                "episode": episode,
                "phase": phase,
                "active_target": self.active_idx,
                "workers_target_1": self.current_workers_1,
                "workers_target_2": self.current_workers_2,
                "delay_1": None,
                "smooth_delay_1": None,
                "source_1": None,
                "age_1": None,
                "messages_1": None,
                "delay_2": None,
                "smooth_delay_2": None,
                "source_2": None,
                "age_2": None,
                "messages_2": None,
                "reason": reason,
            }
        )

        self._log_file.flush()

    def _log_state(
        self,
        episode: int,
        phase: str,
        delay_1: float | None,
        smooth_1: float | None,
        source_1: str,
        age_1: float | None,
        total_1: int,
        delay_2: float | None,
        smooth_2: float | None,
        source_2: str,
        age_2: float | None,
        total_2: int,
        reason: str,
    ) -> None:
        if self._log_writer is None:
            return

        self._log_writer.writerow(
            {
                "time_stamp": time.time(),
                "episode": episode,
                "phase": phase,
                "active_target": self.active_idx,
                "workers_target_1": self.current_workers_1,
                "workers_target_2": self.current_workers_2,
                "delay_1": delay_1,
                "smooth_delay_1": smooth_1,
                "source_1": source_1,
                "age_1": age_1,
                "messages_1": total_1,
                "delay_2": delay_2,
                "smooth_delay_2": smooth_2,
                "source_2": source_2,
                "age_2": age_2,
                "messages_2": total_2,
                "reason": reason,
            }
        )

        self._log_file.flush()

    def _set_active(self, idx: int, reason: str) -> None:
        inactive = 1 - idx

        self._send(inactive, "reset", 0)
        self._send(idx, "reset", self.max_workers)

        if idx == 0:
            self.current_workers_1 = self.max_workers
            self.current_workers_2 = 0
        else:
            self.current_workers_1 = 0
            self.current_workers_2 = self.max_workers

        self.active_idx = idx
        self.last_switch = time.time()

        print(
            f"Switched active target -> {idx} "
            f"(target_1={self.current_workers_1}, target_2={self.current_workers_2}, "
            f"reason={reason})",
            flush=True,
        )

    def _read_delays(
        self,
    ) -> tuple[
        float | None,
        float | None,
        str,
        float | None,
        int,
        float | None,
        float | None,
        str,
        float | None,
        int,
    ]:
        delay_1, smooth_1, source_1, age_1, total_1 = self.ping_1.get_status()
        delay_2, smooth_2, source_2, age_2, total_2 = self.ping_2.get_status()

        return (
            delay_1,
            smooth_1,
            source_1,
            age_1,
            total_1,
            delay_2,
            smooth_2,
            source_2,
            age_2,
            total_2,
        )

    @staticmethod
    def _fmt_delay(
        delay: float | None,
        smooth: float | None,
        age: float | None,
    ) -> str:
        delay_str = "none" if delay is None else f"{delay:.4f}s"
        smooth_str = "none" if smooth is None else f"{smooth:.4f}s"
        age_str = "none" if age is None else f"{age:.1f}s"

        return f"delay={delay_str}, smooth={smooth_str}, age={age_str}"

    def _active_measurement_is_fresh(
        self,
        age_1: float | None,
        age_2: float | None,
    ) -> bool:
        active_age = age_1 if self.active_idx == 0 else age_2

        if active_age is None:
            return False

        return active_age <= self.max_ping_age_s

    def _active_smooth_delay(
        self,
        smooth_1: float | None,
        smooth_2: float | None,
    ) -> float | None:
        return smooth_1 if self.active_idx == 0 else smooth_2

    def _reset_all_workers(self) -> None:
        try:
            self._send(0, "reset", 0)
        except Exception:
            pass

        try:
            self._send(1, "reset", 0)
        except Exception:
            pass

        self.current_workers_1 = 0
        self.current_workers_2 = 0

    def run(
        self,
        episodes: int = 20,
        episode_duration_s: float = 416.0,
        cooldown_s: float = 10.0,
    ) -> None:
        self._open_log()

        try:
            print(
                f"Threshold-switch 14/0 baseline started. "
                f"target_delay={self.target_delay}s, "
                f"max_workers={self.max_workers}, "
                f"episodes={episodes}, "
                f"episode_duration_s={episode_duration_s}, "
                f"cooldown_s={cooldown_s}, "
                f"min_hold_s={self.min_hold_s}, "
                f"max_hold_s={self.max_hold_s}, "
                f"poll_s={self.poll_s}, "
                f"max_ping_age_s={self.max_ping_age_s}",
                flush=True,
            )

            for episode in range(1, episodes + 1):
                run_phase = f"run_{episode}"
                cooldown_phase = f"cooldown_{episode}"

                self._log_marker(
                    episode=episode,
                    phase=run_phase,
                    reason="new_run",
                )

                self._set_active(self.active_idx, reason="new_run")

                run_start = time.time()

                while time.time() - run_start < episode_duration_s:
                    (
                        delay_1,
                        smooth_1,
                        source_1,
                        age_1,
                        total_1,
                        delay_2,
                        smooth_2,
                        source_2,
                        age_2,
                        total_2,
                    ) = self._read_delays()

                    now = time.time()
                    hold_time = now - self.last_switch

                    active_smooth = self._active_smooth_delay(smooth_1, smooth_2)
                    active_fresh = self._active_measurement_is_fresh(age_1, age_2)

                    reason = "poll"

                    print(
                        f"{run_phase} | "
                        f"t0=({self._fmt_delay(delay_1, smooth_1, age_1)}, {source_1}, n={total_1}) | "
                        f"t1=({self._fmt_delay(delay_2, smooth_2, age_2)}, {source_2}, n={total_2}) | "
                        f"active={self.active_idx} | "
                        f"workers=({self.current_workers_1},{self.current_workers_2}) | "
                        f"hold={hold_time:.2f}s",
                        flush=True,
                    )

                    can_switch = hold_time >= self.min_hold_s

                    if can_switch:
                        threshold_reached = (
                            active_fresh
                            and active_smooth is not None
                            and math.isfinite(active_smooth)
                            and active_smooth >= self.target_delay
                        )

                        max_hold_expired = (
                            self.max_hold_s > 0.0
                            and hold_time >= self.max_hold_s
                        )

                        if threshold_reached:
                            reason = "threshold_reached"
                            self._set_active(1 - self.active_idx, reason=reason)

                        elif max_hold_expired:
                            reason = "max_hold_expired"
                            self._set_active(1 - self.active_idx, reason=reason)

                    else:
                        if (
                            active_fresh
                            and active_smooth is not None
                            and math.isfinite(active_smooth)
                            and active_smooth >= self.target_delay
                        ):
                            remaining = self.min_hold_s - hold_time
                            print(
                                f"Active smooth delay {active_smooth:.4f}s >= target; "
                                f"holding {remaining:.2f}s more",
                                flush=True,
                            )

                    self._log_state(
                        episode=episode,
                        phase=run_phase,
                        delay_1=delay_1,
                        smooth_1=smooth_1,
                        source_1=source_1,
                        age_1=age_1,
                        total_1=total_1,
                        delay_2=delay_2,
                        smooth_2=smooth_2,
                        source_2=source_2,
                        age_2=age_2,
                        total_2=total_2,
                        reason=reason,
                    )

                    time.sleep(self.poll_s)

                self._log_marker(
                    episode=episode,
                    phase=cooldown_phase,
                    reason="new_cooldown",
                )

                self._reset_all_workers()

                cooldown_start = time.time()

                while time.time() - cooldown_start < cooldown_s:
                    (
                        delay_1,
                        smooth_1,
                        source_1,
                        age_1,
                        total_1,
                        delay_2,
                        smooth_2,
                        source_2,
                        age_2,
                        total_2,
                    ) = self._read_delays()

                    self._log_state(
                        episode=episode,
                        phase=cooldown_phase,
                        delay_1=delay_1,
                        smooth_1=smooth_1,
                        source_1=source_1,
                        age_1=age_1,
                        total_1=total_1,
                        delay_2=delay_2,
                        smooth_2=smooth_2,
                        source_2=source_2,
                        age_2=age_2,
                        total_2=total_2,
                        reason="cooldown",
                    )

                    time.sleep(self.poll_s)

            print("Finished all episodes.", flush=True)

        finally:
            self._reset_all_workers()
            self._close_log()


# ============================================================
# Main
# ============================================================

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Pure 14/0 threshold-switch baseline for two sender_loop instances."
    )

    parser.add_argument(
        "--target-delay",
        type=float,
        default=1.0,
        help="Delay threshold in seconds.",
    )

    parser.add_argument(
        "--max-workers",
        type=int,
        default=14,
        help="Total workers assigned to the active target. Inactive target receives 0.",
    )

    parser.add_argument(
        "--sender-sleep",
        type=float,
        default=DEFAULT_SENDER_SLEEP,
        help="Per-worker sleep time.",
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

    parser.add_argument(
        "--switch-log",
        default=DEFAULT_SWITCH_LOG,
        help="CSV log for allocation decisions.",
    )

    parser.add_argument(
        "--reset-ping-log",
        action="store_true",
        help="Truncate ping logs at start. Default is append.",
    )

    parser.add_argument(
        "--no-launch-ping",
        action="store_true",
        help="Do not start single_ping.",
    )

    parser.add_argument(
        "--force-restart-ping",
        action="store_true",
        help="Restart single_ping even if running.",
    )

    parser.add_argument(
        "--start-target",
        type=int,
        choices=[0, 1],
        default=0,
        help="Target to start with: 0 for target 1, 1 for target 2.",
    )

    parser.add_argument(
        "--min-hold-s",
        type=float,
        default=2.0,
        help="Minimum seconds to hold before switching again.",
    )

    parser.add_argument(
        "--max-hold-s",
        type=float,
        default=8.0,
        help="Maximum seconds to hold before switching even if threshold is not reached. Set 0 to disable.",
    )

    parser.add_argument(
        "--poll-s",
        type=float,
        default=0.2,
        help="Polling interval in seconds.",
    )

    parser.add_argument(
        "--history-size",
        type=int,
        default=3,
        help="Number of recent delays used for smoothed threshold decision.",
    )

    parser.add_argument(
        "--max-ping-age-s",
        type=float,
        default=2.0,
        help="Maximum age of active target ping data allowed for threshold switching.",
    )

    parser.add_argument(
        "--episodes",
        type=int,
        default=20,
        help="Number of episodes to run.",
    )

    parser.add_argument(
        "--episode-duration-s",
        type=float,
        default=416.0,
        help="Duration of each episode in seconds.",
    )

    parser.add_argument(
        "--cooldown-s",
        type=float,
        default=10.0,
        help="Cooldown duration between episodes.",
    )

    args = parser.parse_args()

    print("Running threshold-switch 14/0 baseline with settings:")
    print(f"target_delay={args.target_delay}")
    print(f"max_workers={args.max_workers}")
    print(f"episodes={args.episodes}")
    print(f"episode_duration_s={args.episode_duration_s}")
    print(f"cooldown_s={args.cooldown_s}")
    print(f"min_hold_s={args.min_hold_s}")
    print(f"max_hold_s={args.max_hold_s}")
    print(f"history_size={args.history_size}")
    print(f"switch_log={args.switch_log}")
    print(f"reset_ping_log={args.reset_ping_log}")

    conn_1 = None
    conn_2 = None
    ping_1 = None
    ping_2 = None
    ping_procs: list[subprocess.Popen] = []

    try:
        conn_1 = _connect_sender((args.sender_1, args.sender_port))
        conn_2 = _connect_sender((args.sender_2, args.sender_port))

        _send_sender_control(conn_1, "start", args.sender_sleep)
        _send_sender_control(conn_2, "start", args.sender_sleep)

        if not args.no_launch_ping:
            control_1_ready = _wait_for_control_socket(
                args.ping_control_host,
                args.ping_control_port_1,
                retries=2,
                delay=0.1,
            )

            control_2_ready = _wait_for_control_socket(
                args.ping_control_host,
                args.ping_control_port_2,
                retries=2,
                delay=0.1,
            )

            if args.force_restart_ping and control_1_ready:
                _send_ping_control(args.ping_control_host, args.ping_control_port_1, "shutdown")
                time.sleep(0.5)

            if args.force_restart_ping and control_2_ready:
                _send_ping_control(args.ping_control_host, args.ping_control_port_2, "shutdown")
                time.sleep(0.5)

            control_1_ready = _wait_for_control_socket(
                args.ping_control_host,
                args.ping_control_port_1,
                retries=2,
                delay=0.1,
            )

            control_2_ready = _wait_for_control_socket(
                args.ping_control_host,
                args.ping_control_port_2,
                retries=2,
                delay=0.1,
            )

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
                _send_ping_control(
                    args.ping_control_host,
                    args.ping_control_port_1,
                    "resume",
                )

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
                _send_ping_control(
                    args.ping_control_host,
                    args.ping_control_port_2,
                    "resume",
                )

        ping_1 = PingStreamReader(
            args.ping_stream_host,
            args.ping_stream_port_1,
            history_size=args.history_size,
        )

        ping_2 = PingStreamReader(
            args.ping_stream_host,
            args.ping_stream_port_2,
            history_size=args.history_size,
        )

        switcher = ThresholdSwitch14Zero(
            conn_1=conn_1,
            conn_2=conn_2,
            ping_1=ping_1,
            ping_2=ping_2,
            target_delay=args.target_delay,
            max_workers=args.max_workers,
            min_hold_s=args.min_hold_s,
            max_hold_s=args.max_hold_s,
            poll_s=args.poll_s,
            max_ping_age_s=args.max_ping_age_s,
            switch_log_path=args.switch_log,
        )

        switcher.active_idx = int(args.start_target)

        switcher.run(
            episodes=args.episodes,
            episode_duration_s=args.episode_duration_s,
            cooldown_s=args.cooldown_s,
        )

    except KeyboardInterrupt:
        print("Interrupted. Cleaning up...", flush=True)

    finally:
        if conn_1 is not None:
            try:
                _send_sender_control(conn_1, "reset", 0)
            except Exception:
                pass

        if conn_2 is not None:
            try:
                _send_sender_control(conn_2, "reset", 0)
            except Exception:
                pass

        try:
            _send_ping_control(
                args.ping_control_host,
                args.ping_control_port_1,
                "shutdown",
            )
        except Exception:
            pass

        try:
            _send_ping_control(
                args.ping_control_host,
                args.ping_control_port_2,
                "shutdown",
            )
        except Exception:
            pass

        _cleanup_ping_processes(ping_procs)

        if ping_1 is not None:
            try:
                ping_1.close()
            except Exception:
                pass

        if ping_2 is not None:
            try:
                ping_2.close()
            except Exception:
                pass

        if conn_1 is not None:
            try:
                conn_1.close()
            except Exception:
                pass

        if conn_2 is not None:
            try:
                conn_2.close()
            except Exception:
                pass

        print("Cleanup complete.", flush=True)


if __name__ == "__main__":
    main()