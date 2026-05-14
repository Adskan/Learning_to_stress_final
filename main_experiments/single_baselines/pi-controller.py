import argparse
import csv
import json
import math
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from collections import deque
from itertools import product
from typing import Any

SummaryValue = float | str
SummaryRow = dict[str, SummaryValue]


REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.append(str(REPO_ROOT))

from paths import BASELINES_DIR, SINGLE_PING_SCRIPT


def _list_single_ping_pids() -> list[int]:
    try:
        out = subprocess.check_output(["pgrep", "-f", SINGLE_PING_SCRIPT], text=True)
    except Exception:
        return []

    pids: list[int] = []
    for line in out.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            pid = int(line)
        except ValueError:
            continue
        if pid != os.getpid():
            pids.append(pid)
    return pids


def kill_existing_single_ping_instances(grace_s: float = 1.5) -> None:
    pids = _list_single_ping_pids()
    if not pids:
        return

    for pid in pids:
        try:
            os.kill(pid, signal.SIGTERM)
        except Exception:
            pass

    deadline = time.time() + max(0.1, grace_s)
    while time.time() < deadline:
        alive = _list_single_ping_pids()
        if not alive:
            return
        time.sleep(0.1)

    for pid in _list_single_ping_pids():
        try:
            os.kill(pid, signal.SIGKILL)
        except Exception:
            pass


class PILikeController:

    def __init__(
        self,
        target_delay,
        kp=0.55,
        ki=0.02,
        dt=0.1,
        u_min=0,
        u_max=64,
        deadband=0.03,
        integral_limit=0.75,
        max_step_up=0.35,
        max_step_down=0.60,
        ma_window=4,
        integral_bleed=0.90,
        ramp_error_threshold=0.35,
        ramp_step_up=1.0,
    ):
        self.target_delay = float(target_delay)
        self.kp = float(kp)
        self.ki = float(ki)
        self.dt = float(dt)

        self.u_min = float(u_min)
        self.u_max = float(u_max)
        self.deadband = float(deadband)
        self.integral_limit = float(integral_limit)
        self.max_step_up = float(max_step_up)
        self.max_step_down = float(max_step_down)
        self.integral_bleed = float(integral_bleed)

        self.ramp_error_threshold = float(ramp_error_threshold)
        self.ramp_step_up = float(ramp_step_up)

        self.integral = 0.0
        self.delay_history = deque(maxlen=max(1, int(ma_window)))
        self.u_state: float | None = None

    def _clip(self, x: float, lo: float, hi: float) -> float:
        if x < lo:
            return lo
        if x > hi:
            return hi
        return x

    def prime(self, current_u: int, latest_delay: float | None) -> None:
        self.u_state = float(current_u)
        self.integral = 0.0
        self.delay_history.clear()
        if latest_delay is not None and math.isfinite(float(latest_delay)) and float(latest_delay) >= 0.0:
            self.delay_history.append(float(latest_delay))

    def update(self, current_u: int, latest_delay: float | None) -> tuple[int, dict[str, float | bool | str | None]]:
        current_u_f = float(current_u)

        if self.u_state is None:
            self.u_state = current_u_f

        if latest_delay is None or not math.isfinite(float(latest_delay)) or float(latest_delay) < 0.0:
            return int(round(self.u_state)), {
                "filtered_delay": None,
                "error": 0.0,
                "integral": self.integral,
                "delta_u": 0.0,
                "valid_measurement": False,
                "mode": "hold",
            }

        latest_delay_f = float(latest_delay)
        self.delay_history.append(latest_delay_f)
        filtered_delay = sum(self.delay_history) / len(self.delay_history)

        error = (self.target_delay - filtered_delay) / max(self.target_delay, 1e-6)

        if abs(error) < self.deadband:
            error = 0.0
            self.integral *= self.integral_bleed

        
        if error > self.ramp_error_threshold:
            delta_u = self.ramp_step_up
            self.integral *= self.integral_bleed
            self.u_state = self._clip(self.u_state + delta_u, self.u_min, self.u_max)
            return int(round(self.u_state)), {
                "filtered_delay": filtered_delay,
                "error": error,
                "integral": self.integral,
                "delta_u": delta_u,
                "valid_measurement": True,
                "mode": "ramp_up",
            }

        at_upper = self.u_state >= self.u_max
        at_lower = self.u_state <= self.u_min
        pushing_up = error > 0.0
        pushing_down = error < 0.0

        if not ((at_upper and pushing_up) or (at_lower and pushing_down)):
            self.integral += error * self.dt
            self.integral = self._clip(self.integral, -self.integral_limit, self.integral_limit)

        raw_delta = self.kp * error + self.ki * self.integral

        if raw_delta >= 0.0:
            delta_u = min(raw_delta, self.max_step_up)
        else:
            delta_u = max(raw_delta, -self.max_step_down)

        self.u_state = self._clip(self.u_state + delta_u, self.u_min, self.u_max)

        return int(round(self.u_state)), {
            "filtered_delay": filtered_delay,
            "error": error,
            "integral": self.integral,
            "delta_u": delta_u,
            "valid_measurement": True,
            "mode": "track",
        }


def launch_single_ping(
    target_ip: str,
    target_port: int,
    control_host: str,
    control_port: int,
    stream_host: str,
    stream_port: int,
    ping_log_csv: str,
    retries: int = 20,
    delay: float = 0.5,
):

    kill_existing_single_ping_instances()

    print("Launching single_ping.py...")
    proc = subprocess.Popen(
        [
            sys.executable,
            SINGLE_PING_SCRIPT,
            target_ip,
            str(target_port),
            control_host,
            str(control_port),
            stream_host,
            str(stream_port),
            ping_log_csv,
            "append",
        ]
    )

    for attempt in range(1, retries + 1):
        time.sleep(delay)
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(0.5)
            s.connect((control_host, control_port))
            s.close()
            print(f"single_ping ready ({attempt}/{retries})")
            return proc
        except Exception:
            print(f"Waiting for single_ping control socket ({attempt}/{retries})...")

    raise RuntimeError(f"single_ping did not open control socket at {control_host}:{control_port}")


def connect_sender(addr: tuple[str, int], retries: int = 30, delay: float = 2.0):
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


def send_sender_control(conn: socket.socket, cmd: str, arg: float | int | None = None) -> int:
    payload: dict[str, Any] = {"cmd": cmd}
    if arg is not None:
        payload["arg"] = arg
    conn.sendall(json.dumps(payload).encode() + b"\n")

    buf = b""
    conn.settimeout(2.0)
    while b"\n" not in buf:
        chunk = conn.recv(4096)
        if not chunk:
            break
        buf += chunk
    conn.settimeout(None)

    reply = json.loads(buf.split(b"\n")[0])
    return int(reply["n"])


def request_ping_cooldown(control_host: str, control_port: int, seconds: float) -> None:
    payload = {"cmd": "cooldown", "seconds": max(0.0, float(seconds))}
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(1.0)
        s.connect((control_host, control_port))
        s.sendall(json.dumps(payload).encode() + b"\n")
        try:
            s.recv(4096)
        except Exception:
            pass
        s.close()
    except Exception as e:
        print(f"single_ping control error: {e}")


def request_ping_shutdown(control_host: str, control_port: int) -> None:
    payload = {"cmd": "shutdown"}
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(1.0)
        s.connect((control_host, control_port))
        s.sendall(json.dumps(payload).encode() + b"\n")
        try:
            s.recv(4096)
        except Exception:
            pass
        s.close()
    except Exception:
        pass


def connect_ping_stream(host: str, port: int, retries: int = 30, delay: float = 0.2) -> socket.socket:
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


class PingStreamReader:
    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.sock = connect_ping_stream(host, port)
        self.buf = ""

        self.latest_ping_ts = 0.0
        self.last_delay: float | None = None
        self.delay_source = "none"

    def reconnect(self) -> None:
        try:
            self.sock.close()
        except Exception:
            pass
        self.sock = connect_ping_stream(self.host, self.port)
        self.buf = ""

    def clear(self) -> None:
        self.buf = ""
        self.latest_ping_ts = 0.0
        self.last_delay = None
        self.delay_source = "none"

        while True:
            try:
                chunk = self.sock.recv(4096)
                if not chunk:
                    break
            except BlockingIOError:
                break
            except Exception:
                self.reconnect()
                break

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

        return new_count

    def read_latest_delay(self) -> tuple[float, float | None, str]:
        self.drain()

        if self.last_delay is None:
            return 0.0, None, self.delay_source

        if self.delay_source == "timestamp_age" and self.latest_ping_ts > 0.0:
            return self.latest_ping_ts, max(0.0, time.time() - self.latest_ping_ts), self.delay_source

        return self.latest_ping_ts, float(self.last_delay), self.delay_source

    def close(self) -> None:
        try:
            self.sock.close()
        except Exception:
            pass


def wait_for_first_valid_ping(
    ping_reader: PingStreamReader,
    timeout_s: float = 20.0,
    poll_s: float = 0.05,
) -> tuple[bool, float | None, str]:
    deadline = time.time() + max(0.0, float(timeout_s))
    while time.time() < deadline:
        _, delay, source = ping_reader.read_latest_delay()
        if delay is not None and math.isfinite(delay) and delay >= 0.0:
            return True, delay, source
        time.sleep(max(0.01, float(poll_s)))
    return False, None, "none"


def move_workers_to(
    conn: socket.socket,
    current_workers: int,
    target_workers: int,
) -> tuple[int, list[tuple[float, str, int]]]:
    n = int(current_workers)
    target = int(target_workers)
    changes: list[tuple[float, str, int]] = []

    while n < target:
        n = send_sender_control(conn, "up")
        changes.append((time.time(), "up", n))

    while n > target:
        n = send_sender_control(conn, "down")
        changes.append((time.time(), "down", n))

    return n, changes


def summarize_episode_metrics(
    target_delay: float,
    measured_delays: list[float],
    filtered_delays: list[float],
    worker_counts: list[int],
) -> dict[str, float]:
    metrics: dict[str, float] = {
        "valid_samples": float(len(measured_delays)),
        "mean_delay": float("inf"),
        "mean_filtered_delay": float("inf"),
        "mean_abs_error": float("inf"),
        "rmse": float("inf"),
        "mean_workers": float("inf"),
    }

    if measured_delays:
        mean_delay = sum(measured_delays) / len(measured_delays)
        mae = sum(abs(d - target_delay) for d in measured_delays) / len(measured_delays)
        rmse = math.sqrt(sum((d - target_delay) ** 2 for d in measured_delays) / len(measured_delays))
        metrics["mean_delay"] = mean_delay
        metrics["mean_abs_error"] = mae
        metrics["rmse"] = rmse

    if filtered_delays:
        metrics["mean_filtered_delay"] = sum(filtered_delays) / len(filtered_delays)

    if worker_counts:
        metrics["mean_workers"] = sum(worker_counts) / len(worker_counts)

    return metrics


def run_single_episode(args, log_csv_path: str, episode_idx: int = 1, episode_total: int = 1):
    ping_proc = launch_single_ping(
        target_ip=args.target_ip,
        target_port=args.target_port,
        control_host=args.ping_control_host,
        control_port=args.ping_control_port,
        stream_host=args.ping_stream_host,
        stream_port=args.ping_stream_port,
        ping_log_csv=args.ping_log_csv,
    )

    conn = connect_sender((args.sender_host, args.sender_port))
    ping_reader = PingStreamReader(args.ping_stream_host, args.ping_stream_port)
    num_workers = send_sender_control(conn, "start", arg=args.sender_sleep)

    request_ping_cooldown(args.ping_control_host, args.ping_control_port, args.cooldown_s)
    send_sender_control(conn, "pause", arg=args.cooldown_s)
    send_sender_control(conn, "reset", arg=0)
    num_workers = 0
    time.sleep(max(0.0, args.cooldown_s * 0.5))
    num_workers = send_sender_control(conn, "start", arg=args.sender_sleep)

    ping_reader.clear()
    ping_ready, first_delay, first_source = wait_for_first_valid_ping(
        ping_reader,
        timeout_s=args.ping_startup_timeout_s,
        poll_s=args.ping_startup_poll_s,
    )

    if ping_ready:
        print(
            f"Episode {episode_idx}/{episode_total}: first valid ping received "
            f"({first_delay:.3f}s, source={first_source})"
        )
    else:
        print(
            f"Episode {episode_idx}/{episode_total}: WARNING no valid ping before control loop start; "
            f"controller will hold until ping data arrives"
        )

    controller = PILikeController(
        target_delay=args.target_delay,
        kp=args.kp,
        ki=args.ki,
        dt=args.dt,
        u_min=args.u_min,
        u_max=args.u_max,
        deadband=args.deadband,
        integral_limit=args.integral_limit,
        max_step_up=args.max_step_up,
        max_step_down=args.max_step_down,
        ma_window=args.ma_window,
        integral_bleed=args.integral_bleed,
        ramp_error_threshold=args.ramp_error_threshold,
        ramp_step_up=args.ramp_step_up,
    )
    controller.prime(num_workers, first_delay)

    measured_delays: list[float] = []
    filtered_delays: list[float] = []
    worker_counts: list[int] = []

    os.makedirs(os.path.dirname(log_csv_path), exist_ok=True)
    with open(log_csv_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            "episode",
            "step",
            "timestamp",
            "latest_ping_ts",
            "measured_delay",
            "measurement_source",
            "filtered_delay",
            "error",
            "integral",
            "delta_u",
            "mode",
            "num_workers",
            "target_workers",
            "target_delay",
            "kp",
            "ki",
        ])

        target_u = max(args.u_min, min(args.u_max, args.start_workers))
        n_steps = int(args.duration_s / args.dt)
        print(
            f"Episode {episode_idx}/{episode_total}: running PI-like baseline for {n_steps} control steps "
            f"(dt={args.dt}s), kp={args.kp}, ki={args.ki}, log={log_csv_path}"
        )

        for step in range(1, n_steps + 1):
            tick = time.time()

            num_workers, _worker_changes = move_workers_to(conn, num_workers, target_u)

            latest_ping_ts, measured_delay, measurement_source = ping_reader.read_latest_delay()
            next_target_u, info = controller.update(num_workers, measured_delay)

            if measured_delay is not None and math.isfinite(measured_delay) and measured_delay >= 0.0:
                measured_delays.append(float(measured_delay))
            if info["filtered_delay"] is not None:
                filtered_delays.append(float(info["filtered_delay"]))
            worker_counts.append(int(num_workers))

            row = [
                episode_idx,
                step,
                tick,
                latest_ping_ts,
                "" if measured_delay is None else measured_delay,
                measurement_source,
                "" if info["filtered_delay"] is None else info["filtered_delay"],
                info["error"],
                info["integral"],
                info["delta_u"],
                info.get("mode", ""),
                num_workers,
                next_target_u,
                args.target_delay,
                args.kp,
                args.ki,
            ]
            writer.writerow(row)
            f.flush()

            delay_str = "NA" if measured_delay is None else f"{measured_delay:.3f}s"
            filt_val = info["filtered_delay"]
            filt_str = "NA" if filt_val is None else f"{filt_val:.3f}s"

            print(
                f"step={step} delay={delay_str} src={measurement_source} filt={filt_str} "
                f"mode={info.get('mode', 'na')} err={info['error']:.3f} "
                f"du={info['delta_u']:.3f} workers={num_workers}->{next_target_u}"
            )

            target_u = next_target_u

            elapsed = time.time() - tick
            if elapsed < args.dt:
                time.sleep(args.dt - elapsed)

    try:
        send_sender_control(conn, "reset", arg=0)
        send_sender_control(conn, "pause")
    except Exception:
        pass

    try:
        conn.close()
    except Exception:
        pass

    try:
        ping_reader.close()
    except Exception:
        pass

    request_ping_shutdown(args.ping_control_host, args.ping_control_port)

    if ping_proc is not None:
        try:
            ping_proc.wait(timeout=2.0)
        except Exception:
            try:
                ping_proc.terminate()
                ping_proc.wait(timeout=2.0)
            except Exception:
                try:
                    ping_proc.kill()
                except Exception:
                    pass

    kill_existing_single_ping_instances()

    summary = summarize_episode_metrics(
        target_delay=args.target_delay,
        measured_delays=measured_delays,
        filtered_delays=filtered_delays,
        worker_counts=worker_counts,
    )
    summary["episode"] = float(episode_idx)
    summary["kp"] = float(args.kp)
    summary["ki"] = float(args.ki)

    print(
        f"Episode {episode_idx}/{episode_total} summary: "
        f"mean_delay={summary['mean_delay']:.4f}, "
        f"mae={summary['mean_abs_error']:.4f}, "
        f"rmse={summary['rmse']:.4f}, "
        f"valid_samples={int(summary['valid_samples'])}"
    )

    return summary


def parse_float_grid(spec: str) -> list[float]:
    values: list[float] = []
    for part in spec.split(","):
        token = part.strip()
        if not token:
            continue
        values.append(float(token))
    if not values:
        raise ValueError("Empty grid specification")
    return values


def write_summary_csv(path: str, rows: list[SummaryRow]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fieldnames = [
        "phase",
        "kp",
        "ki",
        "episode",
        "mean_delay",
        "mean_filtered_delay",
        "mean_abs_error",
        "rmse",
        "mean_workers",
        "valid_samples",
    ]
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def average_metric(rows: list[SummaryRow], key: str) -> float:
    if not rows:
        return float("inf")
    vals = [float(r[key]) for r in rows if math.isfinite(float(r[key]))]
    if not vals:
        return float("inf")
    return sum(vals) / len(vals)


def run_episodes_with_fixed_gains(
    args,
    episodes: int,
    log_dir: str,
    log_prefix: str,
    phase_name: str,
) -> list[SummaryRow]:
    os.makedirs(log_dir, exist_ok=True)
    summaries: list[SummaryRow] = []

    for ep in range(1, episodes + 1):
        ts = time.strftime("%Y%m%d_%H%M%S")
        ep_log = os.path.join(
            log_dir,
            f"{log_prefix}_{phase_name}_kp{args.kp:.4f}_ki{args.ki:.4f}_ep{ep:02d}_{ts}.csv",
        )
        summary = run_single_episode(args, ep_log, ep, episodes)
        summary_row: SummaryRow = dict(summary)
        summary_row["phase"] = phase_name
        summaries.append(summary_row)

    return summaries


def tune_controller(args) -> tuple[float, float, list[SummaryRow]]:
    kp_values = parse_float_grid(args.kp_grid)
    ki_values = parse_float_grid(args.ki_grid)
    gain_pairs = list(product(kp_values, ki_values))
    total_tune_episodes = max(0, int(args.tune_episodes))

    if total_tune_episodes <= 0:
        raise ValueError("--tune-episodes must be >= 1")
    if not gain_pairs:
        raise ValueError("Empty gain grid")

    tuning_rows: list[SummaryRow] = []
    pair_to_rows: dict[tuple[float, float], list[SummaryRow]] = {}
    tested_pairs: list[tuple[float, float]] = []
    best_kp = float(args.kp)
    best_ki = float(args.ki)
    best_score = float("inf")
    best_delay_gap = float("inf")

    print("\n=== TUNING PHASE ===")
    print(f"Target delay: {args.target_delay}s")
    print(f"Total tuning episodes: {total_tune_episodes}")
    print(f"Gain pairs in grid: {len(gain_pairs)}")
    print(f"Kp grid: {kp_values}")
    print(f"Ki grid: {ki_values}\n")

    for ep in range(1, total_tune_episodes + 1):
        kp, ki = gain_pairs[(ep - 1) % len(gain_pairs)]
        args.kp = float(kp)
        args.ki = float(ki)

        pair_log_dir = os.path.join(
            args.log_dir,
            "tuning",
            f"kp_{kp:.4f}_ki_{ki:.4f}",
        )
        ts = time.strftime("%Y%m%d_%H%M%S")
        ep_log = os.path.join(
            pair_log_dir,
            f"{args.log_prefix}_tuning_kp{args.kp:.4f}_ki{args.ki:.4f}_ep{ep:02d}_{ts}.csv",
        )

        print(f"\nTuning episode {ep}/{total_tune_episodes}: kp={kp:.4f}, ki={ki:.4f}")
        summary = run_single_episode(args, ep_log, ep, total_tune_episodes)
        summary_row: SummaryRow = dict(summary)
        summary_row["phase"] = "tuning"
        tuning_rows.append(summary_row)

        key = (float(kp), float(ki))
        if key not in pair_to_rows:
            pair_to_rows[key] = []
            tested_pairs.append(key)
        pair_to_rows[key].append(summary_row)

    for kp, ki in tested_pairs:
        pair_rows = pair_to_rows[(kp, ki)]
        avg_mae = average_metric(pair_rows, "mean_abs_error")
        avg_mean_delay = average_metric(pair_rows, "mean_delay")
        delay_gap = abs(avg_mean_delay - args.target_delay)

        print(
            f"kp={kp:.4f}, ki={ki:.4f}, episodes={len(pair_rows)} -> "
            f"avg_mae={avg_mae:.4f}, avg_mean_delay={avg_mean_delay:.4f}, "
            f"delay_gap={delay_gap:.4f}"
        )

        # Primary criterion: mean absolute error from target.
        # Tie-breaker: absolute gap between average delay and target.
        if avg_mae < best_score or (math.isclose(avg_mae, best_score) and delay_gap < best_delay_gap):
            best_score = avg_mae
            best_delay_gap = delay_gap
            best_kp = float(kp)
            best_ki = float(ki)

    print("\n=== BEST TUNING ===")
    print(
        f"Selected kp={best_kp:.4f}, ki={best_ki:.4f} "
        f"(avg_mae={best_score:.4f}, delay_gap={best_delay_gap:.4f})"
    )

    tuning_summary_csv = os.path.join(args.log_dir, "tuning_summary.csv")
    write_summary_csv(tuning_summary_csv, tuning_rows)
    print(f"Tuning summary written to: {tuning_summary_csv}")

    return best_kp, best_ki, tuning_rows


def evaluate_with_best_gains(args, best_kp: float, best_ki: float) -> list[SummaryRow]:
    args.kp = float(best_kp)
    args.ki = float(best_ki)

    print("\n=== EVALUATION PHASE ===")
    print(
        f"Frozen gains for evaluation: kp={args.kp:.4f}, ki={args.ki:.4f}, "
        f"episodes={args.eval_episodes}"
    )

    eval_log_dir = os.path.join(args.log_dir, "evaluation")
    eval_rows = run_episodes_with_fixed_gains(
        args=args,
        episodes=args.eval_episodes,
        log_dir=eval_log_dir,
        log_prefix=args.log_prefix,
        phase_name="evaluation",
    )

    eval_summary_csv = os.path.join(args.log_dir, "evaluation_summary.csv")
    write_summary_csv(eval_summary_csv, eval_rows)
    print(f"Evaluation summary written to: {eval_summary_csv}")

    avg_mae = average_metric(eval_rows, "mean_abs_error")
    avg_delay = average_metric(eval_rows, "mean_delay")
    avg_rmse = average_metric(eval_rows, "rmse")

    print("\n=== FINAL EVALUATION SUMMARY ===")
    print(f"kp={args.kp:.4f}, ki={args.ki:.4f}")
    print(f"avg_mean_delay={avg_delay:.4f}")
    print(f"avg_mae={avg_mae:.4f}")
    print(f"avg_rmse={avg_rmse:.4f}")

    return eval_rows


def run_baseline(args):
    if args.do_tuning:
        best_kp, best_ki, _tuning_rows = tune_controller(args)
        evaluate_with_best_gains(args, best_kp, best_ki)
    else:
        eval_rows = run_episodes_with_fixed_gains(
            args=args,
            episodes=args.eval_episodes,
            log_dir=os.path.join(args.log_dir, "evaluation"),
            log_prefix=args.log_prefix,
            phase_name="evaluation",
        )
        eval_summary_csv = os.path.join(args.log_dir, "evaluation_summary.csv")
        write_summary_csv(eval_summary_csv, eval_rows)
        print(f"Evaluation summary written to: {eval_summary_csv}")


def build_arg_parser():
    parser = argparse.ArgumentParser(
        description="PI-like baseline controller for external sender + ping"
    )
    parser.add_argument("--target-ip", default="192.168.0.13")
    parser.add_argument("--target-port", type=int, default=80)
    parser.add_argument("--sender-host", default="192.168.0.11")
    parser.add_argument("--sender-port", type=int, default=9999)
    parser.add_argument("--sender-sleep", type=float, default=0.08)

    parser.add_argument("--ping-control-host", default="127.0.0.1")
    parser.add_argument("--ping-control-port", type=int, default=9998)
    parser.add_argument("--ping-stream-host", default="127.0.0.1")
    parser.add_argument("--ping-stream-port", type=int, default=9997)
    parser.add_argument("--ping-startup-timeout-s", type=float, default=20.0)
    parser.add_argument("--ping-startup-poll-s", type=float, default=0.05)

    parser.add_argument("--start-workers", type=int, default=1)
    parser.add_argument("--u-min", type=int, default=0)
    parser.add_argument("--u-max", type=int, default=64)

    parser.add_argument("--duration-s", type=float, default=416.0)
    parser.add_argument("--dt", type=float, default=0.1)
    parser.add_argument("--target-delay", type=float, default=7)

    # Controller defaults
    parser.add_argument("--kp", type=float, default=0.32)
    parser.add_argument("--ki", type=float, default=0.00)
    parser.add_argument("--deadband", type=float, default=0.04)
    parser.add_argument("--integral-limit", type=float, default=0.40)
    parser.add_argument("--max-step-up", type=float, default=0.12)
    parser.add_argument("--max-step-down", type=float, default=0.45)
    parser.add_argument("--ma-window", type=int, default=5)
    parser.add_argument("--integral-bleed", type=float, default=0.85)
    parser.add_argument("--ramp-error-threshold", type=float, default=0.18)
    parser.add_argument("--ramp-step-up", type=float, default=0.35)
    parser.add_argument("--cooldown-s", type=float, default=10.0)


    parser.add_argument("--do-tuning", dest="do_tuning", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument(
        "--no-tuning",
        dest="do_tuning",
        action="store_false",
        help="Skip grid-search tuning and evaluate with the provided kp/ki.",
    )
    parser.set_defaults(do_tuning=True)
    parser.add_argument(
        "--tune-episodes",
        type=int,
        default=5,
        help="Total number of tuning episodes across the full kp/ki grid.",
    )
    parser.add_argument("--eval-episodes", type=int, default=20)
    parser.add_argument("--kp-grid", default="0.10,0.20,0.32,0.45,0.60")
    parser.add_argument("--ki-grid", default="0.00,0.01,0.02,0.04")

    parser.add_argument(
        "--log-csv",
        default=os.fspath(BASELINES_DIR / "preds/7/pi_baseline_log_fin2.csv"),
    )
    parser.add_argument(
        "--log-dir",
        default=os.fspath(BASELINES_DIR / "preds/7/episodes_pi_fin2"),
    )
    parser.add_argument("--log-prefix", default="pi_baseline")
    parser.add_argument(
        "--ping-log-csv",
        default=os.fspath(BASELINES_DIR / "preds/7/pi_7_ping_fin2_.csv"),
    )

    return parser


if __name__ == "__main__":
    args = build_arg_parser().parse_args()
    run_baseline(args)
