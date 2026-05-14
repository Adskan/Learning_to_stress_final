import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from collections import deque

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.append(str(REPO_ROOT))

from paths import BASELINES_DIR, SINGLE_PING_SCRIPT

SINGLE_PING_CONTROL_HOST = "127.0.0.1"
SINGLE_PING_CONTROL_PORT = 9998
SINGLE_PING_STREAM_HOST  = "127.0.0.1"
SINGLE_PING_STREAM_PORT  = 9997
SENDER_LOOP_HOST         = "192.168.0.11"
SENDER_LOOP_PORT         = 9999
PING_TARGET_IP           = "192.168.0.13"
PING_TARGET_PORT         = 80

data_file = os.fspath(BASELINES_DIR / "fixed_rate/fixed_rate.csv")

MIN_WORKERS      = 1
MAX_WORKERS      = 20
SLEEP            = 0.08
RUN_DURATION     = 416
COOLDOWN_DURATION = 60
SAMPLE_INTERVAL  = 0.5
STABLE_THRESHOLD = 0.5
STABLE_COUNT     = 5

def launch_single_ping(target_ip: str, target_port: int,
                       control_host: str = SINGLE_PING_CONTROL_HOST,
                       control_port: int = SINGLE_PING_CONTROL_PORT,
                       stream_host: str = SINGLE_PING_STREAM_HOST,
                       stream_port: int = SINGLE_PING_STREAM_PORT,
                       retries: int = 20, delay: float = 0.5):
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(0.5)
        s.connect((control_host, control_port))
        s.close()
        print(f"single_ping already running on {control_host}:{control_port}")
        return None
    except Exception:
        pass

    print("Launching single_ping.py...")
    log = open("/tmp/single_ping.log", "w")
    proc = subprocess.Popen(
        [sys.executable, SINGLE_PING_SCRIPT,
         target_ip, str(target_port),
         control_host, str(control_port),
         stream_host, str(stream_port)],
        stdout=log, stderr=log,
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
            print(f"Waiting for single_ping ({attempt}/{retries})...")
    raise RuntimeError(f"single_ping did not open control socket at {control_host}:{control_port}")


def connect_sender(host: str = SENDER_LOOP_HOST, port: int = SENDER_LOOP_PORT,
                   retries: int = 30, delay: float = 2.0) -> socket.socket:
    for attempt in range(1, retries + 1):
        try:
            conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            conn.connect((host, port))
            print(f"Connected to sender_loop at {host}:{port}")
            return conn
        except ConnectionRefusedError:
            print(f"sender_loop not ready ({attempt}/{retries}), retrying in {delay}s...")
            conn.close()
            time.sleep(delay)
    raise RuntimeError(f"Could not connect to sender_loop at {host}:{port}")


def send_control(conn: socket.socket, cmd: str, arg=None) -> int:
    payload = {"cmd": cmd}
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


def connect_ping_stream(host: str = SINGLE_PING_STREAM_HOST, port: int = SINGLE_PING_STREAM_PORT,
                        retries: int = 30, delay: float = 0.2) -> socket.socket:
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
    def __init__(self, stream_sock: socket.socket):
        self.sock = stream_sock
        self.buf = ""
        self.history = deque(maxlen=64)

    def reconnect(self) -> None:
        try:
            self.sock.close()
        except Exception:
            pass
        self.sock = connect_ping_stream()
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
                ts = float(payload.get("ts", 0.0))
                if ts > 0.0:
                    self.history.append(ts)
                    new_count += 1
            except Exception:
                continue
        return new_count

    def latency(self) -> float:
        self.drain()
        if not self.history:
            return 999.0
        return max(0.0, time.time() - float(self.history[-1]))



POST_STABLE_WAIT  = 10


def set_workers(conn: socket.socket, target_n: int) -> int:
    """Reset to 1 worker via 'start', then ramp up/down to target_n."""
    current = send_control(conn, "start", arg=SLEEP)
    while current < target_n:
        current = send_control(conn, "up")
    while current > target_n:
        current = send_control(conn, "down")
    return current


def main(conn: socket.socket):
    ping_proc = launch_single_ping(PING_TARGET_IP, PING_TARGET_PORT)
    ping_reader = PingStreamReader(connect_ping_stream())

    os.makedirs(os.path.dirname(data_file), exist_ok=True)
    with open(data_file, "w") as f:
        f.write("time_stamp,num_workers,latency,phase\n")

        for n in range(MIN_WORKERS, MAX_WORKERS + 1):
            print(f"\n{'='*50}")
            print(f"[run_{n}] Setting {n} workers for {RUN_DURATION}s ...")
            num_workers = set_workers(conn, n)
            print(f"[run_{n}] Confirmed {num_workers} workers")
            run_end = time.time() + RUN_DURATION
            while time.time() < run_end:
                remaining = max(0, run_end - time.time())
                latency = ping_reader.latency()
                print(f"[run_{n}] workers={num_workers}  remaining={remaining:.0f}s")
                f.write(f"{time.time()},{num_workers},{latency:.4f},run_{n}\n")
                f.flush()
                time.sleep(SAMPLE_INTERVAL)

            num_workers = send_control(conn, "stop")
            print(f"[cooldown_{n}] Stopped. Waiting for latency < {STABLE_THRESHOLD*1000:.0f}ms x{STABLE_COUNT}...")
            stable = 0
            while stable < STABLE_COUNT:
                latency = ping_reader.latency()
                if latency < STABLE_THRESHOLD:
                    stable += 1
                else:
                    stable = 0
                print(f"[cooldown_{n}] latency={latency*1000:.0f}ms  stable={stable}/{STABLE_COUNT}")
                f.write(f"{time.time()},{num_workers},{latency:.4f},cooldown_{n}\n")
                f.flush()
                time.sleep(SAMPLE_INTERVAL)

            print(f"[cooldown_{n}] Stable — waiting {POST_STABLE_WAIT}s more before next level...")
            extra_end = time.time() + POST_STABLE_WAIT
            while time.time() < extra_end:
                latency = ping_reader.latency()
                f.write(f"{time.time()},{num_workers},{latency:.4f},cooldown_{n}\n")
                f.flush()
                time.sleep(SAMPLE_INTERVAL)

        print("\nSweep complete.")
    return ping_proc


def stop_single_ping(ping_proc=None):
    ret = subprocess.call(["sudo", "pkill", "-f", "single_ping.py"])
    if ret == 0:
        print("single_ping killed.")
    else:
        print("single_ping not found (already dead?).")



if __name__ == "__main__":
    conn = None
    ping_proc = None
    try:
        conn = connect_sender()
        ping_proc = main(conn)
    except KeyboardInterrupt:
        print("Interrupted — stopping sender_loop...")
    finally:
        if conn:
            try:
                send_control(conn, "stop")
                print("Sent 'stop' to sender_loop.")
            except Exception as e:
                print(f"Could not send stop: {e}")
            conn.close()
        stop_single_ping(ping_proc)
        sys.exit(0)