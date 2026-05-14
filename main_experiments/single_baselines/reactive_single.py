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

OUTPUT_DIR = os.fspath(BASELINES_DIR / "preds/0.5/single_sender_0.5_fins")

ATTACK_DURATION  = 416.866
NUM_EPISODES     = 20
STABLE_THRESHOLD = 0.5
STABLE_COUNT     = 10

target = 0.5


def launch_single_ping(target_ip: str, target_port: int,
                       control_host: str = SINGLE_PING_CONTROL_HOST,
                       control_port: int = SINGLE_PING_CONTROL_PORT,
                       stream_host: str = SINGLE_PING_STREAM_HOST,
                       stream_port: int = SINGLE_PING_STREAM_PORT,
                       retries: int = 20, delay = 0.1):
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


def connect_sender(host: str = SENDER_LOOP_HOST, port: int = SENDER_LOOP_PORT,
                   retries: int = 30, delay: float = 1.0) -> socket.socket:
    for attempt in range(1, retries + 1):
        conn = None
        try:
            conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            conn.connect((host, port))
            print(f"Connected to sender_loop at {host}:{port}")
            return conn
        except ConnectionRefusedError:
            print(f"sender_loop not ready ({attempt}/{retries}), retrying in {delay}s...")
            if conn is not None:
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


def run_episode(conn: socket.socket, ping_reader: PingStreamReader, episode: int):
    target_ip   = "10.0.0.3"
    target_port = 80
    sleep       = 0.08

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    episode_file = os.path.join(OUTPUT_DIR, f"episode_{episode:02d}.csv")

    print(f"\n=== Episode {episode}/{NUM_EPISODES} ===")
    print(f"Writing to {episode_file}")

    num_workers = send_control(conn, "start", arg=sleep)
    print(f"Started with {num_workers} workers")

    attack_end = time.time() + ATTACK_DURATION

    with open(episode_file, "w") as file:
        file.write("time_stamp,num_workers,latency,phase\n")

        print(f"[episode {episode}][attack] Running for {ATTACK_DURATION}s...")
        while time.time() < attack_end:
            latency = ping_reader.latency()
            print(f"[episode {episode}][attack] workers={num_workers} latency={latency*1000:.0f}ms")

            if latency > target and num_workers > 0:
                num_workers = send_control(conn, "down")
            elif latency < target and num_workers < 64:
                num_workers = send_control(conn, "up")

            file.write(f"{time.time()},{num_workers},{latency:.4f},attack\n")
            file.flush()
            time.sleep(0.1)

        num_workers = send_control(conn, "stop")
        print(f"[episode {episode}][recovery] Attack stopped. Tracking recovery...")

        stable = 0
        while stable < STABLE_COUNT:
            latency = ping_reader.latency()

            if latency < STABLE_THRESHOLD:
                stable += 1
            else:
                stable = 0

            print(f"[episode {episode}][recovery] latency={latency*1000:.0f}ms stable={stable}/{STABLE_COUNT}")
            file.write(f"{time.time()},{num_workers},{latency:.4f},recovery\n")
            file.flush()
            time.sleep(0.1)

    print(f"[episode {episode}][recovery] Server stable after {stable} consecutive readings < {STABLE_THRESHOLD*1000:.0f}ms")


def stop_single_ping(ping_proc=None):
    ret = subprocess.call(["sudo", "pkill", "-f", "single_ping.py"])
    if ret == 0:
        print("single_ping killed.")
    else:
        print("single_ping not found (already dead?).")


def main(conn: socket.socket):
    target_ip   = "10.0.0.3"
    target_port = 80

    ping_proc = launch_single_ping(target_ip, target_port)
    ping_reader = PingStreamReader(connect_ping_stream())

    for episode in range(1, NUM_EPISODES + 1):
        run_episode(conn, ping_reader, episode)

    return ping_proc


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