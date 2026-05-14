import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.append(str(REPO_ROOT))

from paths import BASELINES_DIR, HELLO_HISTORY_DIR, SINGLE_PING_SCRIPT

SINGLE_PING_CONTROL_HOST = "127.0.0.1"
SINGLE_PING_CONTROL_PORT = 9998
SENDER_LOOP_HOST         = "192.168.0.11"
SENDER_LOOP_PORT         = 9999
LATENCY_HISTORY_FILE     = os.fspath(HELLO_HISTORY_DIR / "latency_history")
DATA_DIR                 = os.fspath(BASELINES_DIR)

ATTACK_DURATION  = 600
STABLE_THRESHOLD = 0.5
STABLE_COUNT     = 10
EPISODES         = 10
TARGET_DELAY     = 0.5


def launch_single_ping(target_ip: str, target_port: int,
                       control_host: str = SINGLE_PING_CONTROL_HOST,
                       control_port: int = SINGLE_PING_CONTROL_PORT,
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
         control_host, str(control_port)],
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
        conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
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


def read_latency() -> float:
    try:
        with open(LATENCY_HISTORY_FILE, "r") as f:
            samples = [float(x) for x in f.read().split() if x]
        if len(samples) < 2:
            return 999.0
        samples.sort()
        now = time.time()
        all_samples = samples + [now]
        intervals = [all_samples[i + 1] - all_samples[i] for i in range(len(all_samples) - 1)]
        return max(0.0, sum(intervals) / len(intervals))
    except Exception:
        return 999.0


def main(conn: socket.socket, episode: int):
    target_ip = "10.0.0.3"
    target_port = 80
    sleep = 0.08

    episode_file = os.path.join(DATA_DIR, f"moving_average_0.5s_ep{episode}.csv")

    ping_proc = launch_single_ping(target_ip, target_port)
    num_workers = send_control(conn, "start", arg=sleep)
    print(f"Started with {num_workers} workers")

    attack_end = time.time() + ATTACK_DURATION

    os.makedirs(DATA_DIR, exist_ok=True)
    with open(episode_file, "w") as file:
        file.write("time_stamp,num_workers,latency,phase\n")

        print(f"[attack] Episode {episode}/{EPISODES} running for {ATTACK_DURATION}s...")
        while time.time() < attack_end:
            latency = read_latency()
            print(f"[attack] workers={num_workers}  latency={latency * 1000:.0f}ms")
            if latency > TARGET_DELAY and num_workers > 0:
                num_workers = send_control(conn, "down")
            elif latency < TARGET_DELAY and num_workers < 64:
                num_workers = send_control(conn, "up")
            file.write(f"{time.time()},{num_workers},{latency:.4f},attack\n")
            file.flush()
            time.sleep(0.08)

        num_workers = send_control(conn, "stop")
        print("[recovery] Attack stopped. Tracking recovery...")
        stable = 0
        while stable < STABLE_COUNT:
            latency = read_latency()
            if latency < STABLE_THRESHOLD:
                stable += 1
            else:
                stable = 0
            print(f"[recovery] latency={latency * 1000:.0f}ms  stable={stable}/{STABLE_COUNT}")
            file.write(f"{time.time()},{num_workers},{latency:.4f},recovery\n")
            file.flush()
            time.sleep(0.5)

        print(f"[recovery] Server stable after {stable} consecutive readings < {STABLE_THRESHOLD * 1000:.0f}ms")
    return ping_proc


def stop_single_ping():
    ret = subprocess.call(["sudo", "pkill", "-f", "single_ping.py"])
    if ret == 0:
        print("All single_ping.py processes killed.")
    else:
        print("single_ping.py not found (already dead?).")


if __name__ == "__main__":
    conn = None
    try:
        conn = connect_sender()

        for episode in range(1, EPISODES + 1):
            print(f"\n=== Episode {episode}/{EPISODES} ===")
            try:
                main(conn, episode)
            except KeyboardInterrupt:
                raise
            finally:
                try:
                    send_control(conn, "stop")
                    print("Sent 'stop' to sender_loop.")
                except Exception as e:
                    print(f"Could not send stop: {e}")

                stop_single_ping()
                time.sleep(2)

    except KeyboardInterrupt:
        print("Interrupted — stopping sender_loop...")
    finally:
        if conn:
            try:
                send_control(conn, "stop")
            except Exception:
                pass
            conn.close()
        stop_single_ping()
        sys.exit(0)