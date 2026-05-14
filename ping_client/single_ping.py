import time
import os
import sys
import socket
import threading
import json
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.append(str(REPO_ROOT))

from paths import BASELINES_DIR

TARGET_IP   = sys.argv[1] if len(sys.argv) > 1 else "10.0.0.3"
TARGET_PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 80
CONTROL_HOST = sys.argv[3] if len(sys.argv) > 3 else "127.0.0.1"
CONTROL_PORT = int(sys.argv[4]) if len(sys.argv) > 4 else 9998
STREAM_HOST = sys.argv[5] if len(sys.argv) > 5 else "127.0.0.1"
STREAM_PORT = int(sys.argv[6]) if len(sys.argv) > 6 else 9997
PING_LOG_PATH_ARG = sys.argv[7] if len(sys.argv) > 7 else None
PING_LOG_RESET_ARG = str(sys.argv[8]).strip().lower() if len(sys.argv) > 8 else "append"

BASE_DIR             = os.path.dirname(os.path.abspath(__file__))
HELLOS_DIR           = os.path.join(BASE_DIR, "hellos")
LATENCY_FILE         = os.path.join(HELLOS_DIR, "latency")
LATENCY_HISTORY_FILE = os.path.join(HELLOS_DIR, "latency_history")
LATENCY_HISTORY_N    = 3
REACTIVE_PING_LOG    = os.fspath(BASELINES_DIR / "preds/stable/rl_ping.csv")
if PING_LOG_PATH_ARG:
    REACTIVE_PING_LOG = PING_LOG_PATH_ARG

pause_until = 0.0
pause_lock = threading.Lock()
run_event = threading.Event()
run_event.set()  # start in running state
shutdown_event = threading.Event()
subscribers = set()
subscribers_lock = threading.Lock()


def _prepare_ping_log() -> None:
    os.makedirs(os.path.dirname(REACTIVE_PING_LOG), exist_ok=True)
    reset_requested = PING_LOG_RESET_ARG in {"1", "true", "yes", "truncate", "reset"}

    if reset_requested:
        with open(REACTIVE_PING_LOG, "w") as f:
            f.write("new_run\n")
            f.write("time_stamp\n")
        return

    if not os.path.exists(REACTIVE_PING_LOG):
        with open(REACTIVE_PING_LOG, "w") as f:
            f.write("new_run\n")
            f.write("time_stamp\n")


def set_cooldown(seconds: float) -> None:
    """Pause pinging for at least `seconds` from now."""
    global pause_until
    seconds = max(0.0, float(seconds))
    with pause_lock:
        pause_until = max(pause_until, time.time() + seconds)
        deadline = pause_until
    run_event.clear()  # block the ping loop
    print(f"[single_ping] paused for {seconds}s")
    def _auto_resume(until: float):
        remaining = until - time.time()
        if remaining > 0:
            time.sleep(remaining)
        with pause_lock:
            if time.time() >= pause_until:
                run_event.set()
                print("[single_ping] resumed")
    threading.Thread(target=_auto_resume, args=(deadline,), daemon=True).start()


def is_paused() -> bool:
    return not run_event.is_set()


def _handle_control_client(conn: socket.socket) -> None:
    """Accept one JSON line command and optionally send an ack."""
    global pause_until
    try:
        conn.settimeout(1.0)
        data = b""
        while b"\n" not in data:
            chunk = conn.recv(4096)
            if not chunk:
                break
            data += chunk

        if not data:
            return

        payload = json.loads(data.decode().strip())
        cmd = str(payload.get("cmd", "")).lower()

        if cmd in {"cooldown", "pause"}:
            seconds = float(payload.get("seconds", 1.0))
            set_cooldown(seconds)
            conn.sendall(json.dumps({"ok": True, "paused_for": seconds}).encode() + b"\n")
        elif cmd == "resume":
            with pause_lock:
                pause_until = 0.0
            run_event.set()
            print("[single_ping] resumed via command")
            conn.sendall(json.dumps({"ok": True, "resumed": True}).encode() + b"\n")
        elif cmd == "status":
            with pause_lock:
                remaining = max(0.0, pause_until - time.time())
            paused = not run_event.is_set()
            conn.sendall(json.dumps({"ok": True, "paused": paused, "remaining": remaining}).encode() + b"\n")
        elif cmd in {"stop", "shutdown"}:
            shutdown_event.set()
            run_event.set()  # unblock run loop if currently paused
            conn.sendall(json.dumps({"ok": True, "stopping": True}).encode() + b"\n")
        else:
            conn.sendall(json.dumps({"ok": False, "error": "unknown cmd"}).encode() + b"\n")
    except Exception:
        pass
    finally:
        try:
            conn.close()
        except Exception:
            pass


def run_control_socket() -> None:
    """Control server for pause/cooldown commands."""
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((CONTROL_HOST, CONTROL_PORT))
    srv.listen(16)
    srv.settimeout(0.5)
    print(f"Control socket listening on {CONTROL_HOST}:{CONTROL_PORT}")

    try:
        while not shutdown_event.is_set():
            try:
                conn, _ = srv.accept()
            except socket.timeout:
                continue
            t = threading.Thread(target=_handle_control_client, args=(conn,), daemon=True)
            t.start()
    finally:
        try:
            srv.close()
        except Exception:
            pass


def _publish_ping(timestamp: float) -> None:
    payload = (json.dumps({"ts": float(timestamp)}) + "\n").encode("utf-8")
    dead = []
    with subscribers_lock:
        for conn in list(subscribers):
            try:
                conn.sendall(payload)
            except Exception:
                dead.append(conn)
        for conn in dead:
            subscribers.discard(conn)
            try:
                conn.close()
            except Exception:
                pass


def _handle_stream_client(conn: socket.socket) -> None:
    conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    with subscribers_lock:
        subscribers.add(conn)


def run_stream_socket() -> None:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((STREAM_HOST, STREAM_PORT))
    srv.listen(16)
    srv.settimeout(0.5)
    print(f"Stream socket listening on {STREAM_HOST}:{STREAM_PORT}")

    try:
        while not shutdown_event.is_set():
            try:
                conn, _ = srv.accept()
            except socket.timeout:
                continue
            _handle_stream_client(conn)
    finally:
        try:
            srv.close()
        except Exception:
            pass
        with subscribers_lock:
            for conn in list(subscribers):
                try:
                    conn.close()
                except Exception:
                    pass
            subscribers.clear()


def ping_server() -> None:
    """Ping server and write UNIX timestamp of last successful reply."""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(0.5)
        s.connect((TARGET_IP, TARGET_PORT))
        req = (
            f"GET / HTTP/1.1\r\n"
            f"Host: {TARGET_IP}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode()
        s.sendall(req)
        s.recv(4096)
        s.close()

        # Write timestamp only if not paused
        if run_event.is_set():
            os.makedirs(HELLOS_DIR, exist_ok=True)
            now = time.time()
            _publish_ping(now)
            with open(LATENCY_FILE, "w") as f:
                f.write(str(now))
            # rolling history of last N timestamps
            try:
                with open(LATENCY_HISTORY_FILE, "r") as f:
                    history = [float(x) for x in f.read().split() if x]
            except Exception:
                history = []
            history.append(now)
            history = history[-LATENCY_HISTORY_N:]
            with open(LATENCY_HISTORY_FILE, "w") as f:
                f.write("\n".join(str(x) for x in history))
            with open(REACTIVE_PING_LOG, "a") as f:
                f.write(f"{time.time()}\n")
    except Exception:
        pass  # no write on failure → timestamp gets stale → agent rewarded

def run_continuously() -> None:
    """Ping as fast as possible, no sleep."""
    ctrl = threading.Thread(target=run_control_socket, daemon=True)
    ctrl.start()
    stream = threading.Thread(target=run_stream_socket, daemon=True)
    stream.start()
    _prepare_ping_log()
    print(f"Pinging {TARGET_IP}:{TARGET_PORT} continuously...")
    while not shutdown_event.is_set():
        run_event.wait()  # blocks here when paused (event is clear), returns when running (event is set)
        if shutdown_event.is_set():
            break
        ping_server()


if __name__ == "__main__":
    run_continuously()