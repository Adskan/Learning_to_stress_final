import json
import os
import socket
import threading
import time
import random
from itertools import count
import sys
import re

CONTROL_HOST = "0.0.0.0"
CONTROL_PORT = 9999


def _default_target_ip() -> str:
    host = socket.gethostname()
    m = re.search(r"inter(\d+)$", host)
    if m:
        idx = int(m.group(1))
        return "10.0.0.3" if idx % 2 == 0 else "10.0.0.4"
    return "10.0.0.3"


def _default_source_ip() -> str | None:
    host = socket.gethostname()
    m = re.search(r"inter(\d+)$", host)
    if not m:
        return None
    idx = int(m.group(1))
    return f"192.168.0.{200 + idx}"


TARGET_IP = (
    sys.argv[1]
    if len(sys.argv) > 1
    else os.getenv("TARGET_IP", _default_target_ip())
)
TARGET_PORT = int(
    sys.argv[2]
    if len(sys.argv) > 2
    else os.getenv("TARGET_PORT", "80")
)
SOURCE_IP = os.getenv("SOURCE_IP", _default_source_ip() or "")


paths = [
"/",
"/items",
"/items?q=usb",
"/categories",
"/category/Electronics",
"/category/Office",
"/category/Kitchen",
"/category/Home",
"/category/Accessories",
"/stats",
"/about",
"/api",
"/api/items",
"/healthz"
]
sent = 0
errors = 0

lock = threading.Lock()
stop_event = threading.Event()
pause_event = threading.Event()
sleep_time = 0
pause_generation = 0
pause_lock = threading.Lock()
sleep_lock = threading.Lock()
worker_counter = count(1)

def fake_client_ip() -> str:
    return f"10.{random.randint(0, 255)}.{random.randint(0, 255)}.{random.randint(1, 254)}"

def worker(worker_id: int, target_ip: str, target_port: int, my_stop: threading.Event) -> None:
    global sent, errors
    while not stop_event.is_set() and not my_stop.is_set():
        while pause_event.is_set() and not stop_event.is_set() and not my_stop.is_set():
            time.sleep(0.01)

        path = "/items"
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(0.5)
            s.connect((target_ip, target_port))
            req = (
                b"GET " + path.encode("ascii", errors="ignore") + b" HTTP/1.1\r\n"
                + f"Host: {target_ip}\r\n".encode()
                + b"User-Agent: get_sender\r\n"
                + b"Connection: close\r\n\r\n"
            )
            s.sendall(req)
           
            time.sleep(sleep_time)
            s.close()
            with lock:
                sent += 1
        except Exception:
            try:
                s.close()
            except Exception:
                pass
            with lock:
                errors += 1
            
def setup_listener():
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((CONTROL_HOST, CONTROL_PORT))
    sock.listen(1)
    return sock

def accept_connection(sock):
    conn, _ = sock.accept()
    return conn

def next_message(conn, recv_buffer: bytearray) -> dict:
    # Keep unread bytes so back-to-back commands are not dropped.
    while b"\n" not in recv_buffer:
        chunk = conn.recv(4096)
        if not chunk:
            raise ConnectionResetError("RL env disconnected")
        recv_buffer.extend(chunk)

    newline_idx = recv_buffer.index(b"\n")
    line = bytes(recv_buffer[:newline_idx])
    del recv_buffer[:newline_idx + 1]
    return json.loads(line)


def send_reply(conn, n_threads: int) -> None:
    try:
        conn.sendall(json.dumps({"n": n_threads}).encode() + b"\n")
    except Exception:
        pass
    
    
def start_thread(num: int, save_array: list[tuple[threading.Thread, threading.Event]]):
    for i in range(num):
        my_stop = threading.Event()
        worker_id = next(worker_counter)
        t = threading.Thread(
            target=worker,
            kwargs={
                "worker_id":   worker_id,
                "target_ip":   TARGET_IP,
                "target_port": TARGET_PORT,
                "my_stop":     my_stop,
            },
            daemon=True,
        )
        t.start()
        save_array.append((t, my_stop))


def probe_target(target_ip: str, target_port: int) -> None:
    s = None
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(2.0)
        s.connect((target_ip, target_port))
        print(f"[sender_loop] preflight OK -> {target_ip}:{target_port}")
    except Exception as e:
        print(f"[sender_loop] preflight FAIL -> {target_ip}:{target_port} ({type(e).__name__}: {e})")
    finally:
        try:
            if s is not None:
                s.close()
        except Exception:
            pass
        
def communication_manager():
    global sleep_time, pause_generation
    threads = []
    recv_buffer = bytearray()
    print(f"listener setup (target={TARGET_IP}:{TARGET_PORT}, source={SOURCE_IP or 'auto'})")
    probe_target(TARGET_IP, TARGET_PORT)
    sock = setup_listener()
    print("accept_conn")
    conn = accept_connection(sock)
    print("accepted")
    while True:
        try:
            message = next_message(conn, recv_buffer)  # blocks until next message
        except ConnectionResetError:
            print("[sender_loop] RL env disconnected — killing all threads")
            stop_event.set()
            for t, my_stop in threads:
                my_stop.set()
                t.join(timeout=3.0)
            threads = []
            stop_event.clear()
            pause_event.clear()
            with pause_lock:
                pause_generation += 1
            conn = accept_connection(sock)
            recv_buffer.clear()
            continue
        cmd = message["cmd"]
        arg = message.get("arg", message.get("args", 0))
        print(f"[sender_loop] cmd={cmd} arg={arg} threads_before={len(threads)}")
        match cmd:
            case "start":
                stop_event.set()
                for t, my_stop in threads:
                    my_stop.set()
                    t.join(timeout=3.0)
                threads = []
                stop_event.clear()
                pause_event.clear()
                with pause_lock:
                    pause_generation += 1
                with sleep_lock:
                    sleep_time = float(arg)
                start_thread(1, threads)
            case "up":
                if len(threads) < 64:
                    start_thread(1, threads)
                else:
                    print(f"[sender_loop] WARNING: at cap ({len(threads)} threads), ignoring 'up'")
            case "down":
                if threads:
                    t, my_stop = threads.pop()
                    my_stop.set()
                    # Avoid blocking the command loop on socket timeout.
            case "pause":
                pause_event.set()
                with pause_lock:
                    pause_generation += 1
                    my_generation = pause_generation
                try:
                    pause_for = float(arg)
                except (TypeError, ValueError):
                    pause_for = 0.0

                if pause_for > 0.0:
                    def _auto_resume(delay_s: float, generation: int):
                        time.sleep(delay_s)
                        with pause_lock:
                            still_valid = generation == pause_generation
                        if still_valid:
                            pause_event.clear()

                    threading.Thread(target=_auto_resume, args=(pause_for, my_generation), daemon=True).start()
            case "resume":
                pause_event.clear()
                with pause_lock:
                    pause_generation += 1
            case "reset":
                target = int(arg)
                stop_event.set()
                deadline = time.time() + 3.0
                for t, my_stop in threads:
                    my_stop.set()
                    remaining = max(0.0, deadline - time.time())
                    t.join(timeout=remaining)
                threads = []
                stop_event.clear()
                pause_event.clear()
                with pause_lock:
                    pause_generation += 1
                start_thread(target, threads)
            case "stop":
                stop_event.set()
                pause_event.clear()
                deadline = time.time() + 3.0
                for t, my_stop in threads:
                    my_stop.set()
                    remaining = max(0.0, deadline - time.time())
                    t.join(timeout=remaining)
                threads = []
                stop_event.clear()
                with pause_lock:
                    pause_generation += 1
        send_reply(conn, len(threads))
        print(f"[sender_loop] threads_after={len(threads)}")
                
                
if __name__ == "__main__":
    communication_manager()
