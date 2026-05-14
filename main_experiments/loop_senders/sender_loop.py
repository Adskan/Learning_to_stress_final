import json
import os
import socket
import threading
import time
import random
from itertools import count

CONTROL_HOST = "0.0.0.0"
CONTROL_PORT = 9999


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

def fake_client_ip() -> str:
    # Use 10.x.y.z (avoid .0/.255)
    return f"10.{random.randint(0, 255)}.{random.randint(0, 255)}.{random.randint(1, 254)}"

def worker(target_ip: str, target_port: int, my_stop: threading.Event) -> None:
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

def next_message(conn) -> dict:
    buf = b""
    while b"\n" not in buf:
        chunk = conn.recv(4096)
        if not chunk:
            raise ConnectionResetError("RL env disconnected")
        buf += chunk
    line, _ = buf.split(b"\n", 1)
    return json.loads(line)


def send_reply(conn, n_threads: int) -> None:
    try:
        conn.sendall(json.dumps({"n": n_threads}).encode() + b"\n")
    except Exception:
        pass
    
    
def start_thread(num: int, save_array: []):
    for i in range(num):
        my_stop = threading.Event()
        t = threading.Thread(
            target=worker,
            kwargs={
                "target_ip":   "10.0.0.3",
                "target_port": 80,
                "my_stop":     my_stop,
            },
            daemon=True,
        )
        t.start()
        save_array.append((t, my_stop))
        
def communication_manager():
    global sleep_time
    threads = []
    print("listener setup")
    sock = setup_listener()
    print("accept_conn")
    conn = accept_connection(sock)
    print("accepted")
    while True:
        try:
            message = next_message(conn)  # blocks until next message
        except ConnectionResetError:
            print("[sender_loop] RL env disconnected — killing all threads")
            stop_event.set()
            for t, my_stop in threads:
                my_stop.set()
                t.join(timeout=3.0)
            threads = []
            stop_event.clear()
            pause_event.clear()
            conn = accept_connection(sock)
            continue
        cmd = message["cmd"]
        arg = message.get("arg", message.get("args", 0))
        print(len(threads))
        match cmd:
            case "start":
                stop_event.set()
                for t, my_stop in threads:
                    my_stop.set()
                    t.join(timeout=3.0)
                threads = []
                stop_event.clear()
                pause_event.clear()
                sleep_time = arg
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
                try:
                    pause_for = float(arg)
                except (TypeError, ValueError):
                    pause_for = 0.0

                if pause_for > 0.0:
                    def _auto_resume(delay_s: float):
                        time.sleep(delay_s)
                        pause_event.clear()

                    threading.Thread(target=_auto_resume, args=(pause_for,), daemon=True).start()
            case "resume":
                pause_event.clear()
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
        send_reply(conn, len(threads))
                
                
if __name__ == "__main__":
    communication_manager()
