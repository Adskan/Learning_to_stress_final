import socket
import threading
import time
from itertools import count
import random

TARGET_IP = "10.0.0.3"
TARGET_PORT = 80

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

ADD_FAKE_QUERY = True

ADD_FAKE_CLIENT_IP_HEADER = True

CONNECT_TIMEOUT = 0.2

WAIT_FOR_REPLY = True
READ_TIMEOUT = 0.2
READ_BYTES = 128

WORKERS = 64

sent = 0
errors = 0
counter = count(1)
lock = threading.Lock()

page_counter = {}

def fake_client_ip() -> str:
    return f"10.{random.randint(0, 255)}.{random.randint(0, 255)}.{random.randint(1, 254)}"


def worker() -> None:
    global sent, errors
    while True:
        seq = next(counter)
        path = random.choice(paths)
        if path in page_counter:
            page_counter[path] +=1
        else:
            page_counter[path] = 1
        if ADD_FAKE_QUERY:
            joiner = "&" if "?" in path else "?"
            path = f"{path}{joiner}r={seq}"

        req = (
            b"GET "
            + path.encode("ascii", errors="ignore")
            + b" HTTP/1.1\r\n"
            + f"Host: {TARGET_IP}\r\n".encode("ascii")
            + b"User-Agent: get_sender\r\n"
            + (
                f"X-Forwarded-For: {fake_client_ip()}\r\nX-Real-IP: {fake_client_ip()}\r\n".encode("ascii")
                if ADD_FAKE_CLIENT_IP_HEADER
                else b""
            )
            + b"Connection: close\r\n\r\n"
        )

        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(CONNECT_TIMEOUT)
            s.connect((TARGET_IP, TARGET_PORT))
            s.sendall(req)
            if WAIT_FOR_REPLY:
                s.settimeout(READ_TIMEOUT)
                try:
                    s.recv(READ_BYTES)
                except Exception:
                    pass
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


for _ in range(WORKERS):
    t = threading.Thread(target=worker, daemon=True)
    t.start()
data = "sent,errors,rate,workers\n"
start = time.time()
try:
    while True:
        time.sleep(1)
        with lock:
            s = sent
            e = errors
        cur_time = time.time()
        elapsed = max(cur_time - start, 1e-9)
        
        rate = s / elapsed
        data += f"{s},{e},{rate:.2f},{WORKERS}, {cur_time}\n"
        print(f"sent={s} errors={e} rate={rate:.1f} req/s workers={WORKERS}")
except KeyboardInterrupt:
    pass
with open(f"get_stats_{WORKERS}.csv", "w", encoding="utf-8") as file:
    file.write(data)