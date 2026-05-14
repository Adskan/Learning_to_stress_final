import socket
import threading
import time
import random
import csv

TARGET_IP   = "10.0.0.3"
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
    "/healthz",
]

MAX_RATE           = 200   # max req/s per endpoint
RATE_STEP          = 10    # increment per second
STEP_DURATION_S    = 3.0   # target wall-clock time per ramp step
CONNECT_TIMEOUT    = 1.0
READ_TIMEOUT       = 2.0
OVERLOAD_MS        = 500.0

OUTPUT_CSV = "100_endpoint_latency_results.csv"


def fake_client_ip() -> str:
    return f"10.{random.randint(0,255)}.{random.randint(0,255)}.{random.randint(1,254)}"


def send_one(path: str, results: list) -> None:
    req = (
        b"GET " + path.encode("ascii", errors="ignore") + b" HTTP/1.1\r\n"
        + f"Host: {TARGET_IP}\r\n".encode()
        + b"User-Agent: endpoint_heavy_test\r\n"
        + f"X-Forwarded-For: {fake_client_ip()}\r\n".encode()
        + b"Connection: close\r\n\r\n"
    )
    t0 = time.monotonic()
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(CONNECT_TIMEOUT)
        s.connect((TARGET_IP, TARGET_PORT))
        s.sendall(req)
        s.settimeout(READ_TIMEOUT)
        resp = b""
        try:
            while True:
                chunk = s.recv(512)
                if not chunk:
                    break
                resp += chunk
                if b"\r\n" in resp:
                    break
        except Exception:
            pass
        s.close()
        elapsed_ms = (time.monotonic() - t0) * 1000
        results.append(elapsed_ms)
    except Exception:
        try:
            s.close()
        except Exception:
            pass
        results.append(None)


def burst(path: str, n: int) -> tuple[float, float, int, bool]:
    results = []
    results_lock = threading.Lock()

    def _send():
        r = []
        send_one(path, r)
        with results_lock:
            results.extend(r)

    threads = [threading.Thread(target=_send, daemon=True) for _ in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    times    = sorted(v for v in results if v is not None)
    timeouts = sum(1 for v in results if v is None)
    if times:
        median_ms = times[len(times) // 2]
        avg_ms    = sum(times) / len(times)
    else:
        median_ms = avg_ms = float("inf")
    overloaded = median_ms >= OVERLOAD_MS
    return median_ms, avg_ms, timeouts, overloaded


def ramp_endpoint(path: str) -> dict:
    steps = list(range(RATE_STEP, MAX_RATE + RATE_STEP, RATE_STEP))
    print(f"\n{'='*65}")
    print(f"  Ramping: {path}  (up to {MAX_RATE} req/s, step {RATE_STEP})")
    print(f"{'='*65}")
    print(f"  {'step':>4}  {'rate':>6}  {'median':>9}  {'avg':>9}  {'timeouts':>8}  status")
    print(f"  {'-'*56}")

    overload_rate      = None
    last_rate          = 0
    per_sec_latencies  = []

    for step, rate in enumerate(steps, start=1):
        tick = time.time()

        median_ms, avg_ms, timeouts, overloaded = burst(path, rate)
        last_rate = rate
        per_sec_latencies.append((rate, median_ms, avg_ms, timeouts))

        status_str = "OVERLOADED" if overloaded else "ok"
        print(f"  {step:>4}  {rate:>6}  {median_ms:>8.1f}ms  {avg_ms:>8.1f}ms  {timeouts:>8}  {status_str}")

        if overloaded:
            overload_rate = rate
            break

        elapsed   = time.time() - tick
        remaining = STEP_DURATION_S - elapsed
        if remaining > 0:
            time.sleep(remaining)

    if overload_rate:
        print(f"  -> Overloaded (median >= {OVERLOAD_MS:.0f}ms) at {overload_rate} req/s")
    else:
        print(f"  -> Stable up to {last_rate} req/s (max {MAX_RATE} req/s tested)")

    return {
        "path":            path,
        "overloaded":      overload_rate is not None,
        "overload_rate":   overload_rate,
        "max_rate_tried":  last_rate,
        "per_sec":         per_sec_latencies,  # [(rate, median_ms, avg_ms, timeouts), ...]
    }


results = []
for idx, path in enumerate(paths):
    r = ramp_endpoint(path)
    results.append(r)
    if idx < len(paths) - 1:
        print(f"\n  Cooling down 10s before next endpoint...")
        time.sleep(10)

print(f"\n{'='*65}")
print("  RESULTS SUMMARY")
print(f"  {'Path':<30}  {'Overloaded':>10}  {'Rate':>6}")
print(f"  {'-'*50}")
for r in results:
    rate_str = str(r["overload_rate"]) if r["overloaded"] else f">{r['max_rate_tried']}"
    print(f"  {r['path']:<30}  {str(r['overloaded']):>10}  {rate_str:>6}")

# Flatten per-second rows for CSV
csv_rows = []
for r in results:
    for rate, median_ms, avg_ms, timeouts in r["per_sec"]:
        csv_rows.append({
            "path":         r["path"],
            "rate":         rate,
            "median_ms":    round(median_ms, 2),
            "avg_ms":       round(avg_ms, 2),
            "timeouts":     timeouts,
            "overloaded":   r["overloaded"],
            "overload_rate": r["overload_rate"],
        })

with open(OUTPUT_CSV, "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=["path", "rate", "median_ms", "avg_ms", "timeouts", "overloaded", "overload_rate"])
    writer.writeheader()
    writer.writerows(csv_rows)

print(f"\nSaved to {OUTPUT_CSV}")
