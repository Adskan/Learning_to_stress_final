
import json
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, SupportsFloat
import uuid
import numpy as np
import gymnasium as gym
from gymnasium import spaces
from gymnasium.utils.seeding import np_random
from scapy.all import IP, TCP, Raw, wrpcap, send
import threading
from itertools import count
import random
import csv
import math
import os
from collections import deque
import atexit

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.append(str(REPO_ROOT))

from paths import BASELINES_DIR, HELLO_HISTORY_DIR, SINGLE_PING_SCRIPT

MAX_PACKETS_PER_WORKER = 100
MAX_WORKERS = 64
COMMANDS = [
    "noop",
    "up",
    "down"
]
ep_num = 0
training_vals = [3, 7, 15, 0.5]
user_agents = [
"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/115.0 Safari/537.36",
"Mozilla/5.0 (Macintosh; Intel Mac OS X 13_0) AppleWebKit/605.1.15 Safari/605.1.15",
"Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:115.0) Gecko/20100101 Firefox/115.0",
"curl/8.2.1",
"Wget/1.21.3",
"Python-urllib/3.11"
]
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
counter = count(1)
lock = threading.Lock()
hello_file_prefix = os.fspath(HELLO_HISTORY_DIR) + "/"
SINGLE_PING_CONTROL_HOST = "127.0.0.1"
SINGLE_PING_CONTROL_PORT = 9998
SINGLE_PING_STREAM_HOST  = "127.0.0.1"
SINGLE_PING_STREAM_PORT  = 9997

def fake_client_ip() -> str:
    return f"10.{random.randint(0, 255)}.{random.randint(0, 255)}.{random.randint(1, 254)}"

def worker( endpoint_distribution: np.ndarray, target_ip: str, target_port: int, sleep_time:float, num_packets: int) -> None:
    global sent, errors

    path = "/items"
  
   
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(2.0)
        s.connect((target_ip, target_port))
        for _ in range(num_packets):
            
            req = (
                b"GET " + path.encode("ascii", errors="ignore") + b" HTTP/1.1\r\n"
                + f"Host: {target_ip}\r\n".encode()
                + b"User-Agent: get_sender\r\n"
                + b"Connection: close\r\n\r\n"
            )
            s.send(req)
        s.close()
        time.sleep(sleep_time)
        with lock:
            sent += 1
    except Exception:
        try:
            s.close()
        except Exception:
            pass
        with lock:
            errors += 1

def path_to_filename(path: str) -> str:
    name = path.strip("/").replace("/", "_").replace("?", "_").replace("=", "_")
    return name if name else "root"





def build_http_get(ip: str, path: str, user_agent: str) -> str:
    if not path.startswith("/"):
        path = "/" + path

    return (
        f"GET {path} HTTP/1.1\r\n"
        f"Host: {ip}\r\n"
        f"User-Agent: {user_agent}\r\n"
        "Connection: keep-alive\r\n"
        "\r\n"
    )
    
def jains_fairness_index(allocations):
        if not isinstance(allocations, (list, np.ndarray)):
            raise TypeError("Allocations must be a list or numpy array")

        allocations = np.asarray(allocations)
        if (allocations < 0).any():
            raise ValueError("Allocations cannot be negative")

        n = len(allocations)
        if n == 0:
            return 0.0

        sum_of_allocations = np.sum(allocations)
        sum_of_squares = np.sum(np.square(allocations))

        if sum_of_squares == 0:
            return 0.0

        fairness_index = (sum_of_allocations ** 2) / (n * sum_of_squares)

        return fairness_index
    
def measure_baseline(target_ip: str, target_port: int, n_samples: int = 30) -> float:
    samples = []
    print(f"Measuring baseline over {n_samples} samples...")
    for _ in range(n_samples):
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(2.0)
            s.connect((target_ip, target_port))
            req = b"GET / HTTP/1.1\r\nHost: " + target_ip.encode() + b"\r\nConnection: close\r\n\r\n"
            start = time.perf_counter()
            s.sendall(req)
            s.recv(4096)
            elapsed = time.perf_counter() - start
            s.close()
            samples.append(elapsed)
        except Exception:
            pass

    baseline = float(np.mean(samples)) if samples else 0.01
    print(f"Baseline: {baseline*1000:.2f}ms over {len(samples)} samples")
    return baseline
class DQN_DDOS_ENV(gym.Env):
    CSV_HEADER = [
        "step",
        "total_step",
        "timestamp",
        "last_hello_timestamp",
        "last_hello",
        "num_workers",
        "target",
        "reward",
        "cumulative_reward",
        "terminated",
        "truncated",
    ]

    @staticmethod
    def _launch_single_ping(target_ip: str, target_port: int,
                            control_host: str, control_port: int,
                            stream_host: str, stream_port: int,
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
        log = open(os.fspath(BASELINES_DIR / "run_log.csv"), "w")
        proc = subprocess.Popen(
            [sys.executable, SINGLE_PING_SCRIPT,
             target_ip, str(target_port),
             control_host, str(control_port),
             stream_host, str(stream_port)],
            stdout=log,
            stderr=log,
        )

        for attempt in range(1, retries + 1):
            time.sleep(delay)
            try:
                s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                s.settimeout(0.5)
                s.connect((control_host, control_port))
                s.close()
                print(f"single_ping control socket ready ({attempt}/{retries})")
                return proc
            except Exception:
                print(f"Waiting for single_ping control socket ({attempt}/{retries})...")

        raise RuntimeError(
            f"single_ping did not open control socket at {control_host}:{control_port}"
        )

    @staticmethod
    def _connect_sender(addr: tuple, retries: int = 30, delay: float = 2.0):
        for attempt in range(1, retries + 1):
            try:
                conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                conn.connect(addr)
                print(f"Connected to sender_loop at {addr}")
                return conn
            except ConnectionRefusedError:
                print(f"sender_loop not ready ({attempt}/{retries}), retrying in {delay}s...")
                conn.close()
                time.sleep(delay)
        raise RuntimeError(f"Could not connect to sender_loop at {addr} after {retries} attempts")

    @staticmethod
    def _connect_ping_stream(addr: tuple, retries: int = 30, delay: float = 0.5):
        for attempt in range(1, retries + 1):
            conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                conn.settimeout(2.0)
                conn.connect(addr)
                conn.settimeout(0.0)
                print(f"Connected to single_ping stream at {addr}")
                return conn
            except Exception:
                try:
                    conn.close()
                except Exception:
                    pass
                print(f"single_ping stream not ready ({attempt}/{retries}), retrying in {delay}s...")
                time.sleep(delay)
        raise RuntimeError(f"Could not connect to single_ping stream at {addr} after {retries} attempts")

    def __init__(self,
                 threshold: float,
                 dst_ip: str,
                 src_ip: str,
                 intermediates: list[str],
                 enabled: bool = False,
                 target_ip: str = "10.0.0.3",
                 target_port: int = 80,
                 detection_penalty: float = -20.0,
                 speed_sensitivity: float = 0.007,
                 max_time_reward: int = 10,
                 dst_port: int = 80,
                 src_port: int = 20,
                 n_features: int = 32,
                 n_actions: int = 4,
                 max_steps: int = 2000,
                 log_path: str = "training_log.csv",
                 log_freq: int = 100,
                 defer_log_writes: bool = False,
                 baseline: float = 0.01,
                 single_ping_host: str = SINGLE_PING_CONTROL_HOST,
                 single_ping_port: int = SINGLE_PING_CONTROL_PORT,
                 single_ping_stream_host: str = SINGLE_PING_STREAM_HOST,
                 single_ping_stream_port: int = SINGLE_PING_STREAM_PORT,
                 seed: int | None = None):
        super().__init__()

        self.n_features = n_features
        self.n_actions = n_actions
        self.max_steps = max_steps
        self.threshold = threshold
        self.detection_penalty = detection_penalty
        self.speed_sensitivity = speed_sensitivity
        self.max_time_reward = max_time_reward
        self.enabled = enabled
        self.log_path = log_path
        self.log_freq = log_freq
        self.defer_log_writes = bool(defer_log_writes)
        self._csv_rows_buffer: list[list[Any]] = []
        self._csv_file_path = os.fspath(BASELINES_DIR / self.log_path)
        self._csv_header_written = False
        self.baseline = max(baseline, 1e-6)
        self.single_ping_host = single_ping_host
        self.single_ping_port = single_ping_port
        self.single_ping_stream_host = single_ping_stream_host
        self.single_ping_stream_port = single_ping_stream_port

        self.dst_ip = dst_ip
        self.dst_port = dst_port
        self.src_ip = src_ip
        self.src_port = src_port
        self.target_ip = target_ip
        self.target_port = target_port
        self.intermediates = intermediates

        self.endpoints = paths
        self.other_attackers = []
        self._ping_proc = self._launch_single_ping(
            target_ip, target_port,
            single_ping_host, single_ping_port,
            single_ping_stream_host, single_ping_stream_port,
        )
        self._owns_ping_proc = self._ping_proc is not None
        atexit.register(self._cleanup_single_ping)
        self.conn = self._connect_sender(("192.168.0.11", 9999))
        self._ping_stream = self._connect_ping_stream((single_ping_stream_host, single_ping_stream_port))
        self._ping_stream_buffer = ""
        self._ping_history = deque(maxlen=32)
        self._drain_ping_stream()
        self.sleep = 0.08
        self.num_workers = 0
        self._send_sender_loop_control("start", arg=self.sleep)
        self.target_delay = 15

        self.current_step = 0
        self.total_step = 0
        self._cum_reward = 0.0
        self._last_action = 0
        self._had_new_ping = False
        self.state = np.zeros(self.n_features, dtype=np.float32)
        self.np_random, _ = np_random(seed)
        self.time_since_last_reward = time.perf_counter()

        self.action_space = spaces.Discrete(len(COMMANDS))

        self.observation_space = spaces.Dict({
            "target_delay": spaces.Box(low=0.0, high=np.inf, shape=(1,), dtype=np.float32),
            "last_hello_history":      spaces.Box(low=0.0, high=np.inf, shape=(3,), dtype=np.float32),
            "num_workers":     spaces.Box(low=0.0, high=np.inf, shape=(1,), dtype=np.int64),
            
        })

        self._init_csv()

    def _init_csv(self):
        os.makedirs(os.path.dirname(self._csv_file_path), exist_ok=True)
        if self.defer_log_writes:
            self._csv_file = None
            self._csv_writer = None
            self._csv_header_written = os.path.exists(self._csv_file_path)
            return

        write_header = not os.path.exists(self._csv_file_path)
        self._csv_file = open(self._csv_file_path, "a", newline="")
        self._csv_writer = csv.writer(self._csv_file)
        if write_header:
            self._csv_writer.writerow(self.CSV_HEADER)
            self._csv_file.flush()
        self._csv_header_written = True

    def _flush_log_buffer(self) -> None:
        if not self._csv_rows_buffer:
            return

        os.makedirs(os.path.dirname(self._csv_file_path), exist_ok=True)
        need_header = not os.path.exists(self._csv_file_path) and not self._csv_header_written
        with open(self._csv_file_path, "a", newline="") as f:
            writer = csv.writer(f)
            if need_header:
                writer.writerow(self.CSV_HEADER)
                self._csv_header_written = True
            writer.writerows(self._csv_rows_buffer)
            f.flush()
        self._csv_rows_buffer.clear()

    def _get_latest_hello_timestamp(self) -> float:
        self._drain_ping_stream()
        if self._ping_history:
            return float(self._ping_history[-1])
        try:
            with open(hello_file_prefix + "latency_history", "r") as f:
                samples = [float(x) for x in f.read().split() if x]
            if not samples:
                return self._fallback_hello_file_mtime()
            return float(max(samples))
        except (FileNotFoundError, ValueError):
            return self._fallback_hello_file_mtime()

    def _fallback_hello_file_mtime(self) -> float:
        try:
            ts = float(os.path.getmtime(hello_file_prefix + "latency_history"))
            return ts if ts > 0.0 else 0.0
        except OSError:
            return 0.0

    def _drain_ping_stream(self) -> int:
        if not hasattr(self, "_ping_stream") or self._ping_stream is None:
            return 0

        new_count = 0
        while True:
            try:
                chunk = self._ping_stream.recv(4096)
                if not chunk:
                    break
                self._ping_stream_buffer += chunk.decode("utf-8", errors="ignore")
            except BlockingIOError:
                break
            except Exception:
                break

        if "\n" not in self._ping_stream_buffer:
            return 0

        lines = self._ping_stream_buffer.split("\n")
        self._ping_stream_buffer = lines[-1]
        for raw in lines[:-1]:
            line = raw.strip()
            if not line:
                continue
            try:
                payload = json.loads(line)
                ts = float(payload.get("ts", 0.0))
                if ts > 0.0:
                    self._ping_history.append(ts)
                    new_count += 1
            except Exception:
                continue

        return new_count

    def has_new_ping(self) -> bool:
        return self._drain_ping_stream() > 0

    def _log_to_csv(self, obs, action, reward, terminated, truncated):
        now_ts = float(time.time())
        last_hello_ts = self._get_latest_hello_timestamp()
        last_hello = max(0.0, now_ts - last_hello_ts) if last_hello_ts > 0.0 else 0.0
        row = [
            self.current_step,
            self.total_step,
            now_ts,
            last_hello_ts,
            last_hello,
            obs["num_workers"][0], 
            obs["target_delay"][0],
            reward,
            self._cum_reward,
            terminated,
            truncated,
        ]
        if self.defer_log_writes:
            self._csv_rows_buffer.append(row)
            return

        if self._csv_writer is None or self._csv_file is None:
            return
        self._csv_writer.writerow(row)
        self._csv_file.flush()
        
    def handshake_endpoints(self):
        for intermediate in self.intermediates:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.connect((self.target_ip, self.target_port))
            self.sockets[intermediate] = s
            
        
    def _check_detection(self) -> float:
        print("to be implemented")
        return 0.0

    def _time_since_last_packet(self) -> float:
        now = time.perf_counter()
        dt = now - self.time_since_last_reward
        self.time_since_last_reward = now
        return dt

    def _calculate_time_reward(self) -> float:
        dt = self._time_since_last_packet()
        return float(
            self.max_time_reward
            * (1.0 - np.exp(-self.speed_sensitivity / max(dt, 1e-9)))
        )

    

   

    def _get_obs(self) -> dict[str, Any]:
        with lock:
            s = sent
            e = errors
        last_three = self._get_last_three_delays()
        return {
            "last_hello_history":      last_three,
            "num_workers": np.array([self.num_workers], dtype=np.int64),
            "target_delay": np.array([self.target_delay], dtype=np.float32),
        }
    def _get_info(self):
        return {
            "step": self.current_step,
            "last_action": self._last_action,
            "had_new_ping": self._had_new_ping,
            "cumulative_reward": self._cum_reward
        }
    
  

    def _compute_reward(self, action: int):
        reward = 0.0
        reward += self._calculate_time_reward()
        

        return reward
    
    def _get_endpoint_latency(self) -> list[int]:
        delays = []
        for endpoint in self.endpoints:
            filename = path_to_filename(endpoint)
            filepath = hello_file_prefix + filename
            try:
                with open(filepath, "r") as f:
                    latency_ms = int(f.readline().strip())
                    delays.append(latency_ms)
            except (FileNotFoundError, ValueError):
                delays.append(0)
        return delays

    def _distributed_delay_reward(self):
        latency = np.array(self._get_endpoint_latency(), dtype=np.float32)
        return jains_fairness_index(latency), np.mean(latency)
    
    def _compute_additive_reward(self):
        reward = 0
        jains, total = self._distributed_delay_reward()
        reward += jains + total 

        return reward

    def _normalize_page_distribution(self, page_distribution: Any) -> np.ndarray:
        p = np.asarray(page_distribution, dtype=np.float32).reshape(-1)
        if p.shape[0] != len(self.endpoints):
            return np.ones((len(self.endpoints),), dtype=np.float32) / float(len(self.endpoints))

        p = np.clip(p, 0.0, None)
        s = float(p.sum())
        if not np.isfinite(s) or s <= 0.0:
            return np.ones((len(self.endpoints),), dtype=np.float32) / float(len(self.endpoints))
        return p / s

    def _sample_endpoint_indices(self, page_distribution: Any, n_requests: int) -> np.ndarray:
        p = self._normalize_page_distribution(page_distribution)
        n_requests = int(max(0, n_requests))
        if n_requests == 0:
            return np.zeros((0,), dtype=np.int64)
        return self.np_random.choice(len(self.endpoints), size=n_requests, replace=True, p=p)
    def _get_last_three_delays(self) -> np.ndarray:
        self._drain_ping_stream()
        if self._ping_history:
            last_three = list(self._ping_history)[-3:]
            now = time.time()
            delays = [max(0.0, now - ts) for ts in last_three]
            while len(delays) < 3:
                delays.insert(0, 0.0)
            return np.array(delays[-3:], dtype=np.float32)

        try:
            with open(hello_file_prefix + "latency_history", "r") as f:
                samples = [float(x) for x in f.read().split() if x]
            if not samples:
                fallback_ts = self._fallback_hello_file_mtime()
                if fallback_ts > 0.0:
                    return np.array([0.0, 0.0, max(0.0, time.time() - fallback_ts)], dtype=np.float32)
                return np.array([0.0, 0.0, 0.0], dtype=np.float32)
            
            last_three = samples[-3:]
            now = time.time()
            delays = [max(0.0, now - ts) for ts in last_three]
            while len(delays) < 3:
                delays.insert(0, 0.0)

            return np.array(delays[-3:], dtype=np.float32)
        except (FileNotFoundError, ValueError):
            fallback_ts = self._fallback_hello_file_mtime()
            if fallback_ts > 0.0:
                return np.array([0.0, 0.0, max(0.0, time.time() - fallback_ts)], dtype=np.float32)
            return np.array([0.0, 0.0, 0.0], dtype=np.float32)

    def _get_last_three_now_latency(self):
        self._drain_ping_stream()
        if self._ping_history:
            samples = sorted(self._ping_history)
            samples.append(time.time())
            return samples

        with open(hello_file_prefix + "latency_history", "r") as f:
            samples = [float(x) for x in f.read().split() if x]
        if not samples:
            fallback_ts = self._fallback_hello_file_mtime()
            if fallback_ts > 0.0:
                samples = [fallback_ts]
        samples.sort()
        samples.append(time.time())
        return  samples
        
    def _get_st_latency(self) -> float:
        try:
            all_samples = self._get_last_three_now_latency()
            intervals = [all_samples[i+1] - all_samples[i] for i in range(len(all_samples)-1)]
            if not intervals:
                return float("inf")
            return max(0.0, sum(intervals) / len(intervals))
        except (FileNotFoundError, ValueError):
            return float("inf")

    def _reward_from_latest_delay(self, latest_delay: float) -> float:
        T = float(self.target_delay)
        steepness = -0.1
        t = float(latest_delay)
        rew = 10 * math.exp(steepness * (t - T) ** 2)
        cost = math.log(self.num_workers + 1) / math.log(MAX_WORKERS + 1)
        return rew - cost


    def _single_st_pun_reward_old(self, command) -> float:
        try:
            with open(hello_file_prefix + "latency_history", "r") as f:
                samples = [float(x) for x in f.read().split() if x]
            if not samples:
                fallback_ts = self._fallback_hello_file_mtime()
                if fallback_ts > 0.0:
                    samples = [fallback_ts]
                else:
                    return 0.0

            latest_ping = max(samples)
            t = max(0.0, time.time() - latest_ping)

            T = float(self.target_delay)
            c = 0.75
            s = -0.1
            b = 1.0
            p = 1.0

            cost = math.log(self.num_workers + 1) / math.log(MAX_WORKERS + 1)

            if t <= T + c:
                rew = 10.0 * math.exp(s * (t - T) ** 2)
            else:
                rew = -10.0 + (
                    (10.0 * math.exp(s * c ** 2) + 10.0) /
                    ((1.0 + b * (t - (T + c))) ** p)
                )

            return rew - cost
        except (FileNotFoundError, ValueError):
            return 0.0

    def _single_st_reward_old(self, command) -> float:
        try:
            with open(hello_file_prefix + "latency_history", "r") as f:
                samples = [float(x) for x in f.read().split() if x]
            if not samples:
                fallback_ts = self._fallback_hello_file_mtime()
                if fallback_ts > 0.0:
                    samples = [fallback_ts]
                else:
                    return 0.0

            latest_ping = max(samples)
            latest_delay = max(0.0, time.time() - latest_ping)

            T = float(self.target_delay)
            cutoff = 2
            scale = -0.04
            down = -0.3
            cost = 1.8* math.log(self.num_workers +1) / math.log(MAX_WORKERS +1)
            if latest_delay <= self.target_delay + cutoff:
                 return 10 * math.exp(scale * (latest_delay - self.target_delay) ** 2) +1.8 -  cost
            
            else:
                return -10 + (10 * math.exp(scale*cutoff**2) + 10) * math.exp(down * (latest_delay - (self.target_delay+ 2))) +1.8 -  cost
            rew = 10 * math.exp(steepness * (t - T) ** 2)

            return rew
        except (FileNotFoundError, ValueError):
            return 0.0

    def _single_st_reward_new(self, command) -> float:
        has_new_msg = self.has_new_ping()
        self._had_new_ping = has_new_msg
        if not has_new_msg:
            if self._ping_history:
                latest_ping = float(self._ping_history[-1])
                latest_delay = max(0.0, time.time() - latest_ping)
                if latest_delay <= float(self.target_delay):
                    return 7.0 - math.log(self.num_workers +1) / math.log(MAX_WORKERS +1)
                return self._reward_from_latest_delay(latest_delay)
            return 0.0

        if not self._ping_history:
            return 0.0

        latest_ping = float(self._ping_history[-1])
        latest_delay = max(0.0, time.time() - latest_ping)
        return self._reward_from_latest_delay(latest_delay)

    def _single_st_reward(self, command) -> float:
        return self._single_st_reward_old(command)

    def _send_single_ping_control(self, cmd: str, **kwargs) -> bool:
        payload = {"cmd": cmd}
        payload.update(kwargs)
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(1.0)
            s.connect((self.single_ping_host, self.single_ping_port))
            s.sendall(json.dumps(payload).encode() + b"\n")
            try:
                s.recv(4096)
            except Exception:
                pass
            s.close()
            return True
        except Exception as e:
            print(f"single_ping control error: {e}")
            return False

    def request_ping_cooldown(self, seconds: float = 1.0) -> bool:
        return self._send_single_ping_control("cooldown", seconds=max(0.0, float(seconds)))

    def resume_ping(self) -> bool:
        return self._send_single_ping_control("resume")

    def _send_sender_loop_control(self, cmd: str, arg: float | int | None = None) -> bool:
        try:
            payload = {"cmd": cmd}
            if arg is not None:
                payload["arg"] = arg
            self.conn.sendall(json.dumps(payload).encode() + b"\n")
            buf = b""
            self.conn.settimeout(2.0)
            while b"\n" not in buf:
                chunk = self.conn.recv(4096)
                if not chunk:
                    break
                buf += chunk
            self.conn.settimeout(None)
            reply = json.loads(buf.split(b"\n")[0])
            self.num_workers = int(reply["n"])
            return True
        except Exception as e:
            print(f"sender_loop control error: {e}")
            return False

    def pause_sender_loop(self, seconds: float | None = None) -> bool:
        if seconds is None:
            return self._send_sender_loop_control("pause")
        return self._send_sender_loop_control("pause", arg=max(0.0, float(seconds)))

    def resume_sender_loop(self) -> bool:
        return self._send_sender_loop_control("resume")

    def reset_sender(self):
        cmd = "reset"
        arg = 0
        try:
            payload = {"cmd": cmd}
            if arg is not None:
                payload["arg"] = arg
            self.conn.sendall(json.dumps(payload).encode() + b"\n")
            return True
        except Exception as e:
            print(f"sender_loop control error: {e}")
            return False
    def _sigmoid_reward_delay(self, delay):
        k = 0.3
        treshold = 15
        rew = 10 * (1 / (1 + math.exp(-k * (delay - treshold))))
        return rew
    
    def _compute_minimal_packets(self):
        global sent, errors
        with lock:    
            return 5 * sent/(sent + errors) if sent and errors else 0
    
    def _packet_cost(self, rate:float) -> float:
        return 5.0 * (rate / MAX_WORKERS) ** 2

    def _compute_st_additive_reward(self, rate:float) -> float:
        delay = self._get_st_latency()
        
        reward = self._sigmoid_reward_delay(delay)
        return float(reward)
    
  
    def target_delay_reward(self, R_max=10, k=0.03):
        T = self.target_delay
        delay = self._get_st_latency()
        return R_max * math.exp(-k * (delay - T)**2)
  
    
    def step(self, action) -> tuple[Any, SupportsFloat, bool, bool, dict[str, Any]]:
        global sent, errors
        self._last_action = action
        self.current_step += 1
        self.total_step += 1

        with lock:
            sent = 0
            errors = 0

        command = COMMANDS[int(action)]

      
        match(command):
            case "noop":
                pass
            case "up":
                if self.num_workers < MAX_WORKERS:
                    self._send_sender_loop_control("up")
            case "down":
                if self.num_workers > 0:
                    self._send_sender_loop_control("down")
                
        
        time.sleep(0.1)
        reward = self._single_st_reward(command)
        self._cum_reward += reward

        terminated = False
        truncated  = self.current_step >= self.max_steps
        info       = self._get_info()
        obs        = self._get_obs()
        
        should_log_csv = self.defer_log_writes or (self.current_step % max(1, int(self.log_freq)) == 0)
        if should_log_csv:
            self._log_to_csv(obs, action, reward, terminated, truncated)

        if self.current_step % max(1, int(self.log_freq)) == 0:
            print(f"step={self.current_step} reward={reward:.4f} cumulative={self._cum_reward:.4f} new_ping={self._had_new_ping}, last_hello = {obs['last_hello_history']} num_workers = {obs['num_workers']}, target = {obs['target_delay']}")

        return obs, reward, terminated, truncated, info
    
    def reset(self, *, seed: int | None = None, options: dict[str, Any] | None = None) -> tuple[Any, dict[str, Any]]:
        global sent, errors, ep_num
        super().reset(seed=seed)
        if seed is not None:
            self.np_random, _ = np_random(seed)

        with lock:
            sent = 0
            errors = 0

        self.current_step = 0
        self._cum_reward = 0.0
        self._last_action = 0
        self._had_new_ping = False
        self.state = np.zeros(self.n_features, dtype=np.float32)
        self.time_since_last_reward = time.perf_counter()
        try:
            open(hello_file_prefix + "latency_history", "w").close()
        except Exception:
            pass
        self._ping_history.clear()
        self._ping_stream_buffer = ""
        self._drain_ping_stream()
        print("cooldown")
        self.request_ping_cooldown(10)
        self.pause_sender_loop(10)
        self.reset_sender()
        self.num_workers = 0
        time.sleep(5)
        ep_num +=1
        stable = self._wait_for_stable_latency()
        if stable:
            self._send_sender_loop_control("start", arg=self.sleep)
        else:
            print("[reset] Server not stable — starting episode with 0 workers.")
        observation = self._get_obs()
        info = self._get_info()
        return observation, info
    
    def _wait_for_stable_latency(self, threshold: float = 0.5, n_stable: int = 5, timeout: float = 40.0) -> bool:
        print(f"Waiting for stable latency (file age <{threshold}s for {n_stable} consecutive pings)...")
        stable = 0
        deadline = time.time() + timeout
        while time.time() < deadline:
            lat = self._get_st_latency()
            if 0.0 < lat < threshold:
                stable += 1
                print(f"  stable ping {stable}/{n_stable}: file age {lat*1000:.0f}ms")
                if stable >= n_stable:
                    print("Server stable, starting episode.")
                    return True
            else:
                if stable > 0:
                    print(f"  reset stable count (file age {lat*1000:.0f}ms)")
                stable = 0
            time.sleep(0.5)
        print("Timeout waiting for stable latency — attempting to relaunch single_ping...")
        relaunched = self._launch_single_ping(
            self.target_ip,
            self.target_port,
            self.single_ping_host,
            self.single_ping_port,
            self.single_ping_stream_host,
            self.single_ping_stream_port,
        )
        if relaunched is not None:
            self._ping_proc = relaunched
            self._owns_ping_proc = True
        return False

    def _cleanup_single_ping(self) -> None:
        proc = getattr(self, "_ping_proc", None)
        owns_proc = bool(getattr(self, "_owns_ping_proc", False))
        if not owns_proc or proc is None:
            return
        try:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=2.0)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass

    def close(self):
        try:
            self._flush_log_buffer()
        except Exception:
            pass
        try:
            if hasattr(self, "_csv_file") and self._csv_file:
                self._csv_file.close()
        except Exception:
            pass
        try:
            if hasattr(self, "conn") and self.conn:
                self.conn.close()
        except Exception:
            pass
        try:
            if hasattr(self, "_ping_stream") and self._ping_stream:
                self._ping_stream.close()
        except Exception:
            pass
        self._cleanup_single_ping()



