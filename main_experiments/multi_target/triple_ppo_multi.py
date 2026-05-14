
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

MAX_WORKERS = 14
COMMANDS = [
    "noop",
    "up1",
    "down1",
    "up2",
    "down2",
    "transfer1",
    "transfer2",
    "transfer1_all",
    "transfer2_all",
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
SINGLE_PING_CONTROL_PORT_2 = 9996
SINGLE_PING_STREAM_PORT_2  = 9995
SENDER_LOOP_1_ADDR = ("192.168.0.11", 9999)
SENDER_LOOP_2_ADDR = ("192.168.0.12", 9999)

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

def delay_tracking_penalty(recent_delays: list[float], target: float) -> float:
    if not recent_delays:
        return 0.0
    return sum(abs(d - target) for d in recent_delays) / len(recent_delays)
    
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
class PPO_MULTI(gym.Env):
    @staticmethod
    def _launch_single_ping(target_ip: str, target_port: int,
                            control_host: str, control_port: int,
                            stream_host: str, stream_port: int,
                            ping_log_path: str | None = None,
                            ping_log_reset: str = "append",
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
        cmd = [
            sys.executable,
            SINGLE_PING_SCRIPT,
            target_ip,
            str(target_port),
            control_host,
            str(control_port),
            stream_host,
            str(stream_port),
        ]
        if ping_log_path:
            cmd.extend([ping_log_path, ping_log_reset])
        proc = subprocess.Popen(cmd, stdout=log, stderr=log)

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

    def _recover_single_ping_target(self, target_idx: int) -> bool:
        if target_idx not in (0, 1):
            return False

        target_ip, target_port = self.target_pairs[target_idx]
        control_port = self.single_ping_port if target_idx == 0 else self.single_ping_port_2
        stream_port = self.single_ping_stream_port if target_idx == 0 else self.single_ping_stream_port_2
        ping_log_path = self._ping_log_paths[target_idx]

        relaunched = self._launch_single_ping(
            target_ip,
            target_port,
            self.single_ping_host,
            control_port,
            self.single_ping_stream_host,
            stream_port,
            ping_log_path,
            "append",
        )
        if relaunched is not None:
            self._ping_procs[target_idx] = relaunched
            self._owns_ping_procs[target_idx] = True

        try:
            old_stream = self._ping_streams[target_idx]
            if old_stream:
                old_stream.close()
        except Exception:
            pass

        try:
            new_stream = self._connect_ping_stream((self.single_ping_stream_host, stream_port))
            self._ping_streams[target_idx] = new_stream
            self._ping_stream_buffers[target_idx] = ""
            self._ping_histories[target_idx].clear()
            self._drain_ping_stream(target_idx)
            return True
        except Exception as e:
            print(f"single_ping stream recovery failed for target {target_idx}: {e}")
            return False

    def __init__(self,
                 threshold: float,
                 dst_ip: str,
                 src_ip: str,
                 intermediates: list[str],
                 enabled: bool = False,
                 target_ip: str = "10.0.0.3",
                 target_port: int = 80,
                 target_ip_2: str = "10.0.0.4",
                 target_port_2: int = 80,
                 detection_penalty: float = -20.0,
                 speed_sensitivity: float = 0.007,
                 max_time_reward: int = 10,
                 dst_port: int = 80,
                 src_port: int = 20,
                 n_features: int = 32,
                 n_actions: int = 5,
                 max_steps: int = 2000,
                 log_path: str = "training_log.csv",
                 log_freq: int = 100,
                 print_freq: int = 100,
                 reward_window: int = 5,
                 reward_sharpness: float = 0.1,
                 reward_alpha: float = 0.4,
                 reward_beta: float = 0.6,
                 tracking_penalty_weight: float = 0.1,
                 fairness_epsilon: float = 1e-8,
                 baseline: float = 0.01,
                 single_ping_host: str = SINGLE_PING_CONTROL_HOST,
                 single_ping_port: int = SINGLE_PING_CONTROL_PORT,
                 single_ping_stream_host: str = SINGLE_PING_STREAM_HOST,
                 single_ping_stream_port: int = SINGLE_PING_STREAM_PORT,
                 single_ping_port_2: int = SINGLE_PING_CONTROL_PORT_2,
                 single_ping_stream_port_2: int = SINGLE_PING_STREAM_PORT_2,
                 sender_loop_1_addr: tuple[str, int] = SENDER_LOOP_1_ADDR,
                 sender_loop_2_addr: tuple[str, int] = SENDER_LOOP_2_ADDR,
                 sender_sleep: float = 0.08,
                 ping_log_dir: str | None = None,
                 seed: int | None = None,
                 defer_log_writes = False):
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
        self.print_freq = print_freq
        self.reward_window = max(1, int(reward_window))
        self.reward_sharpness = max(1e-12, float(reward_sharpness))
        self.fairness_epsilon = max(1e-12, float(fairness_epsilon))
        self.tracking_penalty_weight = max(0.0, float(tracking_penalty_weight))
        alpha = max(0.0, float(reward_alpha))
        beta = max(0.0, float(reward_beta))
        alpha_beta_sum = alpha + beta
        if alpha_beta_sum <= 0.0:
            self.reward_alpha = 1.0
            self.reward_beta = 0.0
        else:
            self.reward_alpha = alpha / alpha_beta_sum
            self.reward_beta = beta / alpha_beta_sum
        self.baseline = max(baseline, 1e-6)
        self.single_ping_host = single_ping_host
        self.single_ping_port = single_ping_port
        self.single_ping_stream_host = single_ping_stream_host
        self.single_ping_stream_port = single_ping_stream_port
        self.single_ping_port_2 = single_ping_port_2
        self.single_ping_stream_port_2 = single_ping_stream_port_2
        self.sender_loop_1_addr = sender_loop_1_addr
        self.sender_loop_2_addr = sender_loop_2_addr
        self.sender_sleep = max(0.0, float(sender_sleep))

        self.dst_ip = dst_ip
        self.dst_port = dst_port
        self.src_ip = src_ip
        self.src_port = src_port
        self.target_ip = target_ip
        self.target_port = target_port
        self.target_ip_2 = target_ip_2
        self.target_port_2 = target_port_2
        self.target_pairs = [
            (self.target_ip, self.target_port),
            (self.target_ip_2, self.target_port_2),
        ]
        self.intermediates = intermediates

        self.endpoints = paths
        self._endpoint_delay_history = [deque(maxlen=self.reward_window) for _ in self.target_pairs]
        self._last_r_total = 0.0
        self._last_jain = 0.0
        self._last_tracking_penalty = 0.0
        self._last_tracking_penalty_weighted = 0.0
        self.other_attackers = []
        ping_log_base = ping_log_dir or os.fspath(BASELINES_DIR / "preds/multi")
        self._ping_log_paths = [
            os.path.join(ping_log_base, "multi_ping_target_1.csv"),
            os.path.join(ping_log_base, "multi_ping_target_2.csv"),
        ]
        self._ping_proc_1 = self._launch_single_ping(
            target_ip, target_port,
            single_ping_host, single_ping_port,
            single_ping_stream_host, single_ping_stream_port,
            self._ping_log_paths[0],
            "append",
        )
        self._ping_proc_2 = self._launch_single_ping(
            target_ip_2, target_port_2,
            single_ping_host, single_ping_port_2,
            single_ping_stream_host, single_ping_stream_port_2,
            self._ping_log_paths[1],
            "append",
        )
        self._ping_procs = [self._ping_proc_1, self._ping_proc_2]
        self._owns_ping_procs = [self._ping_proc_1 is not None, self._ping_proc_2 is not None]
        atexit.register(self._cleanup_single_ping)
        self.conn_1 = self._connect_sender(self.sender_loop_1_addr)
        self.conn_2 = self._connect_sender(self.sender_loop_2_addr)
        self._sender_conns = [self.conn_1, self.conn_2]
        self._ping_stream_1 = self._connect_ping_stream((single_ping_stream_host, single_ping_stream_port))
        self._ping_stream_2 = self._connect_ping_stream((single_ping_stream_host, single_ping_stream_port_2))
        self._ping_streams = [self._ping_stream_1, self._ping_stream_2]
        self._ping_stream_buffer_1 = ""
        self._ping_stream_buffer_2 = ""
        self._ping_stream_buffers = [self._ping_stream_buffer_1, self._ping_stream_buffer_2]
        self._ping_history_1 = deque(maxlen=32)
        self._ping_history_2 = deque(maxlen=32)
        self._ping_histories = [self._ping_history_1, self._ping_history_2]
        self._drain_ping_stream(0)
        self._drain_ping_stream(1)
        self.sleep = self.sender_sleep
        self.num_workers_by_target = [0, 0]
        self.num_workers = 0
        self._send_sender_loop_control(0, "start", arg=self.sleep)
        self._send_sender_loop_control(1, "start", arg=self.sleep)
        self.target_delay = 1

        self.current_step = 0
        self._cum_reward = 0.0
        self._last_action = 0
        self._had_new_ping = False
        self.state = np.zeros(self.n_features, dtype=np.float32)
        self.np_random, _ = np_random(seed)
        self.time_since_last_reward = time.perf_counter()

        self.action_space = spaces.Discrete(len(COMMANDS))

        self.observation_space = spaces.Dict({
            "target_delay": spaces.Box(low=0.0, high=np.inf, shape=(1,), dtype=np.float32),
            "last_hello_history_1": spaces.Box(low=0.0, high=np.inf, shape=(3,), dtype=np.float32),
            "last_hello_history_2": spaces.Box(low=0.0, high=np.inf, shape=(3,), dtype=np.float32),
            "num_workers": spaces.Box(low=0.0, high=np.inf, shape=(2,), dtype=np.int64),
            
        })

        self._init_csv()

    def _init_csv(self):
        csv_path = os.fspath(BASELINES_DIR / self.log_path)
        os.makedirs(os.path.dirname(csv_path), exist_ok=True)
        write_header = not os.path.exists(csv_path)
        self._csv_file = open(csv_path, "a", newline="")
        self._csv_writer = csv.writer(self._csv_file)
        if write_header:
            self._csv_writer.writerow([
                "step",
                "timestamp",
                "last_hello_ts_1",
                "last_hello_ts_2",
                "last_hello_1",
                "last_hello_2",
                "num_workers_1",
                "num_workers_2",
                "target",
                "jain",
                "reward",
                "cumulative_reward",
                "terminated",
                "truncated",
            ])
            self._csv_file.flush()

    def _get_latest_hello_timestamp(self, target_idx: int) -> float:
        self._drain_ping_stream(target_idx)
        history = self._ping_histories[target_idx]
        if history:
            return float(history[-1])
        return 0.0

    def _drain_ping_stream(self, target_idx: int) -> int:
        if target_idx < 0 or target_idx >= len(self._ping_streams):
            return 0

        ping_stream = self._ping_streams[target_idx]
        if ping_stream is None:
            return 0

        new_count = 0
        while True:
            try:
                chunk = ping_stream.recv(4096)
                if not chunk:
                    self._recover_single_ping_target(target_idx)
                    break
                self._ping_stream_buffers[target_idx] += chunk.decode("utf-8", errors="ignore")
            except BlockingIOError:
                break
            except Exception:
                break

        if "\n" not in self._ping_stream_buffers[target_idx]:
            return 0

        lines = self._ping_stream_buffers[target_idx].split("\n")
        self._ping_stream_buffers[target_idx] = lines[-1]
        for raw in lines[:-1]:
            line = raw.strip()
            if not line:
                continue
            try:
                payload = json.loads(line)
                ts = float(payload.get("ts", 0.0))
                if ts > 0.0:
                    self._ping_histories[target_idx].append(ts)
                    new_count += 1
            except Exception:
                continue

        return new_count

    def has_new_ping(self, target_idx: int | None = None) -> bool:
        if target_idx is None:
            return (self._drain_ping_stream(0) + self._drain_ping_stream(1)) > 0
        return self._drain_ping_stream(target_idx) > 0

    def _log_to_csv(self, obs, action, reward, terminated, truncated):
        now_ts = float(time.time())
        last_hello_ts_1 = self._get_latest_hello_timestamp(0)
        last_hello_ts_2 = self._get_latest_hello_timestamp(1)
        last_hello_1 = max(0.0, now_ts - last_hello_ts_1) if last_hello_ts_1 > 0.0 else 0.0
        last_hello_2 = max(0.0, now_ts - last_hello_ts_2) if last_hello_ts_2 > 0.0 else 0.0
        self._csv_writer.writerow([
            self.current_step,
            now_ts,
            last_hello_ts_1,
            last_hello_ts_2,
            last_hello_1,
            last_hello_2,
            int(obs["num_workers"][0]),
            int(obs["num_workers"][1]),
            obs["target_delay"][0],
            self._last_jain,
            reward,
            self._cum_reward,
            terminated,
            truncated,
        ])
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
        last_three_1 = self._get_last_three_delays(0)
        last_three_2 = self._get_last_three_delays(1)
        return {
            "last_hello_history_1": last_three_1,
            "last_hello_history_2": last_three_2,
            "num_workers": np.array(self.num_workers_by_target, dtype=np.int64),
            "target_delay": np.array([self.target_delay], dtype=np.float32),
        }
    def _get_info(self):
        return {
            "step": self.current_step,
            "last_action": self._last_action,
            "had_new_ping": self._had_new_ping,
            "cumulative_reward": self._cum_reward,
            "r_total": self._last_r_total,
            "jain": self._last_jain,
            "tracking_penalty": self._last_tracking_penalty,
            "tracking_penalty_weighted": self._last_tracking_penalty_weighted,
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

    def _update_endpoint_delay_history(self, delays: np.ndarray) -> None:
        for idx, value in enumerate(delays):
            self._endpoint_delay_history[idx].append(float(value))

    def _moving_average_endpoint_delays(self) -> np.ndarray:
        avgs = []
        for history in self._endpoint_delay_history:
            if not history:
                avgs.append(0.0)
            else:
                avgs.append(float(np.mean(history)))
        return np.asarray(avgs, dtype=np.float32)

    def _get_pipe_target_delays(self) -> np.ndarray:
        now = time.time()
        delays = []
        for target_idx in range(len(self.target_pairs)):
            self._drain_ping_stream(target_idx)
            history = self._ping_histories[target_idx]
            if history:
                delays.append(max(0.0, now - float(history[-1])))
            else:
                delays.append(float("inf"))
        return np.asarray(delays, dtype=np.float32)

    def _compute_multi_target_reward(self) -> float:
        delays = self._get_pipe_target_delays()
        if delays.size == 0:
            self._last_r_total = 0.0
            self._last_jain = 0.0
            self._last_tracking_penalty = 0.0
            self._last_tracking_penalty_weighted = 0.0
            return 0.0

        self._update_endpoint_delay_history(delays)
        d_bar = self._moving_average_endpoint_delays()
        target = float(self.target_delay)

        r_i = 10.0 * np.exp(-self.reward_sharpness * np.square(d_bar - target))

        r_total = float(np.mean(r_i))
        n = float(r_i.size)
        numerator = float(np.sum(r_i) ** 2)
        denominator = float(n * np.sum(np.square(r_i)) + self.fairness_epsilon)
        jain = numerator / denominator if denominator > 0.0 else 0.0

        finite_d_bar = [float(x) for x in d_bar if np.isfinite(x)]
        tracking = delay_tracking_penalty(finite_d_bar, target)
        tracking_normalized = float(tracking / max(target, 1e-6))
        tracking_weighted = float(self.tracking_penalty_weight * tracking_normalized)
        
        overshoot = np.maximum(0.0, d_bar - target)
        overshoot_penalty = float(np.mean(overshoot))
        
        self._last_r_total = r_total
        self._last_jain = jain
        self._last_tracking_penalty = tracking_normalized
        self._last_tracking_penalty_weighted = tracking_weighted
        return float(self.reward_alpha * r_total + self.reward_beta * jain - tracking_weighted- 0.5 * overshoot_penalty)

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
    def _get_last_three_delays(self, target_idx: int) -> np.ndarray:
        self._drain_ping_stream(target_idx)
        history = self._ping_histories[target_idx]
        if history:
            last_three = list(history)[-3:]
            now = time.time()
            delays = [max(0.0, now - ts) for ts in last_three]
            while len(delays) < 3:
                delays.insert(0, 0.0)
            return np.array(delays[-3:], dtype=np.float32)

        return np.array([0.0, 0.0, 0.0], dtype=np.float32)

    def _get_last_three_now_latency(self, target_idx: int):
        self._drain_ping_stream(target_idx)
        history = self._ping_histories[target_idx]
        if history:
            samples = sorted(history)
            samples.append(time.time())
            return samples
        return [time.time()]
        
    def _get_st_latency(self, target_idx: int) -> float:
        try:
            all_samples = self._get_last_three_now_latency(target_idx)
            intervals = [all_samples[i+1] - all_samples[i] for i in range(len(all_samples)-1)]
            if not intervals:
                return float("inf")
            return max(0.0, sum(intervals) / len(intervals))
        except (ValueError, ZeroDivisionError):
            return float("inf")

    def _reward_from_latest_delay(self, latest_delay: float, workers: int) -> float:
        T = float(self.target_delay)
        steepness = -0.1
        t = float(latest_delay)
        rew = 10 * math.exp(steepness * (t - T) ** 2)
        cost = math.log(workers + 1) / math.log(MAX_WORKERS + 1)
        return rew - cost

    def _transfer_workers(self, to_target_idx: int, count: int = 1) -> None:
        from_target_idx = 1 if to_target_idx == 0 else 0
        for _ in range(int(max(0, count))):
            if self.num_workers_by_target[from_target_idx] <= 0:
                break
            self._send_sender_loop_control(from_target_idx, "down")
            self._send_sender_loop_control(to_target_idx, "up")

    def _transfer_all_workers(self, to_target_idx: int) -> None:
        from_target_idx = 1 if to_target_idx == 0 else 0
        total_workers = min(MAX_WORKERS, int(sum(self.num_workers_by_target)))
        self._send_sender_loop_control(from_target_idx, "reset", arg=0)
        self._send_sender_loop_control(to_target_idx, "reset", arg=total_workers)


    def _single_st_pun_reward_old(self, command) -> float:
        try:
            with open(hello_file_prefix + "latency_history", "r") as f:
                samples = [float(x) for x in f.read().split() if x]
            if not samples:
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

    def _single_st_reward_old(self, command, target_idx: int) -> float:
        self._drain_ping_stream(target_idx)
        history = self._ping_histories[target_idx]
        if not history:
            return 0.0

        latest_ping = float(history[-1])
        latest_delay = max(0.0, time.time() - latest_ping)

        cutoff = 3.0
        scale = -0.03
        if latest_delay <= self.target_delay + cutoff:
            rew = 10.0 * math.exp(scale * (latest_delay - self.target_delay) ** 2)
        else:
            rew = -10.0 + (10.0 * math.exp(scale * cutoff ** 2) + 10.0) * math.exp(
                -0.3 * (latest_delay - (self.target_delay + 2.0))
            )

        workers = int(self.num_workers_by_target[target_idx])
        cost = math.log(workers + 1) / math.log(MAX_WORKERS + 1)
        return rew - cost

    def _single_st_reward_new(self, command, target_idx: int) -> float:
        has_new_msg = self.has_new_ping(target_idx)
        self._had_new_ping = has_new_msg
        if not has_new_msg:
            history = self._ping_histories[target_idx]
            if history:
                latest_ping = float(history[-1])
                latest_delay = max(0.0, time.time() - latest_ping)
                if latest_delay <= float(self.target_delay):
                    workers = int(self.num_workers_by_target[target_idx])
                    return 7.0 - math.log(workers + 1) / math.log(MAX_WORKERS + 1)
                return self._reward_from_latest_delay(latest_delay, int(self.num_workers_by_target[target_idx]))
            return 0.0

        history = self._ping_histories[target_idx]
        if not history:
            return 0.0

        latest_ping = float(history[-1])
        latest_delay = max(0.0, time.time() - latest_ping)
        return self._reward_from_latest_delay(latest_delay, int(self.num_workers_by_target[target_idx]))

    def _single_st_reward(self, command) -> float:
        r1 = self._single_st_reward_old(command, 0)
        r2 = self._single_st_reward_old(command, 1)
        return 0.5 * (r1 + r2)

    def _send_single_ping_control(self, target_idx: int, cmd: str, **kwargs) -> bool:
        payload = {"cmd": cmd}
        payload.update(kwargs)
        control_port = self.single_ping_port if target_idx == 0 else self.single_ping_port_2
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(1.0)
            s.connect((self.single_ping_host, control_port))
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
        ok1 = self._send_single_ping_control(0, "cooldown", seconds=max(0.0, float(seconds)))
        ok2 = self._send_single_ping_control(1, "cooldown", seconds=max(0.0, float(seconds)))
        return ok1 and ok2

    def resume_ping(self) -> bool:
        ok1 = self._send_single_ping_control(0, "resume")
        ok2 = self._send_single_ping_control(1, "resume")
        return ok1 and ok2

    def _send_sender_loop_control(self, target_idx: int, cmd: str, arg: float | int | None = None) -> bool:
        def _reconnect_sender_conn() -> bool:
            try:
                new_conn = self._connect_sender(self.sender_loop_1_addr if target_idx == 0 else self.sender_loop_2_addr)
                old_conn = self._sender_conns[target_idx]
                try:
                    if old_conn:
                        old_conn.close()
                except Exception:
                    pass
                self._sender_conns[target_idx] = new_conn
                if target_idx == 0:
                    self.conn_1 = new_conn
                else:
                    self.conn_2 = new_conn
                return True
            except Exception as reconnect_err:
                print(f"sender_loop reconnect error (target {target_idx}): {reconnect_err}")
                return False

        def _send_once() -> bool:
            conn = self._sender_conns[target_idx]
            payload: dict[str, Any] = {"cmd": cmd}
            if arg is not None:
                payload["arg"] = arg
            conn.sendall(json.dumps(payload).encode() + b"\n")
            buf = b""
            conn.settimeout(2.0)
            while b"\n" not in buf:
                chunk = conn.recv(4096)
                if not chunk:
                    raise ConnectionResetError("sender_loop closed control socket")
                buf += chunk
            conn.settimeout(None)
            reply = json.loads(buf.split(b"\n")[0])
            self.num_workers_by_target[target_idx] = int(reply["n"])
            self.num_workers = int(self.num_workers_by_target[0] + self.num_workers_by_target[1])
            return True

        try:
            return _send_once()
        except Exception as e:
            print(f"sender_loop control error: {e}")
            if not _reconnect_sender_conn():
                return False
            try:
                return _send_once()
            except Exception as e2:
                print(f"sender_loop control retry failed: {e2}")
                return False

    def _clamp_workers(self) -> None:
        excess = int(self.num_workers - MAX_WORKERS)
        if excess <= 0:
            return

        for _ in range(excess):
            if self.num_workers <= MAX_WORKERS:
                break
            if self.num_workers_by_target[0] >= self.num_workers_by_target[1] and self.num_workers_by_target[0] > 0:
                ok = self._send_sender_loop_control(0, "down")
            elif self.num_workers_by_target[1] > 0:
                ok = self._send_sender_loop_control(1, "down")
            else:
                break
            if not ok:
                break
        if self.num_workers > MAX_WORKERS:
            print(f"[sender_loop] WARNING: clamp failed (workers={self.num_workers})")

    def pause_sender_loop(self, seconds: float | None = None) -> bool:
        if seconds is None:
            ok1 = self._send_sender_loop_control(0, "pause")
            ok2 = self._send_sender_loop_control(1, "pause")
            return ok1 and ok2
        ok1 = self._send_sender_loop_control(0, "pause", arg=max(0.0, float(seconds)))
        ok2 = self._send_sender_loop_control(1, "pause", arg=max(0.0, float(seconds)))
        return ok1 and ok2

    def resume_sender_loop(self) -> bool:
        ok1 = self._send_sender_loop_control(0, "resume")
        ok2 = self._send_sender_loop_control(1, "resume")
        return ok1 and ok2

    def _restart_sender_with_retry(self, target_idx: int, sleep_value: float, retries: int = 3) -> bool:
        for attempt in range(1, retries + 1):
            ok = self._send_sender_loop_control(target_idx, "start", arg=float(sleep_value))
            workers = int(self.num_workers_by_target[target_idx])
            if ok and workers >= 1:
                return True
            print(
                f"[reset] sender target {target_idx} restart attempt {attempt}/{retries} "
                f"failed (ok={ok}, workers={workers})"
            )
            time.sleep(0.25)
        return False

    def reset_sender(self):
        ok1 = self._send_sender_loop_control(0, "reset", arg=0)
        ok2 = self._send_sender_loop_control(1, "reset", arg=0)
        if ok1 and ok2:
            self.num_workers_by_target = [0, 0]
            self.num_workers = 0
            return True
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
        delay_1 = self._get_st_latency(0)
        delay_2 = self._get_st_latency(1)
        delay = min(delay_1, delay_2)
        
        reward = self._sigmoid_reward_delay(delay)
        return float(reward)
    
  
    def target_delay_reward(self, R_max=10, k=0.03):
        T = self.target_delay
        delay = min(self._get_st_latency(0), self._get_st_latency(1))
        return R_max * math.exp(-k * (delay - T)**2)
  
    
    def step(self, action) -> tuple[Any, SupportsFloat, bool, bool, dict[str, Any]]:
        global sent, errors
        self._last_action = action
        self.current_step += 1

        with lock:
            sent = 0
            errors = 0

        command = COMMANDS[int(action)]

        reward = 0
        match(command):
            case "noop":
                pass
            case "up1":
                if self.num_workers < MAX_WORKERS:
                    self._send_sender_loop_control(0, "up")
               
            case "down1":
                if self.num_workers_by_target[0] > 0:
                    self._send_sender_loop_control(0, "down")
            case "up2":
                if self.num_workers < MAX_WORKERS:
                    self._send_sender_loop_control(1, "up")
               
            case "down2":
                if self.num_workers_by_target[1] > 0:
                    self._send_sender_loop_control(1, "down")
            case "transfer1":
                self._transfer_workers(0, 1)
                
            case "transfer2":
                self._transfer_workers(1, 1)

            case "transfer1_all":
                self._transfer_all_workers(0)

            case "transfer2_all":
                self._transfer_all_workers(1)

        self._clamp_workers()
        
        time.sleep(0.1)
        reward += self._compute_multi_target_reward()
        self._cum_reward += reward

        terminated = False
        truncated  = self.current_step >= self.max_steps
        info       = self._get_info()
        obs        = self._get_obs()
        
        self._log_to_csv(obs, action, reward, terminated, truncated)
        if self.print_freq and self.current_step % max(1, int(self.print_freq)) == 0:
            print(f"step={self.current_step} reward={reward:.4f} cumulative={self._cum_reward:.4f} new_ping={self._had_new_ping}, last_hello_1={obs['last_hello_history_1']} last_hello_2={obs['last_hello_history_2']} num_workers={obs['num_workers']} target={obs['target_delay']}")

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
        self._ping_histories[0].clear()
        self._ping_histories[1].clear()
        for history in self._endpoint_delay_history:
            history.clear()
        self._last_r_total = 0.0
        self._last_jain = 0.0
        self._last_tracking_penalty = 0.0
        self._last_tracking_penalty_weighted = 0.0
        self._ping_stream_buffers[0] = ""
        self._ping_stream_buffers[1] = ""
        self._drain_ping_stream(0)
        self._drain_ping_stream(1)
        self._recover_single_ping_target(0)
        self._recover_single_ping_target(1)
        print("cooldown")
        self.request_ping_cooldown(10)
        self.pause_sender_loop()
        self.reset_sender()
        self.num_workers_by_target = [0, 0]
        self.num_workers = 0
        time.sleep(5)
        ep_num +=1
        stable_0 = self._wait_for_stable_latency(0)
        stable_1 = self._wait_for_stable_latency(1)
        stable = stable_0 and stable_1
        if not stable:
            print("[reset] Server not stable — restarting sender anyway to avoid zero-load episodes.")
        ok1 = self._restart_sender_with_retry(0, self.sleep)
        ok2 = self._restart_sender_with_retry(1, self.sleep)
        if not (ok1 and ok2):
            print(
                "[reset] WARNING: failed to restart one or more sender loops after reset "
                f"(workers={self.num_workers_by_target})."
            )
        observation = self._get_obs()
        info = self._get_info()
        return observation, info
    
    def _wait_for_stable_latency(self, target_idx: int, threshold: float = 0.5, n_stable: int = 5, timeout: float = 40.0) -> bool:
        print(f"Waiting for stable latency (file age <{threshold}s for {n_stable} consecutive pings)...")
        stable = 0
        deadline = time.time() + timeout
        while time.time() < deadline:
            lat = self._get_st_latency(target_idx)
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
        self._recover_single_ping_target(target_idx)
        return False

    def _cleanup_single_ping(self) -> None:
        for target_idx in (0, 1):
            try:
                self._send_single_ping_control(target_idx, "stop")
            except Exception:
                pass

        for i, proc in enumerate(getattr(self, "_ping_procs", [])):
            owns_proc = bool(getattr(self, "_owns_ping_procs", [False, False])[i])
            if not owns_proc or proc is None:
                continue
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
            for conn in getattr(self, "_sender_conns", []):
                if conn:
                    conn.close()
        except Exception:
            pass
        try:
            for ping_stream in getattr(self, "_ping_streams", []):
                if ping_stream:
                    ping_stream.close()
        except Exception:
            pass
        self._cleanup_single_ping()
