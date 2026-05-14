import os
import glob
import sys
from pathlib import Path
from datetime import datetime
from stable_baselines3 import PPO, DQN
from stable_baselines3.common.monitor import Monitor
from stable_baselines3.common.vec_env import DummyVecEnv
from stable_baselines3.common.callbacks import CheckpointCallback, BaseCallback

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.append(str(REPO_ROOT))

from paths import CHECKPOINTS_DIR, LOGS_DIR
from main_experiments.single_target.triple_ppo import measure_baseline, DQN_DDOS_ENV
from main_experiments.multi_target.triple_ppo_multi import PPO_MULTI

PING_INTERMEDIATE_IP = "192.168.0.13"
PING_INTERMEDIATE_IP_2 = "192.168.0.14"
baseline = measure_baseline(PING_INTERMEDIATE_IP, 80, n_samples=1)
import csv as _csv

EXPERIMENT_NAME = "MULTI_TARGET_1_14w_trans4"
TIMESTAMP = datetime.now().strftime("%Y%m%d_%H%M%S")
EXP_LABEL = f"{EXPERIMENT_NAME}_{TIMESTAMP}"

LOSS_DIR = os.fspath(LOGS_DIR / "loss_logs" / EXP_LABEL)
os.makedirs(LOSS_DIR, exist_ok=True)

class LossLoggerCallback(BaseCallback):
    def __init__(self, log_path):
        super().__init__()
        self._f = open(log_path, "w", newline="")
        self._w = _csv.writer(self._f)
        self._w.writerow(["update", "policy_loss", "value_loss", "entropy"])
        self._update = 0

    def _on_step(self) -> bool:
        return True

    def _on_rollout_end(self) -> None:
        self._update += 1
        kv = self.model.logger.name_to_value
        self._w.writerow([
            self._update,
            kv.get("train/policy_gradient_loss", float("nan")),
            kv.get("train/value_loss",            float("nan")),
            kv.get("train/entropy_loss",          float("nan")),
        ])
        self._f.flush()
def make_env_single():
    def _init():
        env = DQN_DDOS_ENV(
            threshold=0.5,
            dst_ip="192.168.0.11",
            src_ip="0.0.0.0",
            intermediates=[],
            enabled=False,
            target_ip=PING_INTERMEDIATE_IP,
            target_port=80,
            n_features=5,
            n_actions=5,
            max_steps=2_048,
            sender_sleep=0.08,
            baseline=baseline,
            log_path=f"training_log_{EXP_LABEL}.csv",
        )
        return Monitor(env)
    return _init

def make_env_MULTI():
    def _init():
        env = PPO_MULTI(
            threshold=0.5,
            dst_ip="192.168.0.11",
            src_ip="0.0.0.0",
            intermediates=[],
            enabled=False,
            target_ip=PING_INTERMEDIATE_IP,
            target_port=80,
            target_ip_2=PING_INTERMEDIATE_IP_2,
            target_port_2=80,
            n_features=5,
            n_actions=5,
            max_steps=2_048,
            sender_sleep=0.08,
            tracking_penalty_weight=0.1,
            baseline=baseline,
            log_path=f"training_log_{EXP_LABEL}.csv",
        )
        return Monitor(env)
    return _init

env = DummyVecEnv([make_env_MULTI()])

checkpoint_callback = CheckpointCallback(
    save_freq=2_048,
    save_path=os.fspath(CHECKPOINTS_DIR / "full_train_multi"),
    name_prefix=f"{EXP_LABEL}",
    verbose=1,
)
def get_low_model():
    return PPO(
        "MultiInputPolicy",
        env,
        verbose=1,
        learning_rate=3e-4,
        n_steps=2048,
        batch_size=128,
        ent_coef=0.03,
        n_epochs=10,
        gamma=0.99,
        gae_lambda=0.96,
        clip_range=0.2,
        policy_kwargs=dict(
            net_arch=dict(pi=[128, 128], vf=[128,128])
        ),
    )
# 12288
def get_high_model():
    return PPO(
        "MultiInputPolicy",
        env,
        verbose=1,
        learning_rate=3e-4,
        n_steps=2048,
        batch_size=128,
        ent_coef=0.2,
        n_epochs=10,
        gamma=0.93,
        gae_lambda=0.96,
        clip_range=0.2,
        policy_kwargs=dict(
            net_arch=dict(pi=[128, 128], vf=[128, 128])
        ),
    )
    
def get_multi_model():
    return PPO(
        "MultiInputPolicy",
        env,
        verbose=1,
        learning_rate=3e-4,
        n_steps=2048,
        batch_size=128,
        ent_coef=0.05,
        n_epochs=10,
        gamma=0.99,
        gae_lambda=0.96,
        clip_range=0.2,
        policy_kwargs=dict(
            net_arch=dict(pi=[128, 128], vf=[128,128]) #best results were given with 64,64
        ),
    )
    
checkpoints = os.fspath(
    CHECKPOINTS_DIR # /  "full_train_multi/<model>"
)
checkpoints = 0 #remove this for using checkpoints
if checkpoints:
    latest_checkpoint = checkpoints
    print(f"Loading checkpoint: {latest_checkpoint}")
    try:
        model = PPO.load(latest_checkpoint, env=env)
    except ValueError as e:
        print(f"Checkpoint incompatible with current env ({e}); starting fresh: {EXP_LABEL}")
        model = get_high_model()
else:
    print(f"No checkpoint found for pattern {checkpoints}, starting fresh experiment: {EXP_LABEL}")
    model =  get_multi_model()
loss_logger = LossLoggerCallback(os.path.join(LOSS_DIR, "loss_log_simple.csv"))
try:
    model.learn(total_timesteps=2_048*100, callback=[checkpoint_callback, loss_logger], reset_num_timesteps=False)
    model.save(f"model_{EXP_LABEL}")
finally:
    env.close()
