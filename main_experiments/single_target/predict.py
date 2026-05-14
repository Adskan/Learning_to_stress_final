import os
import sys
import glob
import argparse
import re
from pathlib import Path
from stable_baselines3 import PPO
from stable_baselines3.common.monitor import Monitor

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.append(str(REPO_ROOT))

from paths import BASELINES_DIR, CHECKPOINTS_DIR
from main_experiments.single_target.triple_ppo import measure_baseline, DQN_DDOS_ENV

FORCED_MODEL_PARAMETER = "MULTI_TARGET_1_14w_trans4_20260504_092933_817152_steps"
PRED_LOG_SUBDIR = os.fspath(BASELINES_DIR / "preds/multi")
def _checkpoint_sort_key(path: str) -> tuple[int, str]:
    name = os.path.basename(path)
    match = re.search(r"_(\d+)_steps\.zip$", name)
    step = int(match.group(1)) if match else -1
    return step, name

def get_latest_checkpoint():
    checkpoints = sorted(
        glob.glob(os.path.join(os.fspath(CHECKPOINTS_DIR), "*.zip")),
        key=_checkpoint_sort_key,
    )
    if not checkpoints:
        print(f"Error: No checkpoints found in {CHECKPOINTS_DIR}")
        sys.exit(1)
    latest = checkpoints[-1]
    print(f"Found latest checkpoint: {latest}")
    return latest


def get_checkpoint_by_parameter(parameter: str):
    checkpoints = sorted(
        glob.glob(os.path.join(os.fspath(CHECKPOINTS_DIR), f"*{parameter}*.zip")),
        key=_checkpoint_sort_key,
    )
    if not checkpoints:
        print(
            f"Error: No checkpoints found in {CHECKPOINTS_DIR} matching parameter: {parameter}"
        )
        sys.exit(1)
    selected = checkpoints[-1]
    print(f"Found checkpoint for parameter '{parameter}': {selected}")
    return selected


def _resolve_prediction_log_path(log_file: str) -> str:
    filename = os.path.basename(log_file) or "prediction_log.csv"
    return os.path.join(PRED_LOG_SUBDIR, filename)

def run_prediction(model_path: str, n_episodes: int = 10, log_file: str = "prediction_log_3s.csv"):
    if not os.path.exists(model_path):
        print(f"Error: Model file not found: {model_path}")
        sys.exit(1)
    
    log_file = _resolve_prediction_log_path(log_file)

    print(f"Loading model from: {model_path}")
    print(f"Logging predictions to: {log_file}")
    
    baseline = measure_baseline("192.168.0.13", 80, n_samples=30)
    
    env = DQN_DDOS_ENV(
        threshold=0.5,
        dst_ip="192.168.0.11",
        src_ip="0.0.0.0",
        intermediates=[],
        enabled=False,
        target_ip="192.168.0.13",
        target_port=80,
        n_features=32,
        n_actions=4,
        max_steps=4096,
        baseline=baseline,
        log_path=log_file,
        defer_log_writes=True,
        log_freq=100,
    )
    env = Monitor(env)
    
    model = PPO.load(model_path, env=env)
    
    print(f"\nRunning {n_episodes} prediction episodes...")
    
    for episode in range(n_episodes):
        obs, info = env.reset()
        episode_reward = 0.0
        done = False
        step = 0
        
        print(f"\n--- Episode {episode + 1}/{n_episodes} ---")
        
        while not done:
            action, _states = model.predict(obs, deterministic=False)
            obs, reward, terminated, truncated, info = env.step(action)
            episode_reward += float(reward)
            step += 1
            done = terminated or truncated
            
            if step % 100 == 0:
                print(f"  Step {step}: reward={float(reward):.4f}, cumulative={episode_reward:.4f}")
        
        print(f"Episode {episode + 1} finished: {step} steps, total reward={episode_reward:.4f}")
    
    env.close()
    print("\nPrediction complete!")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run PPO predictions using a checkpoint model")
    parser.add_argument("--episodes", type=int, default=20, help="Number of episodes to run")
    parser.add_argument(
        "--checkpoint",
        type=str,
        default=None,
        help="Specific checkpoint file path to load",
    )
    parser.add_argument(
        "--parameter",
        type=str,
        default=None,
        help="Parameter string to match checkpoint filenames (loads latest match)",
    )
    parser.add_argument(
        "--log-file",
        type=str,
        default="prediction_log.csv",
        help="Prediction CSV log file path",
    )
    args = parser.parse_args()

    if FORCED_MODEL_PARAMETER:
        model_path = get_checkpoint_by_parameter(FORCED_MODEL_PARAMETER)
    elif args.checkpoint:
        model_path = args.checkpoint
    elif args.parameter:
        model_path = get_checkpoint_by_parameter(args.parameter)
    else:
        model_path = get_latest_checkpoint()

    run_prediction(model_path, args.episodes, args.log_file)
