import os
import sys
from pathlib import Path

import matplotlib.pyplot as plt
from sklearn.linear_model import LinearRegression

import numpy as np

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
	sys.path.append(str(REPO_ROOT))

from paths import REPO_ROOT as ROOT_DIR

path = os.fspath(ROOT_DIR)

data = np.genfromtxt(f"{path}/get_stats_64.csv", delimiter=",", skip_header=1)

sent,errors,rate,workers,timestamp = [data[:, i] for i in range(data.shape[1])]


out_png = "./single_random_success_error_flat.png"

#if not Path(normal_csv).is_file():
#    raise FileNotFoundError(f"Missing file: {normal_csv}")
#if not Path(spammer_csv).is_file():
#    raise FileNotFoundError(f"Missing file: {spammer_csv}")
#if not Path(spammer_csv).is_file():
#    raise FileNotFoundError(f"Missing file: {bash_spammer_csv}")
#if not Path(double_bash_spammer_csv).is_file():
#    raise FileNotFoundError(f"Missing file: {double_bash_spammer_csv}")
#normal = read_time_total(normal_csv)
#spammer = read_time_total(spammer_csv)
#triple_spammer = read_time_total(triple_spammer_delay_300s_1_csv)
#bash_spammer = read_time_total(bash_spammer_csv)
timestamp = [ x - timestamp[0] for x in timestamp]

plt.figure(figsize=(11, 5))
#timestamp = timestamp.reshape(-1,1)
print(sent)
#derivative = np.gradient(sent, timestamp)
#

#derivative = model.score(timestamp, sent)
plt.plot(timestamp, rate)
#plt.plot(timestamp, sent, label="sent", linewidth=1.5)
#plt.plot(timestamp, errors, label="errors", linewidth=1.5)
#plt.plot(range(1, len(normal) + 1), normal, label="Normal traffic", linewidth=1.5)
#plt.plot(range(1, len(spammer) + 1), spammer, label="Python script Mosaic sender", linewidth=1.5)
#plt.plot(range(1, len(triple_spammer) + 1), triple_spammer, label="Triple Python script Mosaic sender", linewidth=1.5)
#plt.plot(range(1, len(bash_spammer) + 1), bash_spammer, label="Single Bash sender", linewidth=1.5)
#plt.plot(range(1, len(double_bash_spammer) + 1), double_bash_spammer, label="Double bash sender", linewidth=1.5)
plt.ylim(0)
plt.xlim(-100)
plt.xlabel("Sample")
plt.ylabel("HTTP delay (s)")
plt.title("Server response time with 1s sleep between ping")
plt.grid(True, alpha=0.3)
plt.legend()
plt.tight_layout()
plt.savefig(out_png, dpi=150)
print(f"saved: {out_png}")

