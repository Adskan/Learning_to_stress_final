import os
import sys
from pathlib import Path

import numpy as np
import matplotlib.pyplot as plt

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.append(str(REPO_ROOT))

from paths import REPO_ROOT as ROOT_DIR

stats_path = os.fspath(ROOT_DIR / "get_stats_16.csv")
out_png = "get_flood_metrics"
def main():
    data = []
    with open(stats_path) as file:
        file.readline()
        data = [[float(y) for y in x.strip().split(",")] for x in file]
    data = np.array(data)
    success,error,rate,workers  = data.T
    plt.figure(figsize=(11, 5))
    
    plt.plot(range(1, len(success) + 1), success, label="Successfull packets", linewidth=1.5)
    plt.plot(range(1, len(error) + 1), error, label="Timed out packets", linewidth=1.5)
    plt.xlabel("Sample")
    plt.ylabel("HTTP delay (s)")
    plt.title("GET request overload packet status")
    plt.grid(True, alpha=0.3)
    plt.legend()
    plt.tight_layout()
    plt.savefig(f"{out_png}_{workers[0]}.png", dpi=150)
    print(f"saved: {out_png}")

    
        
if __name__ == "__main__":
    main()
    