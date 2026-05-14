import matplotlib.pyplot as plt
from pathlib import Path


def read_time_total(csv_path: str):
    raw_t = []
    raw_v = []
    start = None
    with open(csv_path, "r", encoding="utf-8") as f:
        _ = f.readline()  # header: t,seq,http_code,time_total_s
        for line in f:
            parts = line.strip().split(",")
            if len(parts) < 4:
                continue
            try:
                t = float(parts[0])
                v = float(parts[3])
                if start is None:
                    start = t
                raw_t.append(t - start)
                raw_v.append(v)
            except ValueError:
                continue

    # Build plot arrays: flat when falling, diagonal when rising
    timestamp = []
    values = []
    for i, (t, v) in enumerate(zip(raw_t, raw_v)):
        if i > 0 and v < values[-1]:
            # insert a horizontal hold point just before this timestamp
            timestamp.append(t - 1e-6)
            values.append(values[-1])
        timestamp.append(t)
        values.append(v)

    return timestamp, values


def main():
  
    double_bash_spammer_csv = "/tmp/random_page_30min.csv"
    out_png = "./single_random_agent_30min.png"

 
    time_stamp, delay = read_time_total(double_bash_spammer_csv)

    plt.figure(figsize=(11, 5))
    plt.plot(time_stamp, delay, label="pings", linewidth=1.5)
    plt.xlim(0,1800)
    plt.ylim(0)
    plt.xlabel("Seconds since start")
    plt.ylabel("HTTP delay (s)")
    plt.title("Server response time with random pages, 64 workers")
    plt.grid(True, alpha=0.3)
    plt.legend()
    plt.tight_layout()
    plt.savefig(out_png, dpi=150)
    print(f"saved: {out_png}")


if __name__ == "__main__":
    main()


