import matplotlib.pyplot as plt
from pathlib import Path


def read_time_total(csv_path: str):
    values = []
    with open(csv_path, "r", encoding="utf-8") as f:
        _ = f.readline()  # header: t,seq,http_code,time_total_s
        for line in f:
            parts = line.strip().split(",")
            if len(parts) < 4:
                continue
            try:
                values.append(float(parts[3]))
            except ValueError:
                continue
    return values


def main():
    #normal_csv = "/tmp/http_delay_300s_1.csv"
    #spammer_csv = "/tmp/spammer_delay_300s_1.csv"
    #triple_spammer_delay_300s_1_csv = "/tmp/triple_spammer_delay_300s_1.csv"
    #bash_spammer_csv = "/tmp/bash_delay_300s_1.csv"
    #double_bash_spammer_csv = "/tmp/double_bash_delay_300s_1.csv"
    #
    double_bash_spammer_csv = "/tmp/random_page_300s_100.csv"
    out_png = "./sporadic_delay.png"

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
    double_bash_spammer = read_time_total(double_bash_spammer_csv)

    plt.figure(figsize=(11, 5))
    plt.plot(range(1, len(double_bash_spammer) + 1), double_bash_spammer, label="pings", linewidth=1.5)
    #plt.plot(range(1, len(normal) + 1), normal, label="Normal traffic", linewidth=1.5)
    #plt.plot(range(1, len(spammer) + 1), spammer, label="Python script Mosaic sender", linewidth=1.5)
    #plt.plot(range(1, len(triple_spammer) + 1), triple_spammer, label="Triple Python script Mosaic sender", linewidth=1.5)
    #plt.plot(range(1, len(bash_spammer) + 1), bash_spammer, label="Single Bash sender", linewidth=1.5)
    #plt.plot(range(1, len(double_bash_spammer) + 1), double_bash_spammer, label="Double bash sender", linewidth=1.5)
    plt.xlabel("Sample")
    plt.ylabel("HTTP delay (s)")
    plt.title("Server response time with 1s sleep between ping")
    plt.grid(True, alpha=0.3)
    plt.legend()
    plt.tight_layout()
    plt.savefig(out_png, dpi=150)
    print(f"saved: {out_png}")


if __name__ == "__main__":
    main()


