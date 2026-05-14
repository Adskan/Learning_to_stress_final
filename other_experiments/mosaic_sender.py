import os
import csv
import json
from scapy.layers.inet import IP, TCP
from scapy.all import Raw, L3RawSocket, conf

SRC_IP = "192.0.0.12"
DST_IP = "192.168.0.12"
SPORT = 12345
IFACE = "attack-eth0"
MAX_PAYLOAD_BYTES = 1200

csv_path = os.path.expanduser(
    "~/.cache/kagglehub/datasets/wardac/applicationlayer-ddos-dataset/versions/1/train_mosaic.csv"
)
count = 0
trimmed = 0

try:
    conf.iface = IFACE
except Exception:
    pass

try:
    sock = L3RawSocket(iface=conf.iface)
except Exception:
    sock = L3RawSocket()

with open(csv_path, newline="") as f:
    reader = csv.DictReader(f)
    for row in reader:
        dport = int(row.get("Destination_Port") or 0)
        payload = json.dumps(row, ensure_ascii=False).encode("utf-8")
        if len(payload) > MAX_PAYLOAD_BYTES:
            payload = payload[:MAX_PAYLOAD_BYTES]
            trimmed += 1
        pkt = IP(src=SRC_IP, dst=DST_IP) / TCP(sport=SPORT, dport=dport) / Raw(load=payload)
        sock.send(pkt)
        count += 1

print(f"sent={count} trimmed={trimmed}")
