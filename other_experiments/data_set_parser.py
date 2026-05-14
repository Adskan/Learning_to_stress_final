import json
from typing import Optional
from scapy.all import send, Row
 from scapy.layers.inet import IP, TCP


from throughput_test.data_fields import iter_rows


def row_to_packet(row: dict, src_ip: str = "127.0.0.1", dst_ip: str = "127.0.0.1", default_sport: int = 12345):
    dport = int(row["Destination_Port"]) if row.get("Destination_Port") is not None else 5000
    sport = int(row.get("Source_Port") or default_sport)
    payload = json.dumps(row, ensure_ascii=False).encode("utf-8")
    return IP(src=src_ip, dst=dst_ip) / TCP(sport=sport, dport=dport, flags="PA") / Raw(load=payload)


def send_packet(pkt) -> None:
    for row in iter_rows():
        dport = row["Destination_Port"]
        label = row["Label"]
        send(pkt, verbose=False)


def send_mosaic(limit: Optional[int] = None, dry_run: bool = True, src_ip: str = "127.0.0.1", dst_ip: str = "127.0.0.1") -> int:
    count = 0
    for row in iter_rows(limit=limit):
        if dry_run:
            print(json.dumps(row, ensure_ascii=False))
        else:
            pkt = row_to_packet(row, src_ip=src_ip, dst_ip=dst_ip)
            send_packet(pkt)
        count += 1
    return count


if __name__ == "__main__":
    processed = send_mosaic(limit=3, dry_run=True)
    print(f"Processed {processed} rows")