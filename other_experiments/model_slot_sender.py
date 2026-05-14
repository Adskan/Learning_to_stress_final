from scapy.all import Raw, conf, arping, L3RawSocket
from scapy.layers.inet import IP, TCP
import time

runtime = 5
inter_prefix = "192.168.0."
num_inters = 5
target_port = 80
count = 0
message = "hello"
conf.verb = 0

def main():
    global count

    try:
        conf.iface = conf.iface or "attack-eth0"
    except Exception:
        pass

    try:
        s = L3RawSocket(iface=conf.iface)
    except Exception:
        s = L3RawSocket()

    targets = [f"{inter_prefix}{i+11}" for i in range(num_inters)]

    for t in targets:
        try:
            arping(t, verbose=0, timeout=0.2, iface=conf.iface)
        except Exception:
            pass

    pkts = [IP(dst=t) / TCP(dport=target_port, flags="S") / Raw(load=message) for t in targets]

    start_time = time.time()
    n = len(pkts)

    while True:
        if time.time() - start_time > runtime:
            print(count)
            return

        s.send(pkts[count % n])
        count += 1


if __name__ == "__main__":
    main()
