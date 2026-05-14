# Master-thesis-testing

## Setup

1) Build Database scheme:
sudo .venv/bin/python3 db/init_db.py 

2) Install Python deps (host side):
```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

3) Ensure Mininet is installed and working.

4) Optional: install Zeek if you want IDS logs (topology falls back to tcpdump if Zeek is missing).

## Run topology

### Throughput test topology
```bash
sudo -E python3 throughput_test/topo.py --server advanced --port 80
```

### External sender topology
```bash
sudo -E python3 external_sender/topo.py --server advanced --port 80
```

## Running senders (examples)

In Mininet, open a host terminal (e.g., `xterm inter0`) and run:
```bash
python3 external_sender/sender_loop.py
```

For multi-target runs (two sender loops):
```bash
python3 external_sender/sender_loop_multi.py
```

Then run a controller/predictor from the host:
```bash
python3 external_sender/predict.py --episodes 1
```

## What to change for your environment

- Absolute paths: several scripts hardcode paths like `/home/askansen12/thesis/Master-thesis-testing`, `/home/adrianskansen/thesis/Master-thesis-testing`, and `/new_vol/Master-thesis-testing`. Update these to your local repo path.
- IPs/ports: defaults assume `App` is `10.0.0.3`, inter hosts are `192.168.0.11/12`, and ping/control ports are `9999/9998/9997/9996/9995`. Update if your topology differs.
- CPU limits: if you want app CPU capping, install `cpulimit` or adjust the `--app-cpu` / `--app-cpulimit` flags in the topology.