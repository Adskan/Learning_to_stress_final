

import os
import argparse
import subprocess
import sys
from pathlib import Path
from mininet.cli import CLI
from mininet.topo import Topo
from mininet.net import Mininet
from mininet.node import Controller, OVSSwitch, CPULimitedHost
from mininet.log import setLogLevel, info
from mininet.clean import cleanup
from shutil import which
import time

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.append(str(REPO_ROOT))

from paths import (
    FLASK_ADV_DIR,
    FLASK_BASIC_DIR,
    PCAP_LOG_DIR,
    REPO_ROOT as ROOT_DIR,
    TIMING_VALIDATION_DIR,
    VENV_PIP,
    VENV_PYTHON,
    ZEEK_LOG_DIR,
)

num_nodes = 4
TRAFFIC_INTERMEDIATE_IDS = [0, 1]
PING_INTERMEDIATE_IDS = [2, 3]
FORWARD_NODE_NET = "192.168."  # attacker/inter side behind IDS
FORWARD_NODE_MASK = "/24"

class TestTopo(Topo):
    def build(self, app_cpu=1.0, enable_cpu_limit=False):
        s1 = self.addSwitch("s1")
        s2 = self.addSwitch("s2")
        s3 = self.addSwitch("s3")
        attack = self.addHost("attack", inNamespace=True)
        if enable_cpu_limit:
            app1 = self.addHost("App1", cls=CPULimitedHost, cpu=app_cpu, inNamespace=True)
            app2 = self.addHost("App2", cls=CPULimitedHost, cpu=app_cpu, inNamespace=True)
        else:
            app1 = self.addHost("App1", inNamespace=True)
            app2 = self.addHost("App2", inNamespace=True)
        ids = self.addHost("IDS", inNamespace=True)
        self.addLink(attack, s1)
        for i in range(num_nodes):
            h = self.addHost(f"inter{i}", inNamespace=True)
            self.addLink(h, s1)
            self.addLink(h, s2)
        self.addLink(ids, s2)
        self.addLink(ids, s3)
        self.addLink(app1, s3)
        self.addLink(app2, s3)
        
def get_forward_ip(i: int) -> str:
    base_octet = i // 254
    host_octet = (i % 254) + 11
    return f"{FORWARD_NODE_NET}{base_octet}.{host_octet}{FORWARD_NODE_MASK}"

def setup_zeek(net, repo_root: str, python_bin: str):

    ids = net.get("IDS")
    info("*** Starting IDS monitoring\n")

    repo_zeek_dir = os.fspath(ZEEK_LOG_DIR)
    repo_pcap_dir = os.fspath(PCAP_LOG_DIR)
    ids.cmd(f"mkdir -p {repo_zeek_dir} {repo_pcap_dir}")

    intfs = [i.name for i in ids.intfList() if i.name.startswith("IDS-eth")]
    intfs.sort()
    info(f"*** IDS interfaces detected: {', '.join(intfs) if intfs else '(none)'}\n")
    if len(intfs) == 0:
        info("*** WARN: No IDS interfaces found, skipping IDS monitor\n")
    else:
        zeek_candidates = [
            os.fspath(ROOT_DIR / "zeek/bin/zeek"),
            "/opt/zeek/bin/zeek",
            ids.cmd("command -v zeek || true").strip(),
        ]
        zeek_path = next((p for p in zeek_candidates if p and ids.cmd(f"test -x {p} && echo OK || true").strip() == "OK"), "")
        info(f"*** Zeek candidate paths: {', '.join([p for p in zeek_candidates if p])}\n")
        info(f"*** Zeek selected path: {zeek_path if zeek_path else '(none found)'}\n")
        if zeek_path:
            started = []
            for i in intfs:
                subdir = f"{repo_zeek_dir}/{i}"
                ids.cmd(f"mkdir -p {subdir}")
                icmp_script = "/opt/zeek/share/zeek/policy/protocols/icmp/main.zeek"
                zeek_cmd = (
                    f"nohup {zeek_path} -C -i {i} "
                    f"{icmp_script if ids.cmd(f'test -f {icmp_script} && echo OK || true').strip() == 'OK' else ''} "
                    f"\"Log::default_logdir={subdir}\" "
                    f">{subdir}/zeek.out 2>&1 &"
                )
                info(f"*** Running: {zeek_cmd}\n")
                ids.cmd(zeek_cmd)
                started.append(i)
            info(f"*** Zeek started ({zeek_path}) per-interface on: {', '.join(started)}\n")
        else:
            for i in intfs:
                pcap_path = f"{repo_pcap_dir}/{i}.pcap"
                tcpdump_cmd = (
                    f"nohup tcpdump -U -i {i} -w {pcap_path} "
                    f"-s 0 -n >{repo_pcap_dir}/{i}.out 2>&1 &"
                )
                info(f"*** Running: {tcpdump_cmd}\n")
                ids.cmd(tcpdump_cmd)
            info(f"*** tcpdump started on IDS interfaces: {', '.join(intfs)}\n")

    init_db_script = os.path.join(repo_root, "db", "init_db.py")
    for app_name in ["App1", "App2"]:
        app_host = net.get(app_name)
        info(f"*** Initializing application database on {app_name} node\n")
        init_out = app_host.cmd(f"{python_bin} {init_db_script} || true")
        if init_out:
            info(f"*** DB init output ({app_name}):\n{init_out}\n")
def ensure_host_deps(repo_root: str, server: str) -> str:
    """Create a local venv and install deps for the selected server.
    Returns the path to the venv python executable.
    """
    if server not in {"basic", "advanced"}:
        return "python3"

    if server == "basic":
        app_dir = os.fspath(FLASK_BASIC_DIR)
        req = os.path.join(app_dir, "requirements.txt")
    else:
        app_dir = os.fspath(FLASK_ADV_DIR)
        req = os.path.join(app_dir, "requirements.txt")

    venv_dir = os.fspath(VENV_PYTHON.parent.parent)
    py_bin = os.fspath(VENV_PYTHON)
    pip_bin = os.fspath(VENV_PIP)

    if not os.path.exists(py_bin):
        info(f"*** Creating venv at {venv_dir}\n")
        subprocess.run(["python3", "-m", "venv", venv_dir], check=True)

    if os.path.isfile(req):
        info(f"*** Installing deps from {req} into {venv_dir}\n")
        subprocess.run([pip_bin, "install", "-r", req], check=True)
    else:
        info(f"*** WARN: requirements not found: {req}\n")

    return py_bin


def start_app_server(net: Mininet, repo_root: str, server: str, port: int, python_bin: str, app_host_name: str, app_cpulimit: int = 0) -> None:
    """Start either the basic or advanced Flask app inside one app host namespace."""
    if server not in {"basic", "advanced"}:
        info(f"*** App server disabled on {app_host_name} (server=none)\n")
        return

    app = net.get(app_host_name)
    logs_dir = os.path.join(repo_root, "logs", "app", server)
    os.makedirs(logs_dir, exist_ok=True)
    suffix = app_host_name.lower()
    log_path = os.path.join(logs_dir, f"server_{suffix}.out")
    pid_path = os.path.join(logs_dir, f"server_{suffix}.pid")

    cpu_prefix = ""
    if app_cpulimit > 0:
        has_cpulimit = app.cmd("command -v cpulimit || true").strip()
        if has_cpulimit:
            cpu_prefix = f"cpulimit -l {app_cpulimit} -- "
            info(f"*** Applying process CPU cap to {app_host_name} server: {app_cpulimit}%\n")
        else:
            info(f"*** WARN: cpulimit not found; starting {app_host_name} without process CPU cap\n")

    if server == "basic":
        app_dir = os.fspath(FLASK_BASIC_DIR)
        cmd = (
            f"bash -lc 'cd {app_dir} && "
            f"nohup {cpu_prefix}{python_bin} python_flask.py > {log_path} 2>&1 & echo $! > {pid_path}'"
        )
    else:
        app_dir = os.fspath(FLASK_ADV_DIR)
        cmd = (
            f"bash -lc 'cd {app_dir} && "
            f"nohup {cpu_prefix}{python_bin} -c "
            f"\"from app import app; app.run(host=\\\"0.0.0.0\\\", port={port})\" "
            f"> {log_path} 2>&1 & echo $! > {pid_path}'"
        )

    info(f"*** Launching {server} Flask on {app_host_name}: {cmd}\n")
    app.cmd(cmd)
    info(f"*** {server.capitalize()} Flask started on {app_host_name} (port {port}), logs: {log_path}\n")


def wait_for_app_listen(app_host, app_name: str, app_ip: str, port: int, timeout_sec: int = 20) -> bool:
    """Poll an app host until it is truly reachable on app_ip:port."""
    info(f"*** Waiting for {app_name} to listen on {app_ip}:{port}\n")
    for _ in range(timeout_sec):
        # Strict listener check for exact :port socket.
        out = app_host.cmd(f"bash -lc 'ss -ltn | grep -E \":{port}\\\\s\" || true'")
        if out.strip():
            # Real connect check avoids false positives from stale/mismatched listeners.
            rc = app_host.cmd(
                "python3 -c \""
                "import socket,sys;"
                f"s=socket.socket();s.settimeout(0.5);r=s.connect_ex(('{app_ip}',{port}));"
                "s.close();sys.exit(0 if r==0 else 1)"
                "\"; echo $?"
            ).strip()
            if rc == "0":
                info(f"*** {app_name} is listening on {app_ip}:{port}\n")
                return True
        time.sleep(1)
    info(f"*** WARN: {app_name} not listening on {app_ip}:{port} after {timeout_sec}s\n")
    return False


def find_bmv2_cli(ids_host=None) -> tuple:
    """Return (cli_cmd, is_python) for BMv2 runtime CLI.
    Prefers simple_switch_CLI if available, else runtime_CLI.py.
    ids_host can be a Mininet host to run shell checks in its namespace.
    """
    # Try system PATH for simple_switch_CLI
    cli = which("simple_switch_CLI")
    if cli:
        return (cli, False)
    # Common install locations
    candidates = [
        "/usr/local/bin/simple_switch_CLI",
        "/usr/bin/simple_switch_CLI",
        os.path.expanduser("~/behavioral-model/tools/simple_switch_CLI"),
    ]
    for c in candidates:
        if os.path.isfile(c) and os.access(c, os.X_OK):
            return (c, False)
    # Fallback: runtime_CLI.py
    py_candidates = [
        os.path.expanduser("~/behavioral-model/tools/runtime_CLI.py"),
        "/usr/local/share/behavioral-model/tools/runtime_CLI.py",
        "/usr/share/behavioral-model/tools/runtime_CLI.py",
    ]
    for p in py_candidates:
        if os.path.isfile(p):
            return (p, True)
    # As a last resort, try asking IDS namespace (if provided)
    if ids_host:
        path = ids_host.cmd("command -v simple_switch_CLI || true").strip()
        if path:
            return (path, False)
    return ("", False)


def cgroups_available() -> bool:
    """Best-effort check for mounted cgroup filesystem needed by CPULimitedHost."""
    try:
        with open("/proc/self/mountinfo", "r", encoding="utf-8") as f:
            data = f.read()
        return (" /sys/fs/cgroup " in data) and ((" - cgroup2 " in data) or (" - cgroup " in data))
    except Exception:
        return False


def main():
    parser = argparse.ArgumentParser(description="Mininet test topology with optional app server")
    parser.add_argument("--server", choices=["none", "basic", "advanced"], default="basic",
                        help="Run a Flask app on the App host")
    parser.add_argument("--port", type=int, default=80, help="Port for the app server")
    parser.add_argument("--app-cpu", type=float, default=1.0,
                        help="CPU fraction for App host when using CPULimitedHost (0.25 = 25% of one core)")
    parser.add_argument("--app-cpulimit", type=int, default=0,
                        help="Process CPU cap percent via cpulimit for App server (fallback for cgroupv2)")
    parser.add_argument("--auto-traffic", action="store_true",
                        help="Auto-start timing_validation/att.sh and get.py (disabled by default)")
    parser.add_argument("--use-p4", action="store_true",
                        help="Enable BMv2/P4 dataplane on inter nodes (disabled by default)")
    args = parser.parse_args()

    repo_root = os.fspath(ROOT_DIR)
    python_bin = ensure_host_deps(repo_root, args.server)
    info("*** Cleaning previous Mininet state\n")
    cleanup()

    use_cpu_limit = args.app_cpu < 1.0
    if use_cpu_limit and not cgroups_available():
        info("*** WARN: cgroups not mounted; disabling CPULimitedHost for App.\n")
        use_cpu_limit = False

    topo = TestTopo(app_cpu=args.app_cpu, enable_cpu_limit=use_cpu_limit)
    try:
        net = Mininet(topo=topo, controller=Controller, switch=OVSSwitch, waitConnected=True)
    except Exception as e:
        # Some environments report cgroup mount availability but still fail CPULimitedHost init.
        if use_cpu_limit and "cgroups not mounted" in str(e):
            info("*** WARN: CPULimitedHost init failed; retrying without CPU limits.\n")
            topo = TestTopo(app_cpu=1.0, enable_cpu_limit=False)
            net = Mininet(topo=topo, controller=Controller, switch=OVSSwitch, waitConnected=True)
        else:
            raise

    info("*** Start\n")
    net.start()
    setup_zeek(net, repo_root, python_bin)

    for i in range(num_nodes):
        hname = f"inter{i}"
        host = net.get(hname)
        ip_eth0 = get_forward_ip(i)
        ip_eth1 = f"192.168.0.{200 + i}/24"
        info(f"*** Set {hname}-eth0 -> {ip_eth0}, eth1 -> {ip_eth1}\n")
        host.setIP(ip_eth0, intf=f"{hname}-eth0")
        host.setIP(ip_eth1, intf=f"{hname}-eth1")
        # Important: inter hosts have addresses from the same /24 on both interfaces.
        # Pin gateway reachability and source address to eth1 to avoid ARP/interface ambiguity.
        src_eth1 = ip_eth1.split("/")[0]
        host.cmd(f"ip route replace 192.168.0.254/32 dev {hname}-eth1 src {src_eth1}")
        host.cmd(f"ip route replace 10.0.0.0/24 via 192.168.0.254 dev {hname}-eth1 src {src_eth1}")
        host.cmd(f"ip route replace default via 192.168.0.254 dev {hname}-eth1 src {src_eth1}")

    ids = net.get("IDS")
    app1 = net.get("App1")
    app2 = net.get("App2")
    attack = net.get("attack")

    ids.setIP("192.168.0.254/24", intf="IDS-eth0")
    ids.setIP("10.0.0.2/24", intf="IDS-eth1")
    ids.cmd("sysctl -w net.ipv4.ip_forward=1")

    attack.setIP("192.168.0.10/24", intf="attack-eth0")
    attack.cmd("ip route replace default via 192.168.0.11")
  
    app1.setIP("10.0.0.3/24", intf="App1-eth0")
    app1.cmd("ip route replace default via 10.0.0.2")
    app2.setIP("10.0.0.4/24", intf="App2-eth0")
    app2.cmd("ip route replace default via 10.0.0.2")

    start_app_server(net, repo_root, args.server, args.port, python_bin, "App1", app_cpulimit=args.app_cpulimit)
    start_app_server(net, repo_root, args.server, args.port, python_bin, "App2", app_cpulimit=args.app_cpulimit)
    wait_for_app_listen(app1, "App1", "10.0.0.3", args.port, timeout_sec=20)
    wait_for_app_listen(app2, "App2", "10.0.0.4", args.port, timeout_sec=20)

    app_ips = ["10.0.0.3", "10.0.0.4"]
    for i in range(num_nodes):
        hname = f"inter{i}"
        inter = net.get(hname)
        inter_ip_cidr = get_forward_ip(i)
        inter_ip = inter_ip_cidr.split("/")[0]
        app_ip = app_ips[i % len(app_ips)]
        inter.cmd("sysctl -w net.ipv4.ip_forward=1")
        inter.cmd("sysctl -w net.ipv4.conf.all.rp_filter=0")
        inter.cmd("sysctl -w net.ipv4.conf.default.rp_filter=0")
        inter.cmd("iptables -t nat -F PREROUTING || true")
        inter.cmd("iptables -t nat -F POSTROUTING || true")
        inter.cmd(f"iptables -t nat -A PREROUTING -d {inter_ip} -p tcp --dport 80 -j DNAT --to-destination {app_ip}:80")
        inter.cmd(f"iptables -t nat -A POSTROUTING -d {app_ip} -j SNAT --to-source {inter_ip}")
    

    if args.use_p4:
        p4_json = "/tmp/swap.json"
        cli_cmd, cli_is_python = find_bmv2_cli(net.get("IDS"))
        if not cli_cmd:
            info("*** BMv2 CLI not found; skipping P4 switch setup on inter nodes.\n")
        else:
            for i in range(num_nodes):
                node = net.get(f"inter{i}")

                intfs = [itf.name for itf in node.intfList() if itf.name.startswith(f"inter{i}-eth")]
                intfs.sort()
                if len(intfs) != 2:
                    info(f"*** WARN: {node.name} expected 2 interfaces, found {intfs}; skipping BMv2\n")
                    continue

                thrift_port = 9090 + i
                grpc_port = 50051 + i
                log_path = f"/tmp/p4_{node.name}.out"

                cmd = (
                    f"nohup simple_switch_grpc --log-console "
                    f"-i 1@{intfs[0]} -i 2@{intfs[1]} "
                    f"{p4_json} -- --thrift-port {thrift_port} --grpc-server-addr 0.0.0.0:{grpc_port} "
                    f"> {log_path} 2>&1 &"
                )
                info(f"*** Launching BMv2 on {node.name}: {cmd}\n")
                node.cmd(cmd)

                init_cmds = os.fspath(ROOT_DIR / f"images/p4switch/init_commands_{node.name}.txt")
                if node.cmd(f"test -f {init_cmds} && echo OK || true").strip() == "OK":
                    if cli_is_python:
                        load_cmd = f"python3 {cli_cmd} --thrift-port {thrift_port} < {init_cmds}"
                    else:
                        load_cmd = f"{cli_cmd} --thrift-port {thrift_port} < {init_cmds}"
                    info(f"*** Loading table entries for {node.name}\n")
                    node.cmd(load_cmd)
    else:
        info("*** P4 disabled; using Linux forwarding on inter nodes\n")

    attack = net.get("attack")
    if args.auto_traffic:
        attack.popen(["python3", "-m", "venv", "/tmp/attack_venv"]).wait()
        attack.popen([
            "/tmp/attack_venv/bin/pip",
            "install",
            "-r",
            os.fspath(ROOT_DIR / "requirements.txt"),
        ]).wait()

        inter_procs = []
        for i in TRAFFIC_INTERMEDIATE_IDS:
            inter = net.get(f"inter{i}")
            inter_log = open(f"/tmp/att_{i}.out", "w")
            p = inter.popen(
                ['bash', '-lc', f"exec bash {os.fspath(TIMING_VALIDATION_DIR / 'att.sh')}"] ,
                stdout=inter_log,
                stderr=subprocess.STDOUT,
            )
            inter_procs.append(p)

        get_log = open("/tmp/get.out", "w")
        attack_proc = attack.popen(
            [
                "/tmp/attack_venv/bin/python3",
                os.fspath(TIMING_VALIDATION_DIR / "get.py"),
                str(len(TRAFFIC_INTERMEDIATE_IDS)),
            ],
            stdout=get_log,
            stderr=subprocess.STDOUT,
        )
    else:
        info("*** Auto traffic disabled (you can start senders manually)\n")

   
    try:
        CLI(net)
        
    except Exception as e:
        info(f"*** CLI error: {e}\n")
    finally:
        info("*** Stopping network and cleaning up\n")
        net.stop()
        cleanup()

if __name__ == "__main__":
    setLogLevel("info")
    main()

