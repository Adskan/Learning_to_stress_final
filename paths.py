from __future__ import annotations

import os
from pathlib import Path

# Base repo path override. If empty, defaults to this file's parent directory.
REPO_ROOT_OVERRIDE = "/home/askansen12/test/Learning-to-stress"


def repo_root() -> Path:
    if REPO_ROOT_OVERRIDE:
        return Path(REPO_ROOT_OVERRIDE).expanduser().resolve()
    return Path(__file__).resolve().parent


REPO_ROOT = repo_root()

# Common path roots used across scripts.
BASELINES_DIR = REPO_ROOT / "baselines"
CHECKPOINTS_DIR = REPO_ROOT / "checkpoints"
LOGS_DIR = REPO_ROOT / "logs"

# External sender paths.
EXTERNAL_SENDER_DIR = REPO_ROOT / "external_sender"
HELLO_AGENT_DIR = REPO_ROOT  / "hello_agent"
HELLO_HISTORY_DIR = HELLO_AGENT_DIR / "hellos"
SINGLE_PING_SCRIPT = HELLO_AGENT_DIR / "single_ping.py"

# Throughput test paths.
THROUGHPUT_TEST_DIR = REPO_ROOT / "throughput_test"
TIMING_VALIDATION_DIR = REPO_ROOT / "timing_validation"

# Flask app paths.
FLASK_DIR = REPO_ROOT / "flask"
FLASK_BASIC_DIR = FLASK_DIR
FLASK_ADV_DIR = FLASK_DIR / "advanced_server"

# Repo-level virtual environment paths.
VENV_DIR = REPO_ROOT / ".venv"
VENV_PYTHON = VENV_DIR / "bin" / "python"
VENV_PIP = VENV_DIR / "bin" / "pip"

# Zeek logs (used by topo scripts).
ZEEK_LOG_DIR = REPO_ROOT / "logs" / "ids" / "zeek"
PCAP_LOG_DIR = REPO_ROOT / "logs" / "ids" / "pcap"

for directory in (
    BASELINES_DIR,
    CHECKPOINTS_DIR,
    LOGS_DIR,
    HELLO_AGENT_DIR,
    HELLO_HISTORY_DIR,
):
    os.makedirs(directory, exist_ok=True)
