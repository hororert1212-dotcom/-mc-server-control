"""
MC Server Control Windows Agent — prototype.
Runs on the same Windows PC as the Minecraft server.
The agent makes outbound HTTPS requests; do NOT expose RCON to the internet.
"""
import json
import os
import time
import logging
import requests
import psutil

API_BASE = os.environ.get("MCSC_API_BASE", "").rstrip("/")
AGENT_TOKEN = os.environ.get("MCSC_AGENT_TOKEN", "")
INTERVAL = max(5, int(os.environ.get("MCSC_INTERVAL", "60")))
MINECRAFT_PROCESS_HINT = os.environ.get("MCSC_PROCESS_HINT", "java")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

if not API_BASE or not AGENT_TOKEN:
    raise SystemExit("Set MCSC_API_BASE and MCSC_AGENT_TOKEN environment variables.")

HEADERS = {"Authorization": f"Bearer {AGENT_TOKEN}"}

def find_java_process():
    for proc in psutil.process_iter(["name", "cmdline"]):
        try:
            name = (proc.info.get("name") or "").lower()
            cmd = " ".join(proc.info.get("cmdline") or []).lower()
            if MINECRAFT_PROCESS_HINT.lower() in name or "minecraft" in cmd or "server.jar" in cmd:
                return proc
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    return None

def collect_metrics():
    cpu = psutil.cpu_percent(interval=0.5)
    vm = psutil.virtual_memory()
    disk = psutil.disk_usage(os.getenv("SystemDrive", "C:\\")).percent
    proc = find_java_process()
    return {
        "cpu": round(cpu, 1),
        "ram": round(vm.percent, 1),
        "disk": round(disk, 1),
        "players": 0,
        "online": proc is not None,
        "tps": None
    }

def main():
    session = requests.Session()
    while True:
        try:
            metrics = collect_metrics()
            response = session.post(
                f"{API_BASE}/api/agent/metrics",
                headers=HEADERS, json=metrics, timeout=10
            )
            response.raise_for_status()
            poll = session.get(f"{API_BASE}/api/agent/poll", headers=HEADERS, timeout=10)
            poll.raise_for_status()
            command_data = poll.json()
            # Command execution is intentionally disabled in this prototype.
            # A later release will add local RCON with explicit owner configuration.
            if command_data.get("command"):
                session.post(
                    f"{API_BASE}/api/agent/command-result",
                    headers=HEADERS,
                    json={"id": command_data["id"], "result": "Command execution is disabled in this agent build."},
                    timeout=10
                )
            logging.info("Metrics sent; Minecraft process: %s", metrics["online"])
        except Exception as exc:
            logging.warning("Agent connection error: %s", exc)
        time.sleep(INTERVAL)

if __name__ == "__main__":
    main()
