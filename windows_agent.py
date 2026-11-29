"""MC Server Control v5 Windows Agent: outbound HTTPS metrics only."""
import os,time,logging
import requests,psutil
API_BASE=os.environ.get("MCSC_API_BASE","").rstrip("/")
AGENT_TOKEN=os.environ.get("MCSC_AGENT_TOKEN","")
INTERVAL=max(5,int(os.environ.get("MCSC_INTERVAL","60")))
PROCESS_HINT=os.environ.get("MCSC_PROCESS_HINT","java").lower()
DISK_PATH=os.environ.get("MCSC_DISK_PATH",os.getenv("SystemDrive","C:")+"\\")
logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(message)s")
if not API_BASE or not AGENT_TOKEN: raise SystemExit("Set MCSC_API_BASE and MCSC_AGENT_TOKEN.")
HEADERS={"Authorization":f"Bearer {AGENT_TOKEN}"}
def find_process():
    for p in psutil.process_iter(["pid","name","cmdline"]):
        try:
            n=(p.info.get("name") or "").lower(); cmd=" ".join(p.info.get("cmdline") or []).lower()
            if PROCESS_HINT in n or "minecraft" in cmd or "server.jar" in cmd: return p
        except (psutil.NoSuchProcess,psutil.AccessDenied): pass
    return None
def collect():
    proc=find_process()
    return {"cpu":round(psutil.cpu_percent(interval=.5),1),"ram":round(psutil.virtual_memory().percent,1),
    "disk":round(psutil.disk_usage(DISK_PATH).percent,1),"players":0,"online":proc is not None,
    "tps":None,"java_pid":proc.pid if proc else None}
def main():
    session=requests.Session()
    while True:
        try:
            d=collect(); r=session.post(f"{API_BASE}/api/agent/metrics",headers=HEADERS,json=d,timeout=10); r.raise_for_status()
            logging.info("Metrics sent; Java process: %s",d["online"])
        except Exception as e: logging.warning("Agent error: %s",type(e).__name__)
        time.sleep(INTERVAL)
if __name__=="__main__": main()
