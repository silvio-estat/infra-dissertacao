import json, os, subprocess, threading, time
from pathlib import Path
import psutil
AQUI = Path(__file__).resolve().parent
ENT, RES = AQUI / "entrada", AQUI / os.environ.get("RESULTADOS", "resultados")
def ler_json(n): return json.loads((ENT / n).read_text(encoding="utf-8"))
def prompt(v): return next(a["prompt_txt"] for a in ler_json("ajustes.json") if a["prompt_versao_cod"] == v)
def feitos(arq): return {(r["etapa"], r["id"]) for r in map(json.loads, open(arq, encoding="utf-8"))} if arq.exists() else set()
def anexar(arq, linha):
    with open(arq, "a", encoding="utf-8") as f:
        f.write(json.dumps(linha, ensure_ascii=False) + "\n"); f.flush(); os.fsync(f.fileno())
class Memoria(threading.Thread):
    """Pico de RAM (RSS) e de memoria de video dos processos do modelo, a cada 0,5 s."""
    def __init__(self, pids):
        super().__init__(daemon=True); self.pids, self.ram, self.vram, self.livre_min = pids, 0, 0, 1e9
    def run(self):
        while True:
            try:
                ps = self.pids(); ram = 0
                for p in ps:
                    try: ram += psutil.Process(p).memory_info().rss
                    except psutil.Error: pass
                self.ram = max(self.ram, ram / 2**20); self.livre_min = min(self.livre_min, psutil.virtual_memory().available / 2**20)
                s = subprocess.run(["nvidia-smi", "--query-compute-apps=pid,used_memory", "--format=csv,noheader,nounits"], capture_output=True, text=True).stdout
                self.vram = max(self.vram, sum(int(l.split(",")[1]) for l in s.splitlines() if l.strip() and int(l.split(",")[0]) in ps))
            except Exception as e: print("memoria:", e)
            time.sleep(0.5)
    def medida(self): return {"ram_mib": round(self.ram), "vram_mib": self.vram, "ram_livre_min_mib": round(self.livre_min)}
