"""Mesma chamada da DAG 2 (perguntar): /api/generate, format json, think false, temperatura 0, prompt registrado + item."""
import argparse, json, time, urllib.request
import psutil
from comum_teste import *

ap = argparse.ArgumentParser(); ap.add_argument("modelo"); ap.add_argument("disp", choices=["gpu", "cpu"])
ap.add_argument("--limite", type=int); ap.add_argument("--voz", help="arquivo de transcricoes alternativo (resultados/voz_*.jsonl)"); ap.add_argument("--saida")
a = ap.parse_args()
PORTA = "11501" if a.disp == "cpu" else "11500"; URL = "http://127.0.0.1:" + PORTA
OPCOES = {"format": "json", "think": False, "options": {"temperature": 0}}
def post(corpo):
    r = urllib.request.Request(URL + "/api/generate", data=json.dumps(corpo).encode(), headers={"Content-Type": "application/json"})
    return json.loads(urllib.request.urlopen(r, timeout=600).read())
def pids():
    return [f.pid for p in psutil.process_iter(["cmdline", "environ"]) if p.info["cmdline"] and p.info["cmdline"][-1:] == ["serve"] and PORTA in (p.info["environ"] or {}).get("OLLAMA_HOST", "") for f in p.children(recursive=True)]
saida = RES / f"{a.saida or 'llm_' + a.modelo.replace(':', '_') + '_' + a.disp}.jsonl"
t = time.perf_counter(); post({"model": a.modelo, "prompt": prompt("incidente-v1") + "\nINCIDENTE: teste\n", "stream": False, **OPCOES}); carga = time.perf_counter() - t
ps = json.loads(urllib.request.urlopen(URL + "/api/ps").read())["models"][0]
assert (ps["size_vram"] == 0) == (a.disp == "cpu"), ps
print("carga", round(carga, 1), "s | vram", ps["size_vram"], "de", ps["size"], "| contexto", ps.get("context_length"), flush=True)
mem = Memoria(pids); mem.start()
if a.voz: etapas = [("voz-v2", "TRANSCRICAO", [{"id": r["id"], "texto": r["texto"]} for r in map(json.loads, open(RES / a.voz))])]
else: etapas = [("voz-v2", "TRANSCRICAO", ler_json("voz.json")), ("relato-v7", "RELATO", ler_json("relato.json")), ("incidente-v1", "INCIDENTE", ler_json("incidente.json"))]
ja = feitos(saida)
for versao, rotulo, itens in etapas:
    base = prompt(versao)
    for it in itens[:a.limite]:
        if (versao, it["id"]) in ja: continue
        if psutil.virtual_memory().available < 900 * 2**20: print('PARADO: pouca memoria livre', flush=True); post({'model': a.modelo, 'keep_alive': 0}); raise SystemExit(3)
        t = time.perf_counter(); r = {}
        try:
            r = post({"model": a.modelo, "prompt": base + f"\n{rotulo}: {it['texto']}\n", "stream": False, **OPCOES})
            json.loads(r["response"]); status = "OK"
        except Exception as e: status = f"FALHA {type(e).__name__}: {e}"
        anexar(saida, {"etapa": versao, "id": it["id"], "saida": r.get("response"), "status": status, "seg": round(time.perf_counter() - t, 3),
                       "tok_prompt": r.get("prompt_eval_count"), "tok_saida": r.get("eval_count"), "carga_s": round(carga, 2), **mem.medida()})
print("FIM", a.modelo, a.disp, mem.medida(), flush=True)
