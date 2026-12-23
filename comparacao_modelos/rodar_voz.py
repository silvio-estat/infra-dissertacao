"""Mesma chamada da DAG 2 (extrair_voz): idioma pt, initial_prompt vocab-v1; int8 em CPU, float16 em GPU (aceleracao()).
Parakeet nao aceita vocabulario inicial; int8 em CPU, precisao cheia em GPU."""
import argparse, io, os, time
from comum_teste import *
ap = argparse.ArgumentParser(); ap.add_argument("modelo"); ap.add_argument("disp", choices=["gpu", "cpu"]); ap.add_argument("--limite", type=int)
a = ap.parse_args(); LAND = AQUI.parent / "dados_sinteticos/landing/perseu_2024/voz"; P = AQUI / "modelos/hf" / a.modelo
mem = Memoria(lambda: [os.getpid()]); mem.start(); t = time.perf_counter()
if a.modelo == "parakeet":
    import onnx_asr
    m = onnx_asr.load_model("nemo-parakeet-tdt-0.6b-v3", P, quantization="int8" if a.disp == "cpu" else None,
                            providers=["CPUExecutionProvider"] if a.disp == "cpu" else ["CUDAExecutionProvider"])
    ler = lambda c, p: m.recognize(str(p))
else:
    import faster_whisper
    m = faster_whisper.WhisperModel(str(P), device="cpu" if a.disp == "cpu" else "cuda", compute_type="int8" if a.disp == "cpu" else "float16")
    vocab = prompt("vocab-v1")
    def ler(c, p):
        tr, _ = m.transcribe(io.BytesIO(c), language="pt", initial_prompt=vocab)
        return " ".join(x.text.strip() for x in tr).strip()
_a = LAND / ler_json("audios.json")[0]["nome"]; ler(_a.read_bytes(), _a)  # aquecimento, fora do tempo por item
carga = time.perf_counter() - t; saida = RES / f"voz_{a.modelo}_{a.disp}.jsonl"; ja = feitos(saida)
for it in ler_json("audios.json")[:a.limite]:
    if ("vocab-v1", it["id"]) in ja: continue
    p = LAND / it["nome"]; c = p.read_bytes(); t = time.perf_counter()
    try: txt, status = ler(c, p), "OK"
    except Exception as e: txt, status = "", f"FALHA {type(e).__name__}: {e}"
    s = time.perf_counter() - t
    anexar(saida, {"etapa": "vocab-v1", "id": it["id"], "nome": it["nome"], "texto": txt, "status": status, "seg": round(s, 3), "carga_s": round(carga, 2), **mem.medida()})
print("FIM", a.modelo, a.disp, mem.medida(), flush=True)
