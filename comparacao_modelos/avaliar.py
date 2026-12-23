"""Acerto contra o gabarito, com as funcoes dos proprios scripts da PoC. python: venv-geradores"""
import csv, json, os, re, sys
from pathlib import Path
AQUI = Path(__file__).resolve().parent; PASTA = os.environ.get("RESULTADOS", "resultados"); PROJ = AQUI.parent
sys.path[:0] = [str(PROJ / "scripts"), str(PROJ / "scripts/geradores")]
import yaml, medir_acerto_leitura as L, medir_acerto_incidente as I, medir_acerto_relato as R
E = lambda n: json.loads((AQUI / "entrada" / n).read_text())
M = yaml.safe_load(open(PROJ / "canonico/modelo_canonico.yaml"))["dominios"]
COD = {s: t for t, v in M["tipo_evento"]["valores"].items() for s in (v.get("sinonimos") or [])}
SIN = {str(s).lower(): t for s, t in COD.items()} | {t.lower(): t for t in M["tipo_evento"]["valores"]}
RADIO = ["tordilho", "potro", "cavalo", "brasa", "bigorna", "martelo", "tambor"]
LUG = {l["LOCAL_NOME"] for l in csv.DictReader(x for x in open(PROJ / "canonico/seeds/gazetteer.csv") if not x.startswith("#"))}
FAT = list(csv.DictReader(open(L.VERDADE / "fatos.csv")))
GAB = {g["arquivo"].split("/")[-1]: g["valor"] for g in csv.DictReader(open(L.VERDADE / "gabarito.csv")) if g["fonte"] == "VOZ"}
def alvo(nome):
    f = L.normalizar(GAB[nome]); return f, next(s for s in COD if re.search(rf"\b{s}", f)), next(l for l in sorted(LUG, key=len, reverse=True) if L.normalizar(l) in f), next(p for p in L.PRIORIDADES if re.search(rf"\b{p}\b", f))
def texto(x): return x if isinstance(x, str) else ""
def voz(tr):  # {nome: transcricao}
    c = dict(n=0, erros=0, palavras=0, codinome=0, toponimo=0)
    for n, t in tr.items():
        f, cod, lug, _ = alvo(n); t = L.normalizar(t); e, p = L.erros_de_palavra(f, t)
        c["n"] += 1; c["erros"] += e; c["palavras"] += p; c["codinome"] += re.search(rf"\b{cod}", t) is not None; c["toponimo"] += L.normalizar(lug) in t
    c["wer"] = round(100 * c["erros"] / c["palavras"], 1) if c["palavras"] else None; return c
def ler_voz(resp, tr):  # {nome: dict}, transcricao lida; tipo como na Silver: codinome pelo dominio, senao procura (procurar_em) no campo texto devolvido pelo modelo
    c = dict(n=0, codinome=0, lugar=0, prioridade=0, tipo_certo=0, tipo_errado=0, tipo_nulo=0)
    for n, r in resp.items():
        _, cod, lug, pr = alvo(n); c["n"] += 1; k = texto(r.get("codinome"))
        c["codinome"] += k == cod; c["lugar"] += texto(r.get("referencia_local")).lower() == lug.lower(); c["prioridade"] += r.get("prioridade") == pr
        tipo = SIN.get(k.lower()) or next((SIN[p] for p in RADIO if re.search(rf"\b{p}s?\b", texto(r.get("texto")).lower())), None)
        c["tipo_certo" if tipo == COD[cod] else "tipo_errado" if tipo else "tipo_nulo"] += 1
    return c
def relato(resp):
    its = [(x["texto"], resp[x["id"]]) for x in E("relato.json") if x["id"] in resp]
    if len(its) < 300: return {"n": len(its)}
    fs = [f for f in FAT if "C2B_RELATO" in f["fontes"]]; par = R.parear(fs, its); g = lambda f, k: texto(its[par[f["fato_id"]]][1].get(k)).upper()
    rot = [r for i, (_, r) in enumerate(its) if i not in par.values()]
    return dict(n=300, fato_tipo=sum(g(f, "TIPO_COD") == f["tipo_cod"] for f in fs), fato_prio=sum(g(f, "PRIORIDADE_COD") == f["prioridade_cod"] for f in fs), n_fato=len(fs),
                rotina_tipo=sum(texto(r.get("TIPO_COD")).upper() == "POSICAO" for r in rot), rotina_prio=sum(texto(r.get("PRIORIDADE_COD")).upper() == "ROTINA" for r in rot), n_rotina=len(rot))
def incidente(resp):
    its = [{"registro": json.loads(x["registro"]), "t": texto(resp[x["id"]].get("TIPO_COD")).upper()} for x in E("incidente.json") if x["id"] in resp]
    if len(its) < 103: return {"n": len(its)}
    fs = [f for f in FAT if "C2B_INCIDENTE" in f["fontes"]]; par = I.parear(fs, its, I.siglas())
    return dict(n=103, fato_tipo=sum(its[par[f["fato_id"]]]["t"] == f["tipo_cod"] for f in fs), n_fato=len(fs))
def js(s):
    try: x = json.loads(s); return x if isinstance(x, dict) else {}
    except Exception: return {}
def tempo(ls): return dict(n=len(ls), total_s=round(sum(l["seg"] for l in ls), 1), media_s=round(sum(l["seg"] for l in ls) / len(ls), 2)) if ls else None
def principal():
    V, RE, IN, AU = E("voz.json"), E("relato.json"), E("incidente.json"), E("audios.json"); nome = {x["id"]: x["nome"] for x in V}; tr = {x["nome"]: x["texto"] for x in V}
    saida = {"PUBLICADO": dict(transcricao=voz({x["nome"]: x["publicado"] for x in AU}), voz=ler_voz({x["nome"]: js(x["publicado"]) for x in V}, tr), relato=relato({x["id"]: js(x["publicado"]) for x in RE}), incidente=incidente({x["id"]: js(x["publicado"]) for x in IN}))}
    pub = {x["id"]: x["publicado"] for x in V + RE + IN}; pubt = {x["nome"]: x["publicado"] for x in AU}
    for arq in sorted((AQUI / PASTA).glob("*.jsonl")):
        ls = [json.loads(l) for l in open(arq)]; d = {}
        mem = {k: max(l[k] for l in ls) for k in ("ram_mib", "vram_mib")} | {"ram_livre_min": min(l["ram_livre_min_mib"] for l in ls), "falhas": sum(l["status"] != "OK" for l in ls)}
        if arq.stem.startswith("voz_"):
            d = dict(transcricao=voz({l["nome"]: l["texto"] for l in ls}), tempo=tempo(ls), igual_publicado=sum(l["texto"] == pubt[l["nome"]] for l in ls))
        elif arq.stem.startswith("cadeia_"):
            t2 = {l["id"]: l for l in map(json.loads, open(AQUI / PASTA / (arq.stem.replace("cadeia_", "voz_") + ".jsonl")))}
            d = dict(voz=ler_voz({t2[l["id"]]["nome"]: js(l["saida"]) for l in ls}, {x["nome"]: x["texto"] for x in t2.values()}))
        else:
            por = {e: [l for l in ls if l["etapa"] == e] for e in ("voz-v2", "relato-v7", "incidente-v1")}; r = {e: {l["id"]: js(l["saida"]) for l in x} for e, x in por.items()}
            d = dict(voz=ler_voz({nome[i]: x for i, x in r["voz-v2"].items()}, tr), relato=relato(r["relato-v7"]), incidente=incidente(r["incidente-v1"]), tempo={e: tempo(x) for e, x in por.items()} | {"total": tempo(ls)}, igual_publicado=sum(js(l["saida"]) == js(pub[l["id"]]) for l in ls))
        saida[arq.stem] = d | {"mem": mem}
    (AQUI / ("avaliacao.json" if PASTA == "resultados" else f"avaliacao_{PASTA}.json")).write_text(json.dumps(saida, ensure_ascii=False, indent=1)); return saida
if __name__ == "__main__":
    for k, v in principal().items(): print(k); [print("   ", a, b) for a, b in v.items()]
