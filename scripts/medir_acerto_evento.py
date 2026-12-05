#!/usr/bin/env python3
"""
medir_acerto_evento.py — acerto ponta a ponta da silver.EVENTO contra o que o gerador plantou.

Os outros medir_acerto_* olham um elo (o modelo de linguagem, o transcritor, o
Docling). Este olha o PRODUTO: a linha que ficou na EVENTO, campo a campo, contra
o valor que o gerador escreveu. So le (Trino, landing/ local, verdade/); nao grava.

De onde vem a verdade, por fonte
  C2_A posicao e mcc   o proprio JSON em landing/ (o gerador escreve o valor certo;
                       os defeitos sao de transporte). Tipo esperado do mcc: OBSTACULO
                       se a especie e de obstaculo, MCC nas demais.
  C2_B relato          o JSON (relator, data, localizacao em GMS). Tipo/prioridade
                       esperados: os do fato, nos 5 do defeito fato_no_canal_errado;
                       POSICAO/ROTINA nos 295 de rotina (o gerador so escreve texto de
                       curso normal, e o dominio define POSICAO como 'nada de novo
                       aconteceu'). Este rotulo e DECLARADO aqui, nao vem do gerador.
  C2_B incidente       o JSON (c_op, data_hora, prioridade, localizacao_informada).
                       A coordenada certa e a DIGITADA (a do gerador); o EXIF e
                       sorteado a ate 50 m dela, e os defeitos sem_exif e
                       exif_divergente desviam de proposito. Tipo: o do fato nos 36
                       do cenario; nos de fundo so onde o texto nao deixa duvida
                       (pneu furado, mal-estar, radio com falha = INCIDENTE).
  RELPER               verdade/relper_unidades.json: a unidade de cada linha de cada
                       arquivo (a celula 'Fracao' e digitada a mao, em grafias varias).
  FOGOS                verdade/fogos_informes.json: hora e lugar de cada informe da
                       1a parte, na ordem das linhas do PDF.
                       Os dois sao gravados pelo gerador desde 05/12/2026. O corpus de
                       01/12 e anterior: para ele, os dois foram obtidos gerando de novo
                       C2_A, C2_B, RELPER e FOGOS com a semente 2024 numa pasta a parte
                       (os 775 JSON, fatos.csv, defeitos.csv e relper_pdf_valores.json
                       sairam identicos, byte a byte, aos do corpus).
  VOZ                  verdade/gabarito.csv (a frase exata sintetizada) + o sidecar:
                       tipo pelo codinome, lugar pelo nome dito (-> gazetteer),
                       prioridade pela palavra-codigo final.

Como cada linha da EVENTO acha o seu registro plantado
  C2_A, C2_B: REGISTRO_ORIGEM_COD = id do JSON. RELPER: arquivo (ARQUIVO_IDT) +
  unidade da linha. FOGOS: arquivo + o informe mais proximo em hora e lugar
  (pareamento guloso; incerto so se dois informes do mesmo PDF fossem quase
  iguais). VOZ: arquivo .wav (ARQUIVO_IDT) -> frase do gabarito.

Como cada FATO (fatos.csv) acha os seus registros
  VOZ: codinome + lugar + prioridade ditos e transmissao 0-6 min apos o fato.
  C2B_INCIDENTE: descricao + c_op + 2-30 min (como medir_acerto_incidente.py).
  C2B_RELATO: o arquivo apontado pelo defeito fato_no_canal_errado.
  C2A_MCC: id = id_det('C2A','MCC',fato_id), como o gerador o calcula.
  FOGOS: o informe interceptado com a mesma hora e coordenada do fato.
  Cada par precisa ser unico; senao o script para.

Tolerancias declaradas
  hora: igual ao segundo (FOGOS: ao minuto, porque o grupo data-hora nao tem segundo).
  lugar: C2_A <= 1 m; relato <= 5 m (GMS com decimo de segundo); FOGOS <= 15 m
  (forma decametrica); incidente <= 100 m (EXIF a ate 50 m da digitada); VOZ: o
  ponto do gazetteer do lugar DITO (exato).

    ./venv-geradores/bin/python scripts/medir_acerto_evento.py
    ./venv-geradores/bin/python scripts/medir_acerto_evento.py --exemplos 5 --verdade /outra/verdade
Precisa do venv dos geradores (comum.id_det) e da stack no ar (dlh_trino).
"""
import argparse
import csv
import json
import math
import re
import subprocess
import sys
import unicodedata
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
FUSO = timezone(timedelta(hours=-3))
PRIO_ORIGEM = {"Alta": "URGENTE", "Critica": "URGENTE", "Media": "PRIORITARIO", "Moderada": "PRIORITARIO",
               "Baixa": "ROTINA", "Normal": "ROTINA"}
ESPECIES_OBSTACULO = {"campo de minas", "cratera", "barreira", "fosso anticarro"}
FUNDO_INCIDENTE = {"Vtr com pneu furado no eixo": "INCIDENTE", "Militar com mal-estar, atendido no local": "INCIDENTE",
                   "Radio da fracao com falha intermitente": "INCIDENTE"}
CODINOME = {"cavalo": "AVISTAMENTO_INIMIGO", "potro": "AVISTAMENTO", "brasa": "INCIDENTE", "bigorna": "OBSTACULO",
            "martelo": "MISSAO_TIRO", "tambor": "BOMBARDEIO_INIMIGO", "tordilho": "POSICAO"}
CODINOME_PRIO = {"relampago": "URGENTE", "chuva": "PRIORITARIO", "orvalho": "ROTINA"}


# ----------------------------------------------------------------------------- utilidades
def trino(sql):
    r = subprocess.run(["docker", "exec", "dlh_trino", "trino", "--server", "localhost:8090",
                        "--output-format", "JSON", "--execute", sql], capture_output=True, text=True)
    if r.returncode != 0:
        raise SystemExit(f"Trino recusou a consulta:\n{r.stderr[-500:]}")
    return [json.loads(l) for l in r.stdout.splitlines() if l.startswith("{")]


def seed(nome):
    with open(RAIZ / "canonico" / "seeds" / nome, encoding="utf-8") as fh:
        return list(csv.DictReader(l for l in fh if not l.startswith("#")))


def sem_acento(t):
    return unicodedata.normalize("NFKD", t).encode("ascii", "ignore").decode().lower()


def dist_m(a, b):
    (la1, lo1), (la2, lo2) = a, b
    p = math.pi / 180
    h = math.sin((la2 - la1) * p / 2) ** 2 + math.cos(la1 * p) * math.cos(la2 * p) * math.sin((lo2 - lo1) * p / 2) ** 2
    return 2 * 6371000 * math.asin(math.sqrt(h))


def coords_wkt(wkt):
    """Todos os pares (lat, lon) de um WKT, na ordem."""
    if not wkt:
        return []
    nums = [float(x) for x in re.findall(r"-?\d+\.?\d*", wkt)]
    return [(nums[i + 1], nums[i]) for i in range(0, len(nums) - 1, 2)]


def coords_geojson(g):
    def achatar(c):
        if isinstance(c[0], (int, float)):
            return [(c[1], c[0])]
        return [p for x in c for p in achatar(x)]
    return achatar(g["coordinates"])


def ponto_dms(txt):
    m = re.findall(r"(\d+)° (\d+)' ([\d.]+)\" ([NSEW])", txt or "")
    if len(m) != 2:
        return None
    v = [(int(g) + int(mi) / 60 + float(s) / 3600) * (-1 if h in "SW" else 1) for g, mi, s, h in m]
    return (v[0], v[1])


def ts(txt):
    """'2024-11-29 09:15:26.000000 UTC' (Trino) ou ISO -> datetime UTC."""
    if not txt:
        return None
    txt = txt.replace(" UTC", "+00:00").replace("Z", "+00:00")
    return datetime.fromisoformat(txt).astimezone(timezone.utc)


def br(txt):
    return datetime.strptime(txt, "%d/%m/%Y %H:%M:%S").replace(tzinfo=FUSO).astimezone(timezone.utc)


def pct(a, n):
    return f"{a}/{n} ({100 * a / n:.1f}%)" if n else "0/0"


# ----------------------------------------------------------------------------- leitura
def ler_evento():
    return trino("""
        SELECT e.evento_idt, e.sistema_origem_cod sis, e.modalidade_origem_cod moda, e.registro_origem_cod reg,
               e.tipo_cod tipo, e.ocorrencia_data oco, e.unidade_reportante_cod un, e.geometria_wkt geo,
               e.precisao_metro prec, e.prioridade_cod prio, e.operacao_cod op,
               CASE WHEN e.sistema_origem_cod = 'VOZ' THEN e.relato_txt END txt,
               regexp_extract(a.arquivo_uri_txt, '[^/]+$') arq, r.origem_uri_txt orig
        FROM iceberg.silver.evento e
        LEFT JOIN iceberg.bronze.arquivo a ON a.arquivo_idt = e.arquivo_idt
        LEFT JOIN iceberg.bronze.recepcao_bruta r ON r.recepcao_idt = e.recepcao_idt""")


class Conta:
    """Acertos por (fonte, campo), com exemplos de erro."""
    def __init__(self):
        self.c = defaultdict(Counter)
        self.ex = defaultdict(list)

    def __call__(self, fonte, campo, ok, exemplo=None, planejado=False):
        if ok is None:
            return
        k = (fonte, campo)
        self.c[k]["n"] += 1
        self.c[k]["ok"] += bool(ok)
        if not ok:
            self.c[k]["planejado" if planejado else "real"] += 1
            if exemplo:
                self.ex[k].append(("[plantado] " if planejado else "") + exemplo)


# ----------------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description="Acerto ponta a ponta da silver.EVENTO")
    ap.add_argument("--dados", type=Path, default=RAIZ / "dados_sinteticos")
    ap.add_argument("--verdade", type=Path, help="pasta do gabarito (padrao: <dados>/verdade)")
    ap.add_argument("--exemplos", type=int, default=3)
    args = ap.parse_args()
    dados = args.dados.resolve()
    land = dados / "landing" / "perseu_2024"
    verdade_dir = (args.verdade or dados / "verdade").resolve()
    for nome in ("relper_unidades.json", "fogos_informes.json"):
        if not (verdade_dir / nome).exists():
            raise SystemExit(f"falta {verdade_dir / nome}: o gerador grava desde 05/12/2026")

    unidades = seed("unidades.csv")
    cod = {u["UNIDADE_SIGLA"]: u["UNIDADE_COD"] for u in unidades}
    sigla = {v: k for k, v in cod.items()}
    gaz = {g["LOCAL_NOME"]: coords_wkt(g["GEOMETRIA_WKT"])[0] for g in seed("gazetteer.csv")}
    fatos = list(csv.DictReader(open(verdade_dir / "fatos.csv", encoding="utf-8")))
    defeitos = list(csv.DictReader(open(verdade_dir / "defeitos.csv", encoding="utf-8")))
    gabarito = list(csv.DictReader(open(verdade_dir / "gabarito.csv", encoding="utf-8")))
    relper_v = json.loads((verdade_dir / "relper_unidades.json").read_text(encoding="utf-8"))
    fogos_v = {int(re.search(r"relatorio_bombardeio_(\d+)", nome).group(1)): informes for nome, informes in
               json.loads((verdade_dir / "fogos_informes.json").read_text(encoding="utf-8")).items()}
    sys.path.insert(0, str(RAIZ / "scripts" / "geradores"))
    from comum import id_det

    defeito_arq = defaultdict(set)
    for d in defeitos:
        defeito_arq[Path(d["arquivo"]).name].add(d["tipo"])
    canal_errado = {Path(d["arquivo"]).name: re.search(r"F\d+", d["descricao"]).group()
                    for d in defeitos if d["tipo"] == "fato_no_canal_errado"}
    fato = {f["fato_id"]: f for f in fatos}

    ev = ler_evento()
    por_fonte = defaultdict(list)
    for e in ev:
        por_fonte[(e["sis"], "IMAGEM" if e["moda"] == "IMAGEM" else e["moda"])].append(e)

    conta = Conta()
    cobertura = {}          # fonte -> (plantados, casados, faltando[], sobrando[])
    linha_do_registro = {}  # (fonte, chave do registro plantado) -> linha da EVENTO

    def casar(fonte, verdade: dict, linhas, chave):
        """verdade: {chave: registro}. Devolve pares e anota cobertura."""
        idx = defaultdict(list)
        for e in linhas:
            idx[chave(e)].append(e)
        pares, faltam = [], []
        for k, v in verdade.items():
            if idx.get(k):
                pares.append((v, idx[k][0]))
                linha_do_registro[(fonte, k)] = idx[k][0]
            else:
                faltam.append(k)
        sobram = [e for k, es in idx.items() for e in (es if k not in verdade else es[1:])]
        cobertura[fonte] = (len(verdade), len(pares), faltam, sobram)
        return pares

    # ---- C2_A posicao
    verd = {}
    for q in sorted((land / "c2a" / "posicao").glob("*.json")):
        try:
            for r in json.loads(q.read_text()):
                verd[r["id"]] = r
        except json.JSONDecodeError:
            pass                                    # lote_truncado: o lote inteiro chegou com outro nome
    for v, e in casar("C2_A posicao", verd, [e for e in por_fonte[("C2_A", "JSON")] if e["tipo"] == "POSICAO"],
                      lambda e: e["reg"]):
        f = "C2_A posicao"
        conta(f, "tipo", e["tipo"] == "POSICAO")
        conta(f, "hora", ts(e["oco"]) == ts(v["hora"]))
        conta(f, "unidade", e["un"] == cod.get(v["fracao"]), f"{v['fracao']} -> {e['un']}")
        g = coords_wkt(e["geo"])
        conta(f, "lugar", bool(g) and dist_m(g[0], coords_geojson(v["coordenadas"])[0]) <= 1)
        conta(f, "precisao", e["prec"] is not None and abs(e["prec"] - v["precisao_m"]) < 1e-6)

    # ---- C2_A mcc
    verd = {}
    for q in sorted((land / "c2a" / "mcc").glob("*.json")):
        for r in json.loads(q.read_text()):
            verd[r["id"]] = r
    for v, e in casar("C2_A mcc", verd, [e for e in por_fonte[("C2_A", "JSON")] if e["tipo"] != "POSICAO"],
                      lambda e: e["reg"]):
        f = "C2_A mcc"
        esperado = "OBSTACULO" if v["especie"] in ESPECIES_OBSTACULO else "MCC"
        conta(f, "tipo", e["tipo"] == esperado, f"{v['especie']} -> {e['tipo']}")
        conta(f, "hora", ts(e["oco"]) == ts(v["hora"]))
        conta(f, "unidade", e["un"] == cod.get(v["fracao"]), f"{v['fracao']} -> {e['un']}")
        a, b = coords_wkt(e["geo"]), coords_geojson(v["geometria"])
        conta(f, "lugar", len(a) == len(b) and all(dist_m(x, y) <= 1 for x, y in zip(a, b)))

    # ---- C2_B relato
    verd = {}
    for q in sorted((land / "c2b" / "relato").glob("*.json")):
        r = json.loads(q.read_text())
        r["_arq"] = q.name
        verd[str(r["id"])] = r
    for v, e in casar("C2_B relato", verd, por_fonte[("C2_B", "TEXTO")], lambda e: e["reg"]):
        f = "C2_B relato"
        fid = canal_errado.get(v["_arq"])
        tipo_esp = fato[fid]["tipo_cod"] if fid else "POSICAO"
        prio_esp = fato[fid]["prioridade_cod"] if fid else "ROTINA"
        rotulo = f"{fid or 'rotina'} {v['id']}: '{v['situacao'][:70]}'"
        conta(f + (" (fato)" if fid else " (rotina)"), "tipo", e["tipo"] == tipo_esp, f"{rotulo} esperado {tipo_esp} -> {e['tipo']}")
        conta(f + (" (fato)" if fid else " (rotina)"), "prioridade", e["prio"] == prio_esp, f"{rotulo} esperado {prio_esp} -> {e['prio']}")
        conta(f, "hora", ts(e["oco"]) == br(v["data"]))
        sig = max((s for s in cod if f" {s} - " in v["relator"]), key=len)
        conta(f, "unidade", e["un"] == cod[sig], f"'{v['relator']}' -> {e['un']} (certo {cod[sig]})")
        p = ponto_dms(v["localizacao"])
        g = coords_wkt(e["geo"])
        conta(f, "lugar", (not g) if p is None else bool(g) and dist_m(g[0], p) <= 5)

    # ---- C2_B incidente
    verd = {}
    for q in sorted((land / "c2b" / "incidente").glob("*.json")):
        r = json.loads(q.read_text())
        verd[r["id"]] = r
    fato_inc = {}
    for fa in fatos:
        if "C2B_INCIDENTE" not in fa["fontes"]:
            continue
        h = ts(fa["hora"])
        ach = [k for k, r in verd.items() if r["descricao"] == fa["descricao"] and r["c_op"] == sigla[fa["unidade_cod"]]
               and timedelta(minutes=2) <= br(r["data_hora"]) - h <= timedelta(minutes=30)]
        if len(ach) != 1:
            raise SystemExit(f"{fa['fato_id']}: {len(ach)} incidentes casam")
        fato_inc[ach[0]] = fa["fato_id"]
    for v, e in casar("C2_B incidente", verd, por_fonte[("C2_B", "IMAGEM")], lambda e: e["reg"]):
        f = "C2_B incidente"
        fid = fato_inc.get(v["id"])
        tipo_esp = fato[fid]["tipo_cod"] if fid else FUNDO_INCIDENTE.get(v["descricao"])
        if tipo_esp:
            conta(f + (" (fato)" if fid else " (fundo, sem duvida)"), "tipo", e["tipo"] == tipo_esp,
                  f"{fid or v['id']}: '{v['descricao']}' esperado {tipo_esp} -> {e['tipo']}")
        conta(f, "prioridade", e["prio"] == PRIO_ORIGEM[v["prioridade"]], f"{v['prioridade']} -> {e['prio']}")
        conta(f, "hora", ts(e["oco"]) == br(v["data_hora"]))
        conta(f, "unidade", e["un"] == cod.get(v["c_op"]), f"{v['c_op']} -> {e['un']}")
        jpg = v["foto"]
        dfs = defeito_arq.get(jpg, set())
        p, g = ponto_dms(v["localizacao_informada"]), coords_wkt(e["geo"])
        d = dist_m(g[0], p) if g else None
        txt = f"{v['id']} ({','.join(sorted(dfs)) or 'sem defeito'}): " + (f"{d:,.0f} m da digitada" if g else "sem coordenada")
        if "sem_exif" in dfs or ("foto_reenviada" in dfs and not g):
            conta(f, "lugar", bool(g) and d <= 100, txt, planejado=True)
        elif "exif_divergente" in dfs:
            conta(f, "lugar", d is not None and d <= 100, txt, planejado=True)
        else:
            conta(f, "lugar", d is not None and d <= 100, txt)

    # ---- RELPER
    sidecar = {}
    for q in list((land / "relper").glob("*.json")) + list((dados / "landing" / "perseu_2023" / "relper").glob("*.json")):
        sidecar[q.stem] = json.loads(q.read_text())
    linhas_relper = por_fonte[("RELPER", "PLANILHA")] + por_fonte[("RELPER", "PDF")]
    verd = {}
    for nome, uns in relper_v.items():
        for u in uns:
            verd[(nome, u)] = {"nome": nome, "un": u}
    ambig = {(d["arquivo"].split()[0], d["arquivo"].split()[1], d["arquivo"].split()[2], d["arquivo"].split()[3])
             for d in defeitos if d["tipo"] == "grafia_ambigua"}
    gemeos = {Path(g["arquivo"]).name for g in gabarito if g["chave"] == "planilha_equivalente"}
    pares = casar("RELPER", verd, linhas_relper, lambda e: (e["arq"], e["un"]))
    for v, e in pares:
        f = "RELPER " + ("pdf" if v["nome"].endswith(".pdf") else "xlsx")
        conta(f, "tipo", e["tipo"] == "SITUACAO_UNIDADE")
        conta(f, "hora", ts(e["oco"]) == ts(sidecar[Path(v["nome"]).stem]["data_hora"]))
    # linhas plantadas sem linha na EVENTO: por que
    falta_rel = Counter()
    exemplos_rel = []
    for k in cobertura["RELPER"][2]:
        nome, u = k
        om, dia, turno = nome.split("_")[1].upper(), nome.split("_")[2], nome.split("_")[3].split(".")[0].upper()
        if nome in gemeos:
            falta_rel["gemeo digitalizado (mesmos numeros da planilha; nao gera linha nova)"] += 1
        elif (om, dia, turno, u) in ambig:
            falta_rel["grafia_ambigua plantada"] += 1
        else:
            falta_rel["perda nao planejada"] += 1
            sob = [e["un"] for e in cobertura["RELPER"][3] if e["arq"] == nome]
            exemplos_rel.append(f"{nome} {u}; linhas sem dono no mesmo arquivo: {sob}")

    # ---- FOGOS
    linhas_f = defaultdict(list)
    for e in por_fonte[("FOGOS", "PDF")]:
        linhas_f[int(re.search(r"relatorio_bombardeio_(\d+)", e["arq"]).group(1))].append(e)
    verd, pares_f, sob_f = {}, [], []
    for nr, informes in fogos_v.items():
        livres = list(linhas_f.get(nr, []))
        for i, inf in enumerate(informes):
            verd[(nr, i)] = inf
        cand = []
        for i, inf in enumerate(informes):
            for e in livres:
                g = coords_wkt(e["geo"])
                dt = abs((ts(e["oco"]) - ts(inf["hora"])).total_seconds()) / 60 if e["oco"] else 1e4
                dd = dist_m(g[0], (inf["lat"], inf["lon"])) / 1000 if g else 1e4
                cand.append((min(dt, 1e4) + min(dd, 1e4), i, id(e), e))
        usados_i, usados_e = set(), set()
        for custo, i, ie, e in sorted(cand, key=lambda x: x[0]):
            if i in usados_i or ie in usados_e or custo >= 2e4:
                continue
            usados_i.add(i); usados_e.add(ie)
            pares_f.append((informes[i], e, (nr, i)))
            linha_do_registro[("FOGOS", (nr, i))] = e
        sob_f += [e for e in livres if id(e) not in usados_e]
    cobertura["FOGOS"] = (len(verd), len(pares_f), [k for k in verd if ("FOGOS", k) not in linha_do_registro], sob_f)
    for v, e, k in pares_f:
        f = "FOGOS"
        conta(f, "tipo", e["tipo"] == "BOMBARDEIO_INIMIGO")
        h = ts(v["hora"]).replace(second=0)
        conta(f, "hora", e["oco"] is not None and ts(e["oco"]) == h, f"RB {k[0]} informe {k[1] + 1}: certo {h:%d/%m %H:%MZ}, "
              f"EVENTO {e['oco'] or 'vazio'}")
        conta(f, "unidade", e["un"] == "GAC51", f"-> {e['un']}")
        g = coords_wkt(e["geo"])
        d = dist_m(g[0], (v["lat"], v["lon"])) if g else None
        conta(f, "lugar", d is not None and d <= 15, f"RB {k[0]} informe {k[1] + 1}: " + (f"{d:,.0f} m" if g else "sem coordenada"))

    # ---- VOZ
    texto = {Path(g["arquivo"]).name: g["valor"] for g in gabarito if g["fonte"] == "VOZ"}
    verd = {}
    for wav, frase in texto.items():
        s = sem_acento(frase).replace("quilometro", "km").replace("pau terra", "pau-terra")
        tipo = next((t for c, t in CODINOME.items() if re.search(rf"\b{c}s?\b", s)), None)
        prio = next((p for c, p in CODINOME_PRIO.items() if re.search(rf"\b{c}\b", s)), None)
        lugar = max((n for n in gaz if sem_acento(n) in s), key=len, default=None)
        sc = json.loads((land / "voz" / wav.replace(".wav", ".json")).read_text())
        verd[wav] = {"frase": frase, "tipo": tipo, "prio": prio, "lugar": lugar, "hora": sc["hora_transmissao"],
                     "un": cod[sc["estacao"]]}
    # RELATO_TXT deveria ser a saida do transcritor (receita: texto -> RELATO_TXT, direto)
    transcricao = {r["arq"]: r["tx"] for r in trino("""
        SELECT regexp_extract(a.arquivo_uri_txt, '[^/]+$') arq, json_extract_scalar(x.saida_txt, '$.texto') tx
        FROM (SELECT *, row_number() OVER (PARTITION BY arquivo_idt ORDER BY execucao_data DESC) o
              FROM iceberg.bronze.extracao WHERE prompt_versao_cod LIKE 'vocab%') x
        JOIN iceberg.bronze.arquivo a ON a.arquivo_idt = x.arquivo_idt WHERE x.o = 1""")}
    for v, e in casar("VOZ", verd, por_fonte[("VOZ", "AUDIO")], lambda e: e["arq"]):
        f = "VOZ " + ("(fato)" if v["tipo"] != "POSICAO" else "(rotina)")
        conta("VOZ", "texto=transcricao", e["txt"] == transcricao.get(e["arq"]),
              f"{e['arq']}: transcricao '{transcricao.get(e['arq'])}' -> EVENTO '{e['txt']}'")
        conta(f, "tipo", e["tipo"] == v["tipo"], f"'{v['frase'][34:110]}' esperado {v['tipo']} -> {e['tipo']}")
        conta(f, "prioridade", e["prio"] == v["prio"], f"'{v['frase'][34:110]}' esperado {v['prio']} -> {e['prio']}")
        conta(f, "hora", ts(e["oco"]) == ts(v["hora"]))
        conta(f, "unidade", e["un"] == v["un"])
        g = coords_wkt(e["geo"])
        conta(f, "lugar", bool(g) and dist_m(g[0], gaz[v["lugar"]]) <= 1,
              f"'{v['frase'][34:110]}' disse {v['lugar']} -> " + (f"{dist_m(g[0], gaz[v['lugar']]):,.0f} m" if g else "sem coordenada"))

    # ---- os 60 fatos, fonte por fonte
    fato_reg = {}
    for fa in fatos:
        h = ts(fa["hora"])
        for fonte in fa["fontes"].split("|"):
            if fonte == "VOZ":
                ach = [w for w, v in verd.items() if v["tipo"] == fa["tipo_cod"] and v["lugar"] == fa["local_nome"]
                       and v["prio"] == fa["prioridade_cod"] and timedelta(0) <= ts(v["hora"]) - h <= timedelta(minutes=6)]
                chave = ("VOZ", ach[0]) if len(ach) == 1 else None
            elif fonte == "C2B_INCIDENTE":
                ach = [k for k, x in fato_inc.items() if x == fa["fato_id"]]
                chave = ("C2_B incidente", ach[0])
            elif fonte == "C2B_RELATO":
                ach = [a for a, x in canal_errado.items() if x == fa["fato_id"]]
                chave = ("C2_B relato", str(json.loads((land / "c2b" / "relato" / ach[0]).read_text())["id"]))
            elif fonte == "C2A_MCC":
                ach = [id_det("C2A", "MCC", fa["fato_id"])]
                chave = ("C2_A mcc", ach[0])
            elif fonte == "FOGOS":
                ach = [k for k, inf in ((k, fogos_v[k[0]][k[1]]) for k in ((nr, i) for nr in fogos_v for i in range(len(fogos_v[nr]))))
                       if inf["hora"] == fa["hora"] and abs(inf["lat"] - float(fa["lat"])) < 1e-5]
                chave = ("FOGOS", ach[0]) if len(ach) == 1 else None
            if len(ach) != 1:
                raise SystemExit(f"{fa['fato_id']} {fonte}: {len(ach)} registros casam")
            fato_reg[(fa["fato_id"], fonte)] = chave

    print("=" * 100)
    print(f"ACERTO PONTA A PONTA DA silver.EVENTO — landing {dados}, gabarito {verdade_dir}")
    print(f"{len(ev)} linhas na EVENTO")
    print("=" * 100)
    print("\n1. COBERTURA — registro plantado -> linha na EVENTO")
    print(f"  {'fonte':16s} {'plantados':>9s} {'com linha':>10s} {'sem linha':>9s} {'linhas sem registro plantado':>29s}")
    for fonte, (n, ok, faltam, sobram) in cobertura.items():
        print(f"  {fonte:16s} {n:9d} {ok:10d} {len(faltam):9d} {len(sobram):29d}")
    tot = [sum(x[i] if isinstance(x[i], int) else len(x[i]) for x in cobertura.values()) for i in range(4)]
    print(f"  {'TOTAL':16s} {tot[0]:9d} {tot[1]:10d} {tot[2]:9d} {tot[3]:29d}")
    contadas = sum(x[1] + len(x[3]) for x in cobertura.values())
    print(f"  (linhas da EVENTO contadas acima: {contadas} de {len(ev)})")
    if falta_rel:
        print("  RELPER sem linha, por motivo:", dict(falta_rel))
        for x in exemplos_rel[:args.exemplos]:
            print("    ", x)
    for fonte, (n, ok, faltam, sobram) in cobertura.items():
        if fonte != "RELPER" and faltam:
            print(f"  {fonte} sem linha: {faltam[:args.exemplos]}")
        if sobram:
            print(f"  {fonte} linhas sem registro plantado: {[(s['arq'] or s['reg'], s['un']) for s in sobram[:args.exemplos]]}")

    print("\n2. ACERTO CAMPO A CAMPO NOS PAREADOS (erro 'plantado' = efeito esperado de defeito do gerador)")
    print(f"  {'fonte':34s} {'campo':11s} {'certos':>18s} {'erro real':>9s} {'plantado':>8s}")
    for (fonte, campo), c in sorted(conta.c.items()):
        print(f"  {fonte:34s} {campo:11s} {pct(c['ok'], c['n']):>18s} {c['real']:9d} {c['planejado']:8d}")

    print("\n3. OS 60 FATOS — cada relato de cada fato, comparado ao FATO (fatos.csv)")
    agreg = defaultdict(Counter)
    piores = []
    for (fid, fonte), chave in sorted(fato_reg.items()):
        fa = fato[fid]
        e = linha_do_registro.get(chave)
        a = agreg[fonte]
        a["relatos"] += 1
        if e is None:
            a["sem linha"] += 1
            piores.append(f"{fid} {fonte}: sem linha na EVENTO")
            continue
        a["com linha"] += 1
        tipo_ok = e["tipo"] == fa["tipo_cod"]
        a["tipo"] += tipo_ok
        un_ok = e["un"] == fa["unidade_cod"]
        a["unidade"] += un_ok
        if fonte in ("VOZ", "C2B_RELATO", "C2B_INCIDENTE"):
            a["n_prio"] += 1
            a["prioridade"] += e["prio"] == fa["prioridade_cod"]
        g = coords_wkt(e["geo"])
        d = min(dist_m(p, (float(fa["lat"]), float(fa["lon"]))) for p in g) if g else None
        if d is None:
            a["sem lugar"] += 1
        elif d <= 1000:
            a["lugar<=1km"] += 1
        dt = (ts(e["oco"]) - ts(fa["hora"])).total_seconds() / 60 if e["oco"] else None
        a["hora<=1h"] += dt is not None and abs(dt) <= 60
        if not tipo_ok or d is None or d > 1000:
            piores.append(f"{fid} {fonte:14s} tipo {fa['tipo_cod']}->{e['tipo']}  lugar "
                          + (f"{d:,.0f} m" if d is not None else "vazio") + f"  unidade {fa['unidade_cod']}->{e['un']}")
    print(f"  {'fonte':14s} {'relatos':>7s} {'c/ linha':>8s} {'tipo':>6s} {'prio':>8s} {'unid':>5s} {'lugar<=1km':>10s} "
          f"{'sem lugar':>9s} {'hora<=1h':>8s}")
    for fonte, a in sorted(agreg.items()):
        print(f"  {fonte:14s} {a['relatos']:7d} {a['com linha']:8d} {a['tipo']:6d} "
              f"{(str(a['prioridade']) + '/' + str(a['n_prio'])) if a['n_prio'] else '-':>8s} {a['unidade']:5d} "
              f"{a['lugar<=1km']:10d} {a['sem lugar']:9d} {a['hora<=1h']:8d}")
    t = sum(agreg.values(), Counter())
    print(f"  {'TOTAL':14s} {t['relatos']:7d} {t['com linha']:8d} {t['tipo']:6d} {str(t['prioridade']) + '/' + str(t['n_prio']):>8s} "
          f"{t['unidade']:5d} {t['lugar<=1km']:10d} {t['sem lugar']:9d} {t['hora<=1h']:8d}")
    por_fato = defaultdict(list)
    for (fid, fonte), chave in fato_reg.items():
        e = linha_do_registro.get(chave)
        por_fato[fid].append(e is not None and e["tipo"] == fato[fid]["tipo_cod"])
    print(f"  fatos com ao menos um relato de tipo certo na EVENTO: {sum(any(v) for v in por_fato.values())}/{len(por_fato)};"
          f" com todos os relatos de tipo certo: {sum(all(v) for v in por_fato.values())}/{len(por_fato)}")
    print("  relatos de fato com tipo errado ou lugar vazio/>1 km:")
    for p in piores:
        print("   ", p)

    print("\n4. EXEMPLOS DE ERRO POR CAMPO")
    for k, exs in sorted(conta.ex.items()):
        reais = [x for x in exs if not x.startswith("[plantado]")]
        plant = [x for x in exs if x.startswith("[plantado]")]
        for x in (reais[:args.exemplos] + plant[:1]):
            print(f"  {k[0]} / {k[1]}: {x}")


if __name__ == "__main__":
    main()
