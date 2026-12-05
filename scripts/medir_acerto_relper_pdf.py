#!/usr/bin/env python3
"""
medir_acerto_relper_pdf.py — mede o acerto do Docling nos 53 RELPER em PDF.

O que mede
  Cada celula numerica que o gerador escreveu nos 53 PDFs do RELPER (os
  escaneados e os gemeos _digitalizado) comparada com o que o Docling gravou
  na Bronze (iceberg.bronze.extracao, prompt_versao_cod 'docling%'):
    - celula certa: mesmo numero na mesma linha e na mesma coluna (posicao);
    - presente: o numero aparece em algum lugar da linha;
    - linhas sem erro: todas as celulas da linha certas.
  A linha da grade casa pelo nome da fracao (sem acento, caixa e pontuacao);
  se o OCR estragou o nome, vale a linha na mesma posicao.
  Em seguida, os 41 PDFs que chegam a Silver: a fracao certa
  (unidade_reportante_cod) e cada campo numerico de silver.situacao_unidade.
  So le o Trino (Bronze e Silver); nao grava nada.

De onde vem a verdade
  dados_sinteticos/verdade/relper_pdf_valores.json: para cada PDF, o nome,
  o cabecalho, as linhas exatamente como o gerador as escreveu e a unidade de
  cada linha. Desde 05/12/2026 o proprio gerador o grava (gerar_relper.py, na
  mesma execucao que escreve os PDFs); este script so le.
  O corpus de 01/12 e anterior a isso: o arquivo dele foi obtido em 05/12/2026
  gerando de novo C2_A, C2_B e RELPER com a semente 2024 numa pasta a parte e
  interceptando gerar_relper._pdf. O gerador alterado, rodado em pasta a parte
  com a mesma semente, produz o mesmo arquivo (mesmo md5), entao a opcao
  --gerar-verdade, que fazia essa interceptacao, saiu por redundante. Para um
  corpus antigo sem o arquivo: gerar em pasta temporaria com a mesma semente
  (gerar_tudo.py --saida /tmp/x --fontes C2_A C2_B RELPER) e copiar dali.

Resultado de 05/12/2026 (corpus de 01/12): 2.306 de 2.324 celulas certas.

Precisa da stack no ar (container dlh_trino). Para medir:
    python3 scripts/medir_acerto_relper_pdf.py
"""
import json
import re
import subprocess
import unicodedata
from collections import Counter, defaultdict
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
VERDADE = RAIZ / "dados_sinteticos" / "verdade" / "relper_pdf_valores.json"


def trino(sql):
    r = subprocess.run(["docker", "exec", "dlh_trino", "trino", "--server", "localhost:8090",
                        "--output-format", "JSON", "--execute", sql], capture_output=True, text=True)
    return [json.loads(l) for l in r.stdout.splitlines() if l.startswith("{")]


def norm(t):
    t = unicodedata.normalize("NFKD", t.lower()).encode("ascii", "ignore").decode()
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9 ]", " ", t)).strip()


def num(x):
    if isinstance(x, (int, float)):
        return float(x)
    try:
        return float(str(x).replace(",", "."))
    except ValueError:
        return None


def grupo(nome):
    return "gemeo" if nome.endswith("_digitalizado.pdf") else nome[7:12]


def medir():
    reg = json.load(open(VERDADE))
    lido = {r["nome"]: json.loads(r["saida"]) for r in trino("""SELECT regexp_extract(a.arquivo_uri_txt,'[^/]+$') nome, e.saida_txt saida
      FROM iceberg.bronze.extracao e JOIN iceberg.bronze.arquivo a ON a.arquivo_idt=e.arquivo_idt
      WHERE e.prompt_versao_cod LIKE 'docling%' AND a.arquivo_uri_txt LIKE '%relper%'""")}

    # ---- Docling (Bronze), regra do medir_acerto_leitura.py
    por = defaultdict(Counter)
    erros = []
    for p in reg:
        g = grupo(p["nome"])
        grade = [l for t in lido[p["nome"]]["abas"].values() for l in t]
        for k, linha in enumerate(p["linhas"]):
            mesma = [l for l in grade if l and norm(str(l[0])) == norm(str(linha[0]))]
            gem = mesma[0] if mesma else (grade[k + 1] if k + 1 < len(grade) else [])
            vals = [num(c) for c in gem]
            ruim = 0
            for j, v in enumerate(linha):
                if j == 0 or isinstance(v, str) or num(v) is None:
                    continue
                c = por[g]
                c["total"] += 1
                ok = j < len(vals) and vals[j] == num(v)
                c["certa"] += ok
                c["presente"] += num(v) in vals
                ruim += not ok
            por[g]["linhas"] += 1
            por[g]["linhas_ok"] += ruim == 0
            if ruim:
                erros.append((p["nome"], p["uns"][k], ruim))
    print("DOCLING (Bronze) — celula certa por grupo")
    for g, c in sorted(por.items()):
        n = sum(1 for p in reg if grupo(p["nome"]) == g)
        print(f"  {g:6s} pdfs={n}  celulas {c['certa']}/{c['total']} ({100 * c['certa'] / c['total']:.1f}%)"
              f"  presentes {c['presente']}  linhas sem erro {c['linhas_ok']}/{c['linhas']}")
    t = sum(por.values(), Counter())
    print(f"  TODOS  celulas {t['certa']}/{t['total']} ({100 * t['certa'] / t['total']:.1f}%)"
          f"  linhas sem erro {t['linhas_ok']}/{t['linhas']}")
    print("  linhas com erro:", erros)

    # ---- Silver
    CAMPO = {"Ef Prev": "ef_previsto_qnt", "Ef Pres": "ef_presente_qnt", "Baixas Cmb": "baixa_combate_qnt",
             "Baixas N Cmb": "baixa_nao_combate_qnt", "Evacuados": "evacuado_qnt", "Vtr Op": "vtr_operacional_qnt",
             "Vtr Total": "vtr_total_qnt", "Comb Pctl": "combustivel_pctl", "Comb %": "combustivel_pctl",
             "Sup Cl I": "sup_cl_i_dias", "Sup Cl III": "sup_cl_iii_dias", "Sup Cl V": "sup_cl_v_dias",
             "Sup Cl VIII": "sup_cl_viii_dias"}
    sil = defaultdict(list)
    for r in trino("""SELECT regexp_extract(a.arquivo_uri_txt,'[^/]+$') nome, e.unidade_reportante_cod un, s.* FROM iceberg.silver.evento e
      JOIN iceberg.silver.situacao_unidade s ON s.evento_idt=e.evento_idt JOIN iceberg.bronze.arquivo a ON a.arquivo_idt=e.arquivo_idt
      WHERE e.sistema_origem_cod='RELPER' AND e.modalidade_origem_cod='PDF'"""):
        sil[r["nome"]].append(r)
    cs = Counter()
    errs = []
    for p in reg:
        if p["nome"] not in sil:
            continue
        for k, linha in enumerate(p["linhas"]):
            un = p["uns"][k]
            rows = [r for r in sil[p["nome"]] if r["un"] == un]
            cs["linhas"] += 1
            cs["linha_com_unidade"] += bool(rows)
            r = rows[0] if rows else {}
            ruim = 0
            for j, h in enumerate(p["cab"]):
                if h not in CAMPO:
                    continue
                cs["cel"] += 1
                v = r.get(CAMPO[h])
                ok = v is not None and float(v) == num(linha[j])
                cs["cel_ok"] += ok
                ruim += not ok
            if "Nec Prio" in p["cab"]:
                cs["nec"] += 1
                cs["nec_ok"] += (r.get("necessidade_txt") or "") == linha[p["cab"].index("Nec Prio")]
            cs["linhas_ok"] += ruim == 0
            if ruim:
                errs.append((p["nome"][7:-4], un, ruim, "sem unidade" if not rows else ""))
    print(f"SILVER ({len(sil)} PDFs que chegam a Silver): linhas {cs['linhas']}, com a fracao certa {cs['linha_com_unidade']}, "
          f"sem erro numerico {cs['linhas_ok']}; celulas numericas certas {cs['cel_ok']}/{cs['cel']} "
          f"({100 * cs['cel_ok'] / cs['cel']:.1f}%); Nec Prio igual {cs['nec_ok']}/{cs['nec']}")
    print("  linhas com erro:", errs)


if __name__ == "__main__":
    if not VERDADE.exists():
        raise SystemExit(f"falta {VERDADE}: o gerador grava desde 05/12/2026")
    medir()
