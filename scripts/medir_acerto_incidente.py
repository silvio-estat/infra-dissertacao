#!/usr/bin/env python3
"""
medir_acerto_incidente.py — mede o acerto do modelo de linguagem nos incidentes do C2_B.

Desde 01/12/2026 (nota_2026_12_01) o tipo do incidente nao e mais constante: o
modelo le a descricao que o operador digitou e escolhe entre INCIDENTE,
AVISTAMENTO, AVISTAMENTO_INIMIGO e OBSTACULO (tarefa `incidente` da DAG
2_bronze_extracao). A prioridade vem em campo proprio e nao e medida aqui.
Este script compara o tipo que o modelo devolveu com o gabarito do gerador,
dados_sinteticos/verdade/fatos.csv, que o pipeline nunca le.

O que se mede
  - Os incidentes que registram um fato do cenario (fontes com C2B_INCIDENTE)
    tem tipo no gabarito. Sao a amostra do acerto.
  - Os incidentes de fundo nao tem tipo no gabarito. Deles so se conta quantos
    voltaram com tipo invalido (nulo ou fora dos tipos possiveis).
  - Na Silver: o TIPO_COD do evento igual ao do gabarito, para conferir que a
    resposta do modelo chegou ao evento.
  - O corpus e sintetico, com gabarito conhecido: mostra que a extracao faz o que
    declara, nao o desempenho em documento real.

Como se acha o incidente de cada fato
  O JSON do incidente nao carrega o id do fato. O gerador copia a descricao do
  fato sem abreviar, poe a sigla da fracao em `c_op` e registra o incidente de 2
  a 30 minutos depois do fato. O par e: mesma descricao, mesma fracao e hora
  dentro dessa janela. Cada fato precisa casar com exatamente um incidente —
  senao o script para, em vez de medir errado. O reenvio da mesma foto por outra
  fracao (defeito foto_reenviada) leva '(encaminhado)' na descricao e nao casa.

    python3 scripts/medir_acerto_incidente.py            # versao em uso
    python3 scripts/medir_acerto_incidente.py --erros    # + cada fato em que errou
"""
import argparse
import csv
import json
import math
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

RAIZ = Path(__file__).resolve().parent.parent
GABARITO = RAIZ / "dados_sinteticos" / "verdade" / "fatos.csv"
MODELO = RAIZ / "canonico" / "modelo_canonico.yaml"
UNIDADES = RAIZ / "canonico" / "seeds" / "unidades.csv"
FUSO = timezone(timedelta(hours=-3))


def trino(sql: str) -> list:
    r = subprocess.run(["docker", "exec", "dlh_trino", "trino", "--server", "localhost:8090",
                        "--output-format", "JSON", "--execute", sql], capture_output=True, text=True)
    if r.returncode != 0:
        raise SystemExit(f"Trino recusou a consulta:\n{r.stderr[-500:]}")
    return [json.loads(linha) for linha in r.stdout.splitlines() if linha.strip()]


def siglas() -> dict:
    """{UNIDADE_COD: UNIDADE_SIGLA}, do mesmo seed que o gerador usa."""
    with open(UNIDADES, encoding="utf-8") as fh:
        return {u["UNIDADE_COD"]: u["UNIDADE_SIGLA"]
                for u in csv.DictReader(l for l in fh if not l.startswith("#"))}


def ler() -> list:
    """Um dicionario por incidente: o registro, a resposta do modelo e o tipo na Silver.

    Vale a interpretacao mais recente de cada registro, como na Silver."""
    linhas = trino("""
        SELECT r.recepcao_idt, r.conteudo_json_txt, x.prompt_versao_cod, x.saida_txt, x.status_cod,
               e.tipo_cod AS tipo_silver
        FROM iceberg.bronze.recepcao_bruta r
        LEFT JOIN (SELECT *, row_number() OVER (PARTITION BY recepcao_idt ORDER BY execucao_data DESC) AS ordem
                   FROM iceberg.bronze.extracao WHERE recepcao_idt IS NOT NULL) x
               ON x.recepcao_idt = r.recepcao_idt AND x.ordem = 1
        LEFT JOIN iceberg.silver.evento e ON e.recepcao_idt = r.recepcao_idt
        WHERE r.sistema_origem_cod = 'C2_B' AND r.origem_uri_txt LIKE '%/incidente/%'""")
    saida = []
    for l in linhas:
        registro = json.loads(l["conteudo_json_txt"])
        resposta = json.loads(l["saida_txt"]) if l["status_cod"] == "OK" and l["saida_txt"] else {}
        saida.append({"registro": registro, "versao": l["prompt_versao_cod"],
                      "tipo_modelo": (resposta.get("TIPO_COD") or "").upper() or None,
                      "tipo_silver": l["tipo_silver"]})
    return saida


def parear(fatos: list, incidentes: list, sigla: dict) -> dict:
    """{fato_id: posicao do incidente na lista}."""
    par = {}
    for f in fatos:
        hora = datetime.fromisoformat(f["hora"].replace("Z", "+00:00"))
        achados = []
        for i, inc in enumerate(incidentes):
            reg = inc["registro"]
            quando = datetime.strptime(reg["data_hora"], "%d/%m/%Y %H:%M:%S").replace(tzinfo=FUSO)
            if (reg["descricao"] == f["descricao"] and reg["c_op"] == sigla[f["unidade_cod"]]
                    and timedelta(minutes=2) <= quando - hora <= timedelta(minutes=30)):
                achados.append(i)
        if len(achados) != 1 or achados[0] in par.values():
            raise SystemExit(f"{f['fato_id']}: {len(achados)} incidentes casam — pareamento nao confiavel")
        par[f["fato_id"]] = achados[0]
    return par


def wilson(acertos: int, n: int, z: float = 1.96) -> tuple:
    """Intervalo de 95% para uma proporcao (o mesmo de medir_acerto_relato.py)."""
    p = acertos / n
    centro = (p + z * z / (2 * n)) / (1 + z * z / n)
    meia = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    return centro - meia, centro + meia


def main():
    ap = argparse.ArgumentParser(description="Acerto do modelo de linguagem nos incidentes do C2_B")
    ap.add_argument("--erros", action="store_true", help="lista cada fato em que o modelo errou")
    args = ap.parse_args()

    fatos = [f for f in csv.DictReader(open(GABARITO, encoding="utf-8")) if "C2B_INCIDENTE" in f["fontes"]]
    receita = yaml.safe_load(open(MODELO, encoding="utf-8"))["fontes"]["C2_B"]["entidades"]["incidente"]
    tipos_da_fonte = set(receita["tipos_possiveis"])
    incidentes = ler()
    par = parear(fatos, incidentes, siglas())
    versoes = sorted({inc["versao"] or "—" for inc in incidentes})

    def taxa(chave):
        a = sum(incidentes[par[f["fato_id"]]][chave] == f["tipo_cod"] for f in fatos)
        lo, hi = wilson(a, len(fatos))
        return f"{a}/{len(fatos)} {100 * a / len(fatos):.0f}% [{100 * lo:.0f}-{100 * hi:.0f}]"

    fundo = [inc for i, inc in enumerate(incidentes) if i not in par.values()]
    invalido = sum(1 for inc in incidentes if inc["tipo_modelo"] not in tipos_da_fonte)
    print(f"{len(incidentes)} incidentes ({len(fatos)} com gabarito, {len(fundo)} de fundo) | "
          f"versao {', '.join(versoes)} | IC de Wilson 95%\n")
    print(f"tipo devolvido pelo modelo   {taxa('tipo_modelo')}")
    print(f"tipo gravado na Silver       {taxa('tipo_silver')}")
    print(f"tipo invalido (todos)        {invalido}")

    print("\npor tipo do gabarito (certos / fatos):")
    for tipo in sorted({f["tipo_cod"] for f in fatos}):
        grupo = [f for f in fatos if f["tipo_cod"] == tipo]
        a = sum(incidentes[par[f["fato_id"]]]["tipo_modelo"] == tipo for f in grupo)
        print(f"  {tipo:20s} {a}/{len(grupo)}")

    print("\nincidentes de fundo, por tipo devolvido:")
    contagem = {}
    for inc in fundo:
        contagem[inc["tipo_modelo"]] = contagem.get(inc["tipo_modelo"], 0) + 1
    for tipo, n in sorted(contagem.items(), key=lambda x: -x[1]):
        print(f"  {str(tipo):20s} {n}")

    if args.erros:
        print("\nerros (gabarito -> modelo):")
        for f in fatos:
            inc = incidentes[par[f["fato_id"]]]
            if inc["tipo_modelo"] != f["tipo_cod"]:
                print(f"  {f['fato_id']}  {f['tipo_cod']} -> {inc['tipo_modelo']}  | {f['descricao']}")


if __name__ == "__main__":
    main()
