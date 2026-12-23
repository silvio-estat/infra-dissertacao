"""Exporta (so leitura) da Bronze/Silver as entradas e as respostas ja publicadas. Nada e gravado no Trino."""
import json, subprocess
from pathlib import Path
AQUI = Path(__file__).resolve().parent
def trino(sql):
    r = subprocess.run(["docker","exec","dlh_trino","trino","--server","localhost:8090","--output-format","JSON","--execute",sql],capture_output=True,text=True)
    assert r.returncode == 0, r.stderr[-500:]
    return [json.loads(l) for l in r.stdout.splitlines() if l.startswith("{")]
def salvar(nome, linhas):
    (AQUI/"entrada"/nome).write_text(json.dumps(linhas, ensure_ascii=False, indent=1), encoding="utf-8"); print(nome, len(linhas))
salvar("ajustes.json", trino("SELECT prompt_versao_cod, parametros_json_txt, prompt_txt, conteudo_hash_cod FROM iceberg.bronze.ajuste_extracao"))
salvar("audios.json", trino("""SELECT a.arquivo_idt id, regexp_extract(a.arquivo_uri_txt,'[^/]+$') nome, a.conteudo_hash_cod hash, json_extract_scalar(e.saida_txt,'$.texto') publicado, e.extracao_segundos seg
  FROM iceberg.bronze.arquivo a JOIN iceberg.bronze.extracao e ON e.arquivo_idt=a.arquivo_idt AND e.prompt_versao_cod='vocab-v1' WHERE a.modalidade_cod='AUDIO' ORDER BY a.arquivo_uri_txt"""))
# mesmas consultas e mesma ordem da DAG 2
salvar("voz.json", trino("""SELECT t.extracao_idt id, regexp_extract(a.arquivo_uri_txt,'[^/]+$') nome, json_extract_scalar(t.saida_txt,'$.texto') texto, f.saida_txt publicado, f.extracao_segundos seg
  FROM iceberg.bronze.extracao t JOIN iceberg.bronze.arquivo a ON a.arquivo_idt=t.arquivo_idt
  JOIN iceberg.bronze.extracao f ON f.extracao_origem_idt=t.extracao_idt AND f.prompt_versao_cod='voz-v2'
  WHERE t.prompt_versao_cod='vocab-v1' ORDER BY t.extracao_idt"""))
for rot, campo, versao in (("relato","situacao","relato-v7"),("incidente","descricao","incidente-v1")):
    salvar(f"{rot}.json", trino(f"""SELECT r.recepcao_idt id, json_extract_scalar(r.conteudo_json_txt,'$.{campo}') texto, r.conteudo_json_txt registro, e.saida_txt publicado, e.extracao_segundos seg
      FROM iceberg.bronze.recepcao_bruta r JOIN iceberg.bronze.extracao e ON e.recepcao_idt=r.recepcao_idt AND e.prompt_versao_cod='{versao}'
      WHERE r.sistema_origem_cod='C2_B' AND r.origem_uri_txt LIKE '%/{rot}/%' ORDER BY r.recepcao_idt"""))
salvar("silver_voz.json", trino("""SELECT regexp_extract(a.arquivo_uri_txt,'[^/]+$') nome, e.tipo_cod tipo, e.prioridade_cod prio FROM iceberg.silver.evento e JOIN iceberg.bronze.arquivo a ON a.arquivo_idt=e.arquivo_idt WHERE e.sistema_origem_cod='VOZ'"""))
