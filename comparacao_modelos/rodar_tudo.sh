#!/bin/bash
# Refaz a comparacao inteira em uma pasta NOVA, um modelo por vez.  uso: ./rodar_tudo.sh resultados_AAAA-MM-DD [itens por etapa, para teste]
# Se parar no meio, rode o mesmo comando: continua de onde estava.
cd "$(dirname "$0")"; [ -z "$1" ] && { echo "uso: $0 PASTA_NOVA [limite]"; exit 1; }
export RESULTADOS=$1; L=${2:+--limite $2}; mkdir -p "$1" logs
./servidor.sh gpu > logs/servidor.log 2>&1 & G=$!; ./servidor.sh cpu > logs/servidor_cpu.log 2>&1 & C=$!; trap 'kill $G $C' EXIT; sleep 5
soltar(){ for p in 11500 11501; do curl -s localhost:$p/api/generate -d "{\"model\":\"$1\",\"keep_alive\":0}" >/dev/null; done; sleep 2; }
for m in medium small large-v3-turbo parakeet; do for d in gpu cpu; do ./rodar_voz.sh $m $d $L 2>&1 | grep -v onnxruntime; done; done
for m in qwen3.5-poc:4b gemma4:e4b-it-q4_K_M phi4-mini:3.8b granite4:micro; do for d in gpu cpu; do venv-cpu/bin/python rodar_llm.py $m $d $L; soltar $m; done; done
for m in medium small large-v3-turbo parakeet; do venv-cpu/bin/python rodar_llm.py qwen3.5-poc:4b gpu --voz voz_${m}_cpu.jsonl --saida cadeia_${m}_cpu $L; done; soltar qwen3.5-poc:4b
../venv-geradores/bin/python avaliar.py; echo RODADA_FIM
