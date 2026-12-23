#!/bin/bash
# So e preciso se as pastas venv-* ou modelos/ forem apagadas (24 GB de download). Pula o que ja existe.
# NUNCA use `ollama pull qwen3.5:4b`: a etiqueta foi republicada e hoje aponta para outro arquivo.
set -e; cd "$(dirname "$0")"; mkdir -p modelos/ollama/blobs modelos/hf logs
for v in cpu gpu; do [ -d venv-$v ] || { uv venv --python 3.12 venv-$v; uv pip install -p venv-$v --no-deps -r requisitos-$v.txt; }; done
venv-cpu/bin/python - <<'P'
from huggingface_hub import snapshot_download as s
for r,v,n in (("Systran/faster-whisper-medium","08e178d48790749d25932bbc082711ddcfdfbc4f","medium"),("Systran/faster-whisper-small","536b0662742c02347bc0e980a01041f333bce120","small"),
  ("deepdml/faster-whisper-large-v3-turbo-ct2","4df90f75321148c3a29a9e2351b7ddf8f5b115a8","large-v3-turbo"),("istupakov/parakeet-tdt-0.6b-v3-onnx","2b137ccbd5ba5421c1e1391a227af0ab94a9beb5","parakeet")):
    import os
    if not os.path.isdir(f"modelos/hf/{n}"): s(r,revision=v,local_dir=f"modelos/hf/{n}",ignore_patterns=["*fp16*"])
P
Q=81fb60c7daa80fc1123380b98970b320ae233409f0f71a72ed7b9b0d62f40490
[ -e modelos/qwen_poc.gguf ] || { bash baixar_blob.sh qwen3.5 $Q 3389971840; cp --reflink=auto modelos/ollama/blobs/sha256-$Q modelos/qwen_poc.gguf; }
printf 'FROM ./qwen_poc.gguf\nTEMPLATE {{ .Prompt }}\nRENDERER qwen3.5\nPARSER qwen3.5\nPARAMETER presence_penalty 1.5\nPARAMETER temperature 1\nPARAMETER top_k 20\nPARAMETER top_p 0.95\n' > modelos/Modelfile_qwen
./servidor.sh gpu > logs/servidor.log 2>&1 & S=$!; trap 'kill $S' EXIT; sleep 4; export OLLAMA_HOST=127.0.0.1:11500
ollama list | grep -q qwen3.5-poc || (cd modelos; ollama create qwen3.5-poc:4b -f Modelfile_qwen)
for m in granite4:micro phi4-mini:3.8b gemma4:e4b-it-q4_K_M; do ollama list | grep -q "$m" || ollama pull $m; done
ollama list; echo "IDs esperados: granite 89962fcc7523 | phi 78fad5d182a7 | gemma dc35e8d9c606"
