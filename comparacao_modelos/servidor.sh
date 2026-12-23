#!/bin/bash
# Ollama proprio do teste (mesmo binario 0.34.0), portas 11500 (gpu) e 11501 (cpu), modelos em pasta separada. uso: servidor.sh gpu|cpu
AQUI=$(cd "$(dirname "$0")" && pwd)
export OLLAMA_HOST=127.0.0.1:11500 OLLAMA_MODELS=$AQUI/modelos/ollama OLLAMA_NOPRUNE=1
[ "$1" = cpu ] && export OLLAMA_HOST=127.0.0.1:11501 CUDA_VISIBLE_DEVICES=-1 OLLAMA_VULKAN=0
exec /usr/local/bin/ollama serve
