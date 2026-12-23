#!/bin/bash
# baixar_blob.sh modelo digest tamanho : 8 partes retomaveis, confere o sha256 e poe no Ollama do teste
cd "$(dirname "$0")/modelos"; H=$2; T=$3; U=https://registry.ollama.ai/v2/library/$1/blobs/sha256:$H; P=$((T/8+1)); D=ollama/blobs/sha256-$H; [ -e $D ] && exit 0
parte(){ local a=$(($1*P)) z=$((($1+1)*P-1)); [ $z -ge $T ] && z=$((T-1)); local n=$((z-a+1)) k=0 f=${H:0:8}_$1 s
  while s=$(stat -c %s $f 2>/dev/null || echo 0); [ $s -lt $n ] && [ $k -lt 500 ]; do curl -sSL -f --speed-limit 1000 --speed-time 30 -r $((a+s))-$z "$U" >> $f; k=$((k+1)); sleep 1; done; }
for i in 0 1 2 3 4 5 6 7; do parte $i & done; wait
cat ${H:0:8}_{0..7} > ${H:0:8}.junto; if echo "$H  ${H:0:8}.junto" | sha256sum -c; then mv ${H:0:8}.junto $D; rm -f ${H:0:8}_{0..7} $D-partial*; echo BLOB_OK; else echo BLOB_ERRO; fi
