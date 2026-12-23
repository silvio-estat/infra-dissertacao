#!/bin/bash
cd "$(dirname "$0")"; V=venv-$2
[ $2 = gpu ] && export LD_LIBRARY_PATH=$(ls -d $PWD/venv-gpu/lib/python3.12/site-packages/nvidia/*/lib | paste -sd:)
exec $V/bin/python rodar_voz.py "$@"
