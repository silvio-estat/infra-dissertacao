# Comparação de modelos (Seção 6.5.2), rodada de 22 e 23/12/2026

Repete só a etapa de extração da DAG 2, trocando o modelo. Não grava no Trino, no MinIO nem no Ollama da PoC (porta 11434).

## Rodar de novo
Precisa de Linux, Ollama 0.34.0 em `/usr/local/bin/ollama`, `uv`, placa NVIDIA (para a parte em GPU) e uns 30 GB livres. Os comandos saem desta pasta.
1. Ambiente dos geradores (também calcula o acerto), se `../venv-geradores` não existir: `python3 -m venv ../venv-geradores && ../venv-geradores/bin/pip install -r ../requirements-geradores.txt`.
2. Áudios, se `../dados_sinteticos/landing/` não existir: `../venv-geradores/bin/python ../scripts/geradores/gerar_tudo.py`. **Atenção:** apaga e recria `landing/` e `verdade/`. Saem as mesmas 150 frases, mas não arquivos idênticos, porque o Piper sorteia variações da fala; o acerto da transcrição pode mudar um pouco.
3. `./preparar.sh`: cria os dois ambientes Python e baixa os 8 modelos (24 GB), nas versões exatas da rodada. Pula o que já existe.
4. `./rodar_tudo.sh resultados_AAAA-MM-DD`: roda os 8 modelos em GPU e CPU, um por vez, numa pasta nova. Leva cerca de 4 horas. Se parar, repita o mesmo comando e ele continua. Teste rápido: acrescente `2` no fim (2 itens por etapa).
5. A tabela sai na tela e em `avaliacao_<pasta>.json`.

Para só recalcular a tabela da rodada original, basta o passo 1 e `../venv-geradores/bin/python avaliar.py`.

O corpus novo exige refazer a entrada: com a stack no ar e as DAGs rodadas, `python3 exportar_entrada.py` (só leitura; sobrescreve `entrada/`).

**Não use `ollama pull qwen3.5:4b`**: a etiqueta foi republicada e aponta para outro arquivo. O da PoC (ID 2a654d98e6fb) está em `modelos/qwen_poc.gguf`, sha256 81fb60c7...

## O que há aqui
- `entrada/`: textos, prompts registrados e respostas publicadas, exportados da Bronze.
- `resultados/`: uma linha por item (resposta, tempo, memória). `llm_*` = linguagem; `voz_*` = transcrição; `cadeia_*` = qwen lendo a transcrição de cada modelo de áudio.
- `avaliacao.json`: acerto, tempo e memória de cada modelo.
- Ficam só na máquina, fora do Git: `modelos/`, `venv-*/`, `logs/`, `contaminado/` (medições descartadas, porque dois testes rodaram ao mesmo tempo), `teste_curto/` e `historico/`.

## Condições
- i5-12400F, 32 GB, RTX 5060 Ti; Ollama 0.34.0; faster-whisper 1.1.0; onnx-asr 0.13.0 (versões completas em `requisitos-*.txt`). Contêineres da PoC ligados e ociosos.
- Prompts voz-v2, relato-v7, incidente-v1 e vocab-v1; temperatura 0; JSON; sem raciocínio.
- Transcrição: int8 em CPU; em GPU, float16 (Whisper) e precisão cheia (Parakeet). O Parakeet não recebe o vocabulário.
- Linguagem: Q4_K_M. IDs: gemma4:e4b-it-q4_K_M dc35e8d9c606, phi4-mini:3.8b 78fad5d182a7, granite4:micro 89962fcc7523.
- Tempo por item exclui o carregamento do modelo. Memória é o pico do processo do modelo.
- O qwen em GPU repetiu as 553 respostas publicadas. O Whisper não repete a transcrição letra por letra entre execuções, mas o acerto agregado se mantém.
- **Memória do Phi-4-mini em CPU:** o valor de `resultados/` e de `avaliacao.json` (5.688 MiB) está errado, porque somou o Granite, que ainda estava carregado. O certo, medido de novo com ele sozinho, é 3.260 MiB (3,2 GiB), usado na tabela. O acerto não muda. `rodar_tudo.sh` descarrega cada modelo antes do seguinte.
- Teste do `rodar_tudo.sh` em 23/12, com 2 itens por etapa: 71 de 72 respostas iguais às da rodada.
