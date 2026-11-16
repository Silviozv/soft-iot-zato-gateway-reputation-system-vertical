#!/usr/bin/env bash
# =====================================================================
# Tangle privada (IOTA Chrysalis, Hornet 1.2) SEM Fogbed, só com Docker:
# N nós Hornet + 1 coordenador.
#
# Reproduz os passos do IotaBasic.start_network() do FogLedger-Iota
# (configureNodes, setupIdentities, extractPeerID, copySnapshotToNodes,
# setupCoordinator, bootstrapCoordinator, startContainers) com os ajustes
# do fogbed_tangle_local.py:
#   - sem spammer (o container nem é criado)
#   - minPoWScore baixo, maxResults alto, snapshots.depth maior
#   - plugins de rede pública desligados, pruning para execuções longas
#
# Não depende do Fogbed nem do pacote fogledgerIota: os modelos de
# configuração ficam em hornet_config/ e o snapshot inicial é gerado
# pelo próprio Hornet da imagem.
#
# Uso:
#   ./hornet_sem_fogbed.sh            # 2 nós + coordenador
#   ./hornet_sem_fogbed.sh 4          # 4 nós + coordenador
#   ./hornet_sem_fogbed.sh parar      # remove os containers da Tangle
#
# Opções (variáveis de ambiente):
#   REDE=bridge        rede Docker (padrão: bridge, a mesma dos gateways do
#                      exec_architecture_local_continuous.py)
#   PREFIXO=hornet     prefixo dos nomes dos containers
#   COO_INTERVALO=60s  intervalo entre milestones do coordenador
#   PUBLICAR_PORTAS=1  publica as portas do node0 no host (0 para não publicar)
# =====================================================================
set -euo pipefail

IMG="larsid/fogbed-iota-node:v3.0.4-beta"
REDE="${REDE:-bridge}"
PREFIXO="${PREFIXO:-hornet}"
COO_INTERVALO="${COO_INTERVALO:-60s}"
PUBLICAR_PORTAS="${PUBLICAR_PORTAS:-1}"
ROTULO="tcc.tangle=${PREFIXO}"

# Ajustes vindos do fogbed_tangle_local.py
MIN_POW_SCORE=100            # padrão do FogLedger-Iota: 2000
MAX_RESULTS=50000            # padrão do Hornet: 1000
SNAPSHOT_DEPTH=500           # padrão do modelo: 50
MAX_MILESTONES_TO_KEEP=5000  # pruning (~83 h com milestone a cada 60 s)

DIR_SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TEMPLATES="${TEMPLATES:-${DIR_SCRIPT}/hornet_config}"

COO="${PREFIXO}-coo"

parar() {
    local ids
    ids=$(docker ps -aq --filter "label=${ROTULO}")
    if [ -n "$ids" ]; then
        echo "==> Removendo containers da Tangle (${PREFIXO})..."
        echo "$ids" | xargs docker rm -f >/dev/null
    fi
    if docker network inspect "$REDE" -f '{{index .Labels "tcc.tangle"}}' 2>/dev/null | grep -qx "$PREFIXO"; then
        docker network rm "$REDE" >/dev/null && echo "==> Rede ${REDE} removida."
    fi
}

if [ "${1:-}" = "parar" ]; then
    parar
    exit 0
fi

N_NOS="${1:-2}"
if ! [[ "$N_NOS" =~ ^[0-9]+$ ]] || [ "$N_NOS" -lt 1 ]; then
    echo "Uso: $0 [quantidade_de_nos >= 1] | parar"
    exit 1
fi

NOS=()
for ((i = 0; i < N_NOS; i++)); do NOS+=("${PREFIXO}-node${i}"); done
TODOS=("${NOS[@]}" "$COO")

TRAB=$(mktemp -d)
trap 'rm -rf "$TRAB"' EXIT

# Extrai o valor de uma linha "Chave: valor" da saída das ferramentas do Hornet
campo() { awk -F : -v chave="$2" '$1 ~ chave {print $2}' "$1" | sed 's/ \+//g' | tr -d '\n\r'; }

ip_de() { docker inspect -f "{{(index .NetworkSettings.Networks \"${REDE}\").IPAddress}}" "$1"; }

# ---------------------------------------------------------------------
echo "==> Verificando pré-requisitos..."
for f in config-node.json config-coo.json; do
    if [ ! -f "${TEMPLATES}/${f}" ]; then
        echo "ERRO: modelo ${TEMPLATES}/${f} não encontrado."
        exit 1
    fi
done
command -v python3 >/dev/null || { echo "ERRO: python3 não encontrado."; exit 1; }
docker image inspect "$IMG" >/dev/null 2>&1 || docker pull "$IMG"

echo "==> Limpando execução anterior (se houver)..."
parar

if [ "$REDE" != "bridge" ] && ! docker network inspect "$REDE" >/dev/null 2>&1; then
    echo "==> Criando rede ${REDE}..."
    docker network create --label "$ROTULO" "$REDE" >/dev/null
fi

# ---------------------------------------------------------------------
echo "==> Subindo ${N_NOS} nó(s) + coordenador (parados, como o Fogbed faz)..."
for nome in "${NOS[@]}"; do
    portas=()
    # Mesmas portas do node0 no fogbed_tangle_local.py: dashboard, MQTT e API REST
    if [ "$nome" = "${NOS[0]}" ] && [ "$PUBLICAR_PORTAS" = 1 ]; then
        portas=(-p 1881:8081 -p 1894:1883 -p 14265:14265)
    fi
    docker run -d --name "$nome" --hostname "$nome" --label "$ROTULO" \
        --network "$REDE" "${portas[@]}" "$IMG" tail -f /dev/null >/dev/null
done
docker run -d --name "$COO" --hostname "$COO" --label "$ROTULO" \
    --network "$REDE" -e COO_PRV_KEYS='' "$IMG" tail -f /dev/null >/dev/null

declare -A IP
for nome in "${TODOS[@]}"; do
    IP[$nome]=$(ip_de "$nome")
    echo "    ${nome}: ${IP[$nome]}"
done

# ---------------------------------------------------------------------
echo "==> [setupCoordinator] Gerando a chave do coordenador..."
docker exec "$COO" bash -c 'mkdir -p /app/coo-state && ./hornet tool ed25519-key > coo-milestones-key-pair.txt'
docker cp -q "$COO":/app/coo-milestones-key-pair.txt "$TRAB/coo-key.txt"
COO_PRV_KEY=$(campo "$TRAB/coo-key.txt" "private key")
COO_PUB_KEY=$(campo "$TRAB/coo-key.txt" "public key")
echo "    chave pública: ${COO_PUB_KEY}"

# ---------------------------------------------------------------------
echo "==> [configureNodes] Gerando config.json de cada container..."
# Aplica os mesmos ajustes do patch_hornet_templates() do fogbed_tangle_local.py
python3 - "$TEMPLATES" "$TRAB" "$COO" "$COO_INTERVALO" "$COO_PUB_KEY" \
    "$MIN_POW_SCORE" "$MAX_RESULTS" "$SNAPSHOT_DEPTH" "$MAX_MILESTONES_TO_KEEP" "${TODOS[@]}" <<'PY'
import json, os, sys

(templates, trab, coo, coo_intervalo, coo_pub_key,
 min_pow, max_results, snap_depth, max_ms) = sys.argv[1:10]
nomes = sys.argv[10:]

for nome in nomes:
    modelo = "config-coo.json" if nome == coo else "config-node.json"
    with open(os.path.join(templates, modelo), encoding="utf-8") as f:
        cfg = json.load(f)

    # 1. Dificuldade do PoW (precisa ser igual em todos os nós da rede)
    cfg.setdefault("protocol", {})["minPoWScore"] = int(min_pow)
    cfg["protocol"]["publicKeyRanges"][0]["key"] = coo_pub_key

    # 2. Limite de resultados da API REST e profundidade dos snapshots
    cfg.setdefault("restAPI", {}).setdefault("limits", {})["maxResults"] = int(max_results)
    cfg.setdefault("snapshots", {})["depth"] = int(snap_depth)

    # 3. Spammer: não existe nesta Tangle (o container nem é criado)

    # 4. Plugins de rede pública desligados (rede privada com peering fixo).
    #    O MQTT dos nós continua ligado: o gateway depende dele.
    node_cfg = cfg.setdefault("node", {})
    enabled = node_cfg.setdefault("enablePlugins", [])
    disabled = node_cfg.setdefault("disablePlugins", [])
    for plugin in ("Autopeering", "P2PDiscovery", "VersionCheck"):
        if plugin in enabled:
            enabled.remove(plugin)
        if plugin not in disabled:
            disabled.append(plugin)

    # 5. Revalida o banco ao iniciar, caso o processo tenha morrido sem fechar
    cfg.setdefault("db", {})["autoRevalidation"] = True

    # 6. Mais tolerância a atraso do coordenador (modelo: 120s)
    cfg.setdefault("tangle", {})["milestoneTimeout"] = "300s"

    # 7. Pruning para execuções longas (disco e memória)
    cfg["pruning"] = {
        "milestones": {"enabled": True, "maxMilestonesToKeep": int(max_ms)},
        "size": {"enabled": True, "targetSize": "2GB",
                 "thresholdPercentage": 10.0, "cooldownTime": "5m"},
        "pruneReceipts": False,
    }

    # 8. Cada nó tem todos os outros como peer: o gerenciador de conexões
    #    precisa aceitar pelo menos essa quantidade
    cm = cfg.setdefault("p2p", {}).setdefault("connectionManager", {})
    cm["highWatermark"] = max(int(cm.get("highWatermark", 10)), len(nomes) + 5)
    cm["lowWatermark"] = max(int(cm.get("lowWatermark", 5)), len(nomes))

    node_cfg["alias"] = nome
    if nome == coo:
        cfg["coordinator"]["interval"] = coo_intervalo

    with open(os.path.join(trab, f"config-{nome}.json"), "w", encoding="utf-8") as f:
        json.dump(cfg, f, indent=2)

print(f"    minPoWScore={min_pow}, maxResults={max_results}, snapshots.depth={snap_depth}, "
      f"pruning (maxMilestonesToKeep={max_ms}), coordenador a cada {coo_intervalo}")
PY
for nome in "${TODOS[@]}"; do
    docker cp -q "$TRAB/config-${nome}.json" "$nome":/app/config.json
done

# ---------------------------------------------------------------------
echo "==> [setupIdentities] Gerando identidades P2P..."
declare -A PEERID
for nome in "${TODOS[@]}"; do
    docker exec "$nome" bash -c "./hornet tool p2pidentity-gen > ${nome}.identity.txt"
    docker cp -q "$nome":/app/"${nome}.identity.txt" "$TRAB/${nome}.identity.txt"
    PEERID[$nome]=$(campo "$TRAB/${nome}.identity.txt" "PeerID")
    if [ -z "${PEERID[$nome]}" ]; then
        echo "ERRO: não consegui ler o PeerID de ${nome}:"
        cat "$TRAB/${nome}.identity.txt"
        exit 1
    fi
    echo "    ${nome}: ${PEERID[$nome]}"
done

echo "==> [extractPeerID] Ligando cada nó a todos os outros..."
for nome in "${TODOS[@]}"; do
    {
        echo '{"peers": ['
        sep=""
        for outro in "${TODOS[@]}"; do
            [ "$outro" = "$nome" ] && continue
            printf '%s{"alias": "%s", "multiAddress": "/ip4/%s/tcp/15600/p2p/%s"}' \
                "$sep" "$outro" "${IP[$outro]}" "${PEERID[$outro]}"
            sep=$',\n'
        done
        echo ']}'
    } > "$TRAB/peering-${nome}.json"
    docker cp -q "$TRAB/peering-${nome}.json" "$nome":/app/peering.json
done

# ---------------------------------------------------------------------
echo "==> [copySnapshotToNodes] Gerando o snapshot inicial e copiando para todos..."
docker exec "$COO" bash -c './hornet tool ed25519-key > mint-key-pair.txt'
docker cp -q "$COO":/app/mint-key-pair.txt "$TRAB/mint-key.txt"
MINT_ADDR=$(campo "$TRAB/mint-key.txt" "ed25519 address")
docker exec "$COO" bash -c "mkdir -p /app/snapshots/private-tangle && \
    ./hornet tool snap-gen --networkID private-tangle --mintAddress ${MINT_ADDR} \
    --treasuryAllocation 1000000000 --outputPath /app/snapshots/private-tangle/full_snapshot.bin \
    > snap-gen.log 2>&1" || { docker exec "$COO" cat snap-gen.log; exit 1; }
docker cp -q "$COO":/app/snapshots/private-tangle/full_snapshot.bin "$TRAB/full_snapshot.bin"
for nome in "${NOS[@]}"; do
    docker exec "$nome" mkdir -p /app/snapshots/private-tangle
    docker cp -q "$TRAB/full_snapshot.bin" "$nome":/app/snapshots/private-tangle/full_snapshot.bin
done

# ---------------------------------------------------------------------
echo "==> [bootstrapCoordinator] Fazendo o bootstrap do coordenador..."
docker exec -d "$COO" bash -c "COO_PRV_KEYS=${COO_PRV_KEY} ./hornet --cooBootstrap --cooStartIndex 0 > coo.bootstrap.log 2>&1"
ok=0
for _ in $(seq 1 45); do
    sleep 2
    if docker exec "$COO" grep -q "milestone issued (1)" coo.bootstrap.log 2>/dev/null; then ok=1; break; fi
done
if [ "$ok" != 1 ]; then
    echo "ERRO: bootstrap não confirmado em 90 s. Últimas linhas do log:"
    docker exec "$COO" tail -n 40 coo.bootstrap.log || true
    exit 1
fi
echo "    Coordenador bootstrapado ✅"
# O padrão começa em "./hornet" para não casar com o próprio "bash -c" que roda o pkill
docker exec "$COO" pkill -f '^\./hornet --cooBootstrap' || true
docker exec "$COO" rm -f /app/coo.bootstrap.container
# Espera o processo terminar e liberar o banco
for _ in $(seq 1 15); do
    docker exec "$COO" pgrep -f '^\./hornet --cooBootstrap' >/dev/null 2>&1 || break
    sleep 1
done
sleep 2

# ---------------------------------------------------------------------
echo "==> [startContainers] Iniciando os nós e o coordenador..."
for nome in "${NOS[@]}"; do
    docker exec -d "$nome" bash -c "./hornet > ${nome}.log 2>&1"
    echo "    ${nome} iniciado"
    sleep 3
done
docker exec -d "$COO" bash -c "COO_PRV_KEYS=${COO_PRV_KEY} ./hornet > coo.log 2>&1"
echo "    ${COO} iniciado"

# ---------------------------------------------------------------------
# Consulta /api/v1/info de um nó: direto do host (rede bridge) ou por um
# container temporário na mesma rede (ex.: rede overlay do Swarm)
info_no() {
    local url="http://${IP[$1]}:14265/api/v1/info"
    curl -s -m 5 "$url" 2>/dev/null \
        || docker run --rm --network "$REDE" busybox:1.36 wget -qO- -T 5 "$url" 2>/dev/null
}

echo "==> Aguardando os nós sincronizarem com o coordenador (até ~3 min)..."
declare -A SAUDAVEL
for _ in $(seq 1 18); do
    sleep 10
    pendentes=0
    for nome in "${NOS[@]}"; do
        [ "${SAUDAVEL[$nome]:-}" = 1 ] && continue
        if info_no "$nome" | grep -q '"isHealthy": *true'; then
            SAUDAVEL[$nome]=1
            echo "    ${nome}: saudável ✅"
        else
            pendentes=$((pendentes + 1))
        fi
    done
    [ "$pendentes" = 0 ] && break
done

echo ""
echo "==========================================================="
echo "Tangle sem Fogbed: ${N_NOS} nó(s) + coordenador (rede ${REDE})"
for nome in "${NOS[@]}"; do
    marca="ainda não saudável ⚠️"
    [ "${SAUDAVEL[$nome]:-}" = 1 ] && marca="saudável"
    echo "  ${nome}: ${IP[$nome]}  (${marca})"
done
echo "  ${COO}: ${IP[$COO]}"
echo ""
echo "Use o IP de um nó como HORNET_IP no exec_architecture_local_continuous.py."
[ "$PUBLICAR_PORTAS" = 1 ] && echo "No host: API http://localhost:14265 | MQTT localhost:1894 | dashboard http://localhost:1881 (node0)"
echo ""
echo "Logs:"
echo "  docker exec ${NOS[0]} tail -f ${NOS[0]}.log"
echo "  docker exec ${COO} tail -f coo.log"
echo "Para derrubar tudo:"
echo "  $0 parar"
echo "==========================================================="
