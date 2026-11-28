"""
Experimento DISTRIBUÍDO nas máquinas do laboratório, controlado do seu computador por SSH.

Tudo é configurado num arquivo de cenário (veja config_exemplo.py): máquinas,
gateways (tipo e honestidade) e devices (taxa de honestidade de cada um).

Etapas do 'iniciar':
  1. verifica as máquinas (SSH, Docker, conflitos de nomes)
  2. baixa as imagens em todas
  3. monta o Docker Swarm e a rede overlay compartilhada (tcc-net)
  4. sobe a Tangle: 1 nó Hornet por máquina + coordenador na primeira
  5. para cada rodada: sobe gateways e devices, espera MINUTOS, coleta, remove
  6. derruba a Tangle e desfaz o Swarm (a menos que use --manter)

Uso (de impl/scripts/larsid/distribuido):
  python3 experimento_distribuido.py iniciar --config config_exemplo.py --senha
  python3 experimento_distribuido.py coletar --config config_exemplo.py --senha   # coleta agora (gateways no ar)
  python3 experimento_distribuido.py status  --config config_exemplo.py --senha
  python3 experimento_distribuido.py parar   --config config_exemplo.py --senha   # remove tudo e desfaz o Swarm

Recomendado rodar dentro de tmux no seu computador: o experimento roda nas máquinas,
mas este script é quem conta o tempo e coleta. Quedas curtas de SSH são toleradas
(cada comando é repetido); se cair de vez, rode 'coletar' e depois 'parar'.
"""

import argparse
import csv
import getpass
import glob
import importlib.util
import json
import os
import re
import shlex
import subprocess
import sys
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

DIR_AQUI = os.path.dirname(os.path.abspath(__file__))
DIR_LARSID = os.path.dirname(DIR_AQUI)
DIR_SCRIPTS = os.path.dirname(DIR_LARSID)
sys.path.insert(0, DIR_LARSID)
import verificar_maquinas as vm  # noqa: E402

# =====================================================================
# CONSTANTES (normalmente não precisa mexer)
# =====================================================================

REDE = "tcc-net"
SUBREDE = "10.20.0.0/16"
ROTULO = "tcc.distribuido=1"           # todos os containers do experimento levam este rótulo
IMG_HORNET = "larsid/fogbed-iota-node:v3.0.4-beta"
IMG_AUX = "busybox:1.36"               # testes de rede e coleta pela rede overlay
TEMPLATES = os.path.join(DIR_LARSID, "hornet_config")
PASTA_SAIDA = os.path.join(DIR_SCRIPTS, "resultados", "distribuido")

ZATO_PORT = "11223"
EXTRACT_ENDPOINT = "/soft-iot/reputation/task/get-data"
GATEWAY_READY_LOG = "Inscrito nos tópicos"
GATEWAY_READY_TIMEOUT = 420
DEVICE_REGISTERED_LOG = "registrado na Tangle"
DEVICE_REGISTER_TIMEOUT = 180
DEVICE_START_DELAY = 5
INTERVALO_RECURSOS = 30            # segundos entre as amostras do docker stats

# Ajustes da Tangle (mesmos do fogbed_tangle_local.py / hornet_sem_fogbed.sh)
MIN_POW_SCORE = 100
MAX_RESULTS = 50000
SNAPSHOT_DEPTH = 500
MAX_MILESTONES_TO_KEEP = 5000

TIPOS = {"honesto": 1, "malicioso": 2, "egoista": 3, "perturbador": 4}


class Erro(Exception):
    pass


def log(msg):
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


# =====================================================================
# CONFIGURAÇÃO DO CENÁRIO
# =====================================================================

def carregar_config(caminho):
    if not os.path.isabs(caminho) and not os.path.exists(caminho):
        caminho = os.path.join(DIR_AQUI, caminho)
    spec = importlib.util.spec_from_file_location("cenario", caminho)
    cfg = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cfg)
    cfg.ARQUIVO = os.path.abspath(caminho)
    # O rodar_relatorio.py usa esta variável para executar só as rodadas que faltam
    if os.environ.get("TCC_RODADAS"):
        cfg.RODADAS = int(os.environ["TCC_RODADAS"])

    erros = []
    if not cfg.MAQUINAS:
        erros.append("MAQUINAS está vazia")
    if len(set(cfg.MAQUINAS)) != len(cfg.MAQUINAS):
        erros.append("MAQUINAS tem nomes repetidos")
    for i, g in enumerate(cfg.GATEWAYS):
        if g.get("maquina") not in cfg.MAQUINAS:
            erros.append(f"gat{i}: máquina '{g.get('maquina')}' não está em MAQUINAS")
        if g.get("tipo") not in TIPOS:
            erros.append(f"gat{i}: tipo '{g.get('tipo')}' inválido (use {', '.join(TIPOS)})")
        h = g.get("honestidade", 100)
        if not (isinstance(h, (int, float)) and 0 <= h <= 100):
            erros.append(f"gat{i}: honestidade {h!r} fora de 0-100")
        devs = g.get("devices")
        if not devs or not all(isinstance(d, (int, float)) and 0 <= d <= 100 for d in devs):
            erros.append(f"gat{i}: 'devices' precisa ser uma lista de taxas entre 0 e 100")
    if not cfg.GATEWAYS:
        erros.append("GATEWAYS está vazia")
    cfg.EXPLORATION_RATE = getattr(cfg, "EXPLORATION_RATE", 0)   # cenários antigos não têm a variável
    if not (isinstance(cfg.EXPLORATION_RATE, (int, float)) and 0 <= cfg.EXPLORATION_RATE <= 100):
        erros.append(f"EXPLORATION_RATE {cfg.EXPLORATION_RATE!r} fora de 0-100")
    cfg.REP_PRIOR_WEIGHT = getattr(cfg, "REP_PRIOR_WEIGHT", 5)   # se faltar, mantém o padrão do código (5)
    if not (isinstance(cfg.REP_PRIOR_WEIGHT, (int, float)) and cfg.REP_PRIOR_WEIGHT >= 0):
        erros.append(f"REP_PRIOR_WEIGHT {cfg.REP_PRIOR_WEIGHT!r} precisa ser um número >= 0")
    # Limiares do perturbador (cenários antigos não têm as variáveis: troca única em 0.9)
    cfg.PERTURBADOR_LIMIAR_ALTO = getattr(cfg, "PERTURBADOR_LIMIAR_ALTO", 0.9)
    cfg.PERTURBADOR_LIMIAR_BAIXO = getattr(cfg, "PERTURBADOR_LIMIAR_BAIXO", None)
    alto, baixo = cfg.PERTURBADOR_LIMIAR_ALTO, cfg.PERTURBADOR_LIMIAR_BAIXO
    if not (isinstance(alto, (int, float)) and 0 < alto <= 1):
        erros.append(f"PERTURBADOR_LIMIAR_ALTO {alto!r} fora de (0, 1]")
    elif baixo is not None and not (isinstance(baixo, (int, float)) and 0 <= baixo < alto):
        erros.append(f"PERTURBADOR_LIMIAR_BAIXO {baixo!r} precisa ficar entre 0 e o limiar alto ({alto})")
    # Escolha do provedor (cenários antigos não têm as variáveis: valem os padrões do código)
    cfg.SELECTION_MODE = getattr(cfg, "SELECTION_MODE", 0)
    cfg.TRUST_THRESHOLD = getattr(cfg, "TRUST_THRESHOLD", 0.5)
    cfg.MIN_EVALUATORS = getattr(cfg, "MIN_EVALUATORS", 5)
    cfg.SELECTION_EXPONENT = getattr(cfg, "SELECTION_EXPONENT", 1)
    if cfg.SELECTION_MODE not in (0, 1):
        erros.append(f"SELECTION_MODE {cfg.SELECTION_MODE!r} inválido (use 0 ou 1)")
    if not (isinstance(cfg.TRUST_THRESHOLD, (int, float)) and 0 <= cfg.TRUST_THRESHOLD <= 1):
        erros.append(f"TRUST_THRESHOLD {cfg.TRUST_THRESHOLD!r} fora de 0-1")
    if not (isinstance(cfg.MIN_EVALUATORS, int) and cfg.MIN_EVALUATORS >= 0):
        erros.append(f"MIN_EVALUATORS {cfg.MIN_EVALUATORS!r} precisa ser um inteiro >= 0")
    elif cfg.SELECTION_MODE == 1 and cfg.GATEWAYS and cfg.MIN_EVALUATORS > len(cfg.GATEWAYS) - 1:
        erros.append(f"MIN_EVALUATORS {cfg.MIN_EVALUATORS} é maior que o número de outros gateways "
                     f"({len(cfg.GATEWAYS) - 1}): ninguém deixaria de ser novato")
    if not (isinstance(cfg.SELECTION_EXPONENT, (int, float)) and cfg.SELECTION_EXPONENT >= 0):
        erros.append(f"SELECTION_EXPONENT {cfg.SELECTION_EXPONENT!r} precisa ser um número >= 0")
    if erros:
        raise Erro("Configuração inválida:\n  - " + "\n  - ".join(erros))

    # Nomes globais (únicos no Swarm)
    cfg.NOS_HORNET = {m: f"hornet-node{k}" for k, m in enumerate(cfg.MAQUINAS)}
    cfg.LIDER = cfg.MAQUINAS[0]
    nomear_gateways(cfg.GATEWAYS)
    return cfg


def nomear_gateways(gateways):
    for i, g in enumerate(gateways):
        g["nome"] = f"gat{i}"
        g.setdefault("honestidade", 100)
        g["devices_nomes"] = [f"dev_{i}_{z}" for z in range(len(g["devices"]))]


def rodadas_completas(cfg):
    """Quantas run_* desta configuração já têm status 'completo' no meta.json."""
    base = os.path.join(PASTA_SAIDA, cfg.NOME)
    total = 0
    for meta in glob.glob(os.path.join(base, "run_*", "meta.json")):
        try:
            total += json.load(open(meta)).get("status") == "completo"
        except (OSError, json.JSONDecodeError):
            pass
    return total


def preparar_rodada(cfg):
    """Se o cenário define GATEWAYS_DA_RODADA(k), sorteia os maliciosos da k-ésima rodada completa.

    k = rodadas completas já salvas + 1. Assim, a rodada k usa a mesma semente nos três pesos,
    e uma rodada que falhou é refeita com o mesmo sorteio. Retorna k (ou None, sem sorteio).
    """
    funcao = getattr(cfg, "GATEWAYS_DA_RODADA", None)
    if not callable(funcao):
        return None
    k = rodadas_completas(cfg) + 1
    gateways = funcao(k)
    if [g["maquina"] for g in gateways] != [g["maquina"] for g in cfg.GATEWAYS]:
        raise Erro("GATEWAYS_DA_RODADA mudou a distribuição dos gateways entre as máquinas")
    nomear_gateways(gateways)
    cfg.GATEWAYS = gateways
    mal_g = sum(g["tipo"] != "honesto" for g in gateways)
    mal_d = sum(d < 100 for g in gateways for d in g["devices"])
    log(f"  Sorteio da rodada {k}: {mal_g} gateway(s) e {mal_d} device(s) maliciosos")
    return k


def resumo_config(cfg):
    print(f"Cenário '{cfg.NOME}' ({os.path.basename(cfg.ARQUIVO)}): "
          f"{cfg.RODADAS} rodada(s) x {cfg.MINUTOS} min | credibilidade modo {cfg.REP_CREDIBILITY_MODE} | "
          f"peso do device {cfg.DEVICE_REPUTATION_WEIGHT}% | exploração {cfg.EXPLORATION_RATE}% | "
          f"peso da reputação inicial {cfg.REP_PRIOR_WEIGHT}")
    if any(g["tipo"] == "perturbador" for g in cfg.GATEWAYS):
        volta = (f"volta a honesto abaixo de {cfg.PERTURBADOR_LIMIAR_BAIXO}"
                 if cfg.PERTURBADOR_LIMIAR_BAIXO is not None else "sem volta a honesto")
        print(f"Perturbador: malicioso acima de {cfg.PERTURBADOR_LIMIAR_ALTO} | {volta}")
    if cfg.SELECTION_MODE == 1:
        print(f"Seleção probabilística: novatos em {cfg.EXPLORATION_RATE}% das escolhas | "
              f"limiar {cfg.TRUST_THRESHOLD} | mínimo de {cfg.MIN_EVALUATORS} avaliadores | "
              f"expoente {cfg.SELECTION_EXPONENT}")
    else:
        print(f"Seleção: melhor do ranking (exploração entre conjunta >= {cfg.TRUST_THRESHOLD})")
    for m in cfg.MAQUINAS:
        extra = "  (líder do Swarm + coordenador)" if m == cfg.LIDER else ""
        print(f"  {m}: {cfg.NOS_HORNET[m]}{extra}")
        for g in cfg.GATEWAYS:
            if g["maquina"] == m:
                hon = f" {g['honestidade']}%" if g["tipo"] in ("malicioso", "perturbador") else ""
                print(f"    {g['nome']:<6} {g['tipo']}{hon:<5}  devices: {g['devices']}")
    print()


# =====================================================================
# SSH
# =====================================================================

def _ssh_uma_vez(maquina, comando, entrada, timeout, binario):
    env = None
    if vm.USAR_SENHA:
        cmd = ["ssh", *vm.OPCOES_SSH, "-o", "NumberOfPasswordPrompts=1", maquina, comando]
        env = dict(os.environ, SSH_ASKPASS=vm.SCRIPT_ASKPASS, SSH_ASKPASS_REQUIRE="force",
                   DISPLAY=os.environ.get("DISPLAY", ":0"))
    else:
        cmd = ["ssh", *vm.OPCOES_SSH, "-o", "BatchMode=yes", maquina, comando]
    return subprocess.run(cmd, input=entrada, capture_output=True, text=not binario,
                          timeout=timeout, env=env, start_new_session=True)


def ssh(maquina, comando, entrada=None, timeout=120, binario=False, tentativas=3):
    """Roda um comando por SSH, repetindo em caso de falha de conexão (código 255) ou timeout."""
    for t in range(1, tentativas + 1):
        try:
            proc = _ssh_uma_vez(maquina, comando, entrada, timeout, binario)
        except subprocess.TimeoutExpired:
            if t == tentativas:
                raise Erro(f"{maquina}: SSH sem resposta em {timeout} s ({comando[:80]}...)")
            log(f"  {maquina}: SSH sem resposta, tentando de novo ({t}/{tentativas})...")
            continue
        if proc.returncode == 255 and t < tentativas:
            log(f"  {maquina}: falha de conexão SSH, tentando de novo em 10 s ({t}/{tentativas})...")
            time.sleep(10)
            continue
        return proc
    return proc


def rodar(maquina, comando, entrada=None, timeout=120, binario=False, msg=None):
    """Como ssh(), mas gera Erro se o comando falhar."""
    proc = ssh(maquina, comando, entrada=entrada, timeout=timeout, binario=binario)
    if proc.returncode != 0:
        saida = proc.stderr if not binario else proc.stderr.decode(errors="replace")
        raise Erro(f"{maquina}: {msg or comando[:80]} falhou:\n{saida.strip()[-1500:]}")
    return proc.stdout


def em_paralelo(funcao, itens):
    with ThreadPoolExecutor(max_workers=min(22, max(1, len(itens)))) as ex:
        return list(ex.map(funcao, itens))


def ip_overlay(maquina, container):
    return rodar(maquina, f"docker inspect -f '{{{{(index .NetworkSettings.Networks \"{REDE}\").IPAddress}}}}' {container}",
                 msg=f"IP de {container}").strip()


# =====================================================================
# 1. VERIFICAÇÃO E IMAGENS
# =====================================================================

PADRAO_NOMES = re.compile(r"^(gat\d+|dev_\d+_\d+|hornet-node\d+|hornet-coo)$")


def verificar_maquinas(cfg):
    log("[1/6] Verificando as máquinas...")
    resultados = em_paralelo(vm.verificar_maquina, cfg.MAQUINAS)
    problemas = []
    for r in resultados:
        m = r["maquina"]
        if r["ssh"] != "ok":
            problemas.append(f"{m}: SSH falhou ({r.get('erro')})")
            continue
        if r.get("docker") != "sim":
            problemas.append(f"{m}: sem acesso ao Docker")
            continue
        conflitos = [c["nome"] for c in r["containers"] if PADRAO_NOMES.match(c["nome"])]
        if conflitos:
            problemas.append(f"{m}: já tem containers com nomes do experimento: {', '.join(conflitos)} "
                             "(rode 'parar' ou o remover_containers.py)")
        outros = [c["nome"] for c in r["containers"] if not c["projeto"]]
        print(f"    {m}: ok | carga {r.get('load', '?').split(' ')[0]} | usuários {r.get('usuarios', '?')} | "
              f"Swarm {r.get('swarm')}" + (f" | containers de outras pessoas: {', '.join(outros)}" if outros else ""))
    if problemas:
        raise Erro("Máquinas com problema:\n  - " + "\n  - ".join(problemas))


def baixar_imagens(cfg):
    log("[2/6] Baixando as imagens em todas as máquinas (pode demorar na primeira vez)...")
    imagens = [cfg.IMG_GATEWAY, cfg.IMG_DEVICE, IMG_HORNET, IMG_AUX]

    def baixar(m):
        inicio = time.time()
        for img in imagens:
            rodar(m, f"docker pull -q {shlex.quote(img)} >/dev/null", timeout=1800, msg=f"docker pull {img}")
        return m, time.time() - inicio

    for m, dur in em_paralelo(baixar, cfg.MAQUINAS):
        print(f"    {m}: ok ({dur:.0f} s)")


def diferenca_relogios(cfg):
    """Diferença do relógio de cada máquina em relação a este computador (s)."""
    def medir(m):
        antes = time.time()
        saida = ssh(m, "date +%s.%N").stdout.strip()
        depois = time.time()
        try:
            return m, round(float(saida) - (antes + depois) / 2, 2)
        except ValueError:
            return m, None
    return dict(em_paralelo(medir, cfg.MAQUINAS))


# =====================================================================
# 2. SWARM E REDE OVERLAY
# =====================================================================

def estado_swarm(m):
    return ssh(m, "docker info -f '{{.Swarm.LocalNodeState}} {{.Swarm.ControlAvailable}}'").stdout.strip()


def montar_swarm(cfg):
    log(f"[3/6] Montando o Swarm (líder: {cfg.LIDER}) e a rede {REDE}...")
    estados = dict(em_paralelo(lambda m: (m, estado_swarm(m)), cfg.MAQUINAS))

    if all(e.startswith("inactive") for e in estados.values()):
        ip_lider = ssh(cfg.LIDER, "ip -4 route get 1.1.1.1 2>/dev/null | sed -n 's/.* src \\([0-9.]*\\).*/\\1/p'").stdout.strip()
        if not ip_lider:
            ip_lider = ssh(cfg.LIDER, "hostname -I | awk '{print $1}'").stdout.strip()
        rodar(cfg.LIDER, f"docker swarm init --advertise-addr {ip_lider} >/dev/null", msg="docker swarm init")
        token = rodar(cfg.LIDER, "docker swarm join-token -q worker").strip()
        print(f"    Swarm criado em {cfg.LIDER} ({ip_lider})")

        def entrar(m):
            rodar(m, f"timeout 60 docker swarm join --token {token} {ip_lider}:2377 >/dev/null",
                  timeout=90, msg="docker swarm join (porta 2377 bloqueada?)")
            return m
        for m in em_paralelo(entrar, cfg.MAQUINAS[1:]):
            print(f"    {m} entrou no Swarm")
    elif estados[cfg.LIDER] == "active true" and all(e.startswith("active") for e in estados.values()):
        print("    Swarm já montado nestas máquinas: reaproveitando.")
    else:
        raise Erro("Estado do Swarm inesperado (alguma máquina já está em outro Swarm?):\n  "
                   + "\n  ".join(f"{m}: {e}" for m, e in estados.items())
                   + "\n  Se for um Swarm deste experimento que ficou pela metade, rode 'parar'.")

    existe = ssh(cfg.LIDER, f"docker network inspect {REDE} >/dev/null 2>&1 && echo sim").stdout.strip()
    if existe != "sim":
        rodar(cfg.LIDER, f"docker network create -d overlay --attachable --subnet {SUBREDE} {REDE} >/dev/null",
              msg="criar rede overlay")
        print(f"    Rede {REDE} criada ({SUBREDE})")
    else:
        print(f"    Rede {REDE} já existe")


def desfazer_swarm(cfg):
    log("Desfazendo o Swarm...")
    ssh(cfg.LIDER, f"docker network rm {REDE} >/dev/null 2>&1; true")

    def sair(m):
        ssh(m, "docker swarm leave >/dev/null 2>&1; true")
        return m
    for m in em_paralelo(sair, cfg.MAQUINAS[1:]):
        print(f"    {m} saiu do Swarm")
    ssh(cfg.LIDER, "docker swarm leave --force >/dev/null 2>&1; true")
    print(f"    {cfg.LIDER} desfez o Swarm")


# =====================================================================
# 3. TANGLE (1 nó por máquina + coordenador na líder)
# =====================================================================

def gerar_config_hornet(modelo, nome, coo_pub_key, total_nos, coo_intervalo=None):
    """Mesmos ajustes do patch_hornet_templates() do fogbed_tangle_local.py."""
    with open(os.path.join(TEMPLATES, modelo), encoding="utf-8") as f:
        cfg = json.load(f)
    cfg.setdefault("protocol", {})["minPoWScore"] = MIN_POW_SCORE
    cfg["protocol"]["publicKeyRanges"][0]["key"] = coo_pub_key
    cfg.setdefault("restAPI", {}).setdefault("limits", {})["maxResults"] = MAX_RESULTS
    cfg.setdefault("snapshots", {})["depth"] = SNAPSHOT_DEPTH
    node_cfg = cfg.setdefault("node", {})
    enabled = node_cfg.setdefault("enablePlugins", [])
    disabled = node_cfg.setdefault("disablePlugins", [])
    for plugin in ("Autopeering", "P2PDiscovery", "VersionCheck"):
        if plugin in enabled:
            enabled.remove(plugin)
        if plugin not in disabled:
            disabled.append(plugin)
    cfg.setdefault("db", {})["autoRevalidation"] = True
    cfg.setdefault("tangle", {})["milestoneTimeout"] = "300s"
    cfg["pruning"] = {
        "milestones": {"enabled": True, "maxMilestonesToKeep": MAX_MILESTONES_TO_KEEP},
        "size": {"enabled": True, "targetSize": "2GB", "thresholdPercentage": 10.0, "cooldownTime": "5m"},
        "pruneReceipts": False,
    }
    cm = cfg.setdefault("p2p", {}).setdefault("connectionManager", {})
    cm["highWatermark"] = max(int(cm.get("highWatermark", 10)), total_nos + 5)
    cm["lowWatermark"] = max(int(cm.get("lowWatermark", 5)), total_nos)
    node_cfg["alias"] = nome
    if coo_intervalo:
        cfg["coordinator"]["interval"] = coo_intervalo
    return json.dumps(cfg, indent=2)


def campo(texto, chave):
    for linha in texto.splitlines():
        partes = linha.split(":", 1)
        if len(partes) == 2 and chave in partes[0]:
            return partes[1].strip()
    return ""


def subir_tangle(cfg):
    log(f"[4/6] Subindo a Tangle: {len(cfg.MAQUINAS)} nó(s) + coordenador em {cfg.LIDER}...")
    # (máquina, container) de todos os nós; o coordenador fica na líder
    nos = [(m, cfg.NOS_HORNET[m]) for m in cfg.MAQUINAS] + [(cfg.LIDER, "hornet-coo")]
    coo = (cfg.LIDER, "hornet-coo")

    def criar(item):
        m, nome = item
        extra = "-e COO_PRV_KEYS=''" if nome == "hornet-coo" else ""
        rodar(m, f"docker run -d --name {nome} --hostname {nome} --label {ROTULO} --network {REDE} "
                 f"--log-opt max-size=50m --log-opt max-file=3 {extra} {IMG_HORNET} tail -f /dev/null >/dev/null",
              msg=f"criar {nome}")
        return nome, ip_overlay(m, nome)
    ips = dict(em_paralelo(criar, nos))
    for m, nome in nos:
        print(f"    {nome:<13} {m}  {ips[nome]}")

    # Chave do coordenador
    chave = rodar(coo[0], f"docker exec {coo[1]} bash -c 'mkdir -p /app/coo-state && ./hornet tool ed25519-key | tee coo-milestones-key-pair.txt'")
    coo_prv, coo_pub = campo(chave, "private key"), campo(chave, "public key")
    if not coo_prv or not coo_pub:
        raise Erro(f"Não consegui ler a chave do coordenador:\n{chave}")

    # config.json e identidade P2P de cada nó
    def configurar(item):
        m, nome = item
        modelo = "config-coo.json" if nome == "hornet-coo" else "config-node.json"
        conteudo = gerar_config_hornet(modelo, nome, coo_pub, len(nos),
                                       cfg.COO_INTERVALO if nome == "hornet-coo" else None)
        rodar(m, f"docker exec -i {nome} sh -c 'cat > /app/config.json'", entrada=conteudo, msg=f"config de {nome}")
        ident = rodar(m, f"docker exec {nome} bash -c './hornet tool p2pidentity-gen | tee {nome}.identity.txt'")
        peer = campo(ident, "PeerID")
        if not peer:
            raise Erro(f"PeerID de {nome} não encontrado:\n{ident}")
        return nome, peer
    peers = dict(em_paralelo(configurar, nos))

    # Peering: cada nó conhece todos os outros
    def peering(item):
        m, nome = item
        lista = [{"alias": o, "multiAddress": f"/ip4/{ips[o]}/tcp/15600/p2p/{peers[o]}"}
                 for _, o in nos if o != nome]
        rodar(m, f"docker exec -i {nome} sh -c 'cat > /app/peering.json'",
              entrada=json.dumps({"peers": lista}, indent=2), msg=f"peering de {nome}")
    em_paralelo(peering, nos)

    # Snapshot inicial: gerado no coordenador e copiado para os nós
    chave_mint = rodar(coo[0], f"docker exec {coo[1]} ./hornet tool ed25519-key")
    mint = campo(chave_mint, "ed25519 address")
    rodar(coo[0], f"docker exec {coo[1]} bash -c 'mkdir -p /app/snapshots/private-tangle && "
                  f"./hornet tool snap-gen --networkID private-tangle --mintAddress {mint} "
                  f"--treasuryAllocation 1000000000 --outputPath /app/snapshots/private-tangle/full_snapshot.bin "
                  f"> snap-gen.log 2>&1'", msg="gerar snapshot")
    snapshot = rodar(coo[0], f"docker exec {coo[1]} cat /app/snapshots/private-tangle/full_snapshot.bin",
                     binario=True, msg="ler snapshot")

    def copiar_snapshot(item):
        m, nome = item
        rodar(m, f"docker exec -i {nome} sh -c 'mkdir -p /app/snapshots/private-tangle && "
                 f"cat > /app/snapshots/private-tangle/full_snapshot.bin'",
              entrada=snapshot, binario=True, msg=f"snapshot em {nome}")
    em_paralelo(copiar_snapshot, [n for n in nos if n != coo])
    print(f"    Configuração, identidades, peering e snapshot ({len(snapshot)} bytes) prontos")

    # Bootstrap do coordenador
    rodar(coo[0], f"docker exec -d {coo[1]} bash -c 'COO_PRV_KEYS={coo_prv} ./hornet --cooBootstrap "
                  f"--cooStartIndex 0 > coo.bootstrap.log 2>&1'")
    for _ in range(45):
        time.sleep(2)
        if ssh(coo[0], f"docker exec {coo[1]} grep -q 'milestone issued (1)' coo.bootstrap.log").returncode == 0:
            break
    else:
        saida = ssh(coo[0], f"docker exec {coo[1]} tail -n 30 coo.bootstrap.log").stdout
        raise Erro(f"Bootstrap do coordenador não confirmado em 90 s:\n{saida}")
    # O padrão começa em "./hornet" para não casar com o próprio "bash -c" do pkill
    ssh(coo[0], f"docker exec {coo[1]} pkill -f '^\\./hornet --cooBootstrap'; "
                f"docker exec {coo[1]} rm -f /app/coo.bootstrap.container; sleep 5")
    print("    Coordenador bootstrapado")

    # Inicia os nós e por último o coordenador
    em_paralelo(lambda item: rodar(item[0], f"docker exec -d {item[1]} bash -c './hornet > {item[1]}.log 2>&1'"),
                [n for n in nos if n != coo])
    time.sleep(3)
    rodar(coo[0], f"docker exec -d {coo[1]} bash -c 'COO_PRV_KEYS={coo_prv} ./hornet > coo.log 2>&1'")

    # Espera cada nó ficar saudável (consulta pela rede overlay, de dentro da própria máquina)
    print("    Aguardando os nós sincronizarem (até ~4 min)...")
    pendentes = [(m, cfg.NOS_HORNET[m]) for m in cfg.MAQUINAS]
    fim = time.time() + 240
    def saudavel(item):
        m, nome = item
        saida = ssh(m, f"docker run --rm --network {REDE} {IMG_AUX} wget -qO- -T 5 "
                       f"http://{ips[nome]}:14265/api/v1/info 2>/dev/null").stdout
        return item, bool(re.search(r'"isHealthy":\s*true', saida))

    while pendentes and time.time() < fim:
        time.sleep(15)
        resultados = em_paralelo(saudavel, pendentes)
        for item, ok in resultados:
            if ok:
                print(f"    {item[1]} ({item[0]}): saudável")
        pendentes = [item for item, ok in resultados if not ok]
    if pendentes:
        print("    Aviso: ainda não saudáveis: " + ", ".join(f"{n} ({m})" for m, n in pendentes)
              + ". Seguindo; confira com 'status'.")
    return {cfg.NOS_HORNET[m]: ips[cfg.NOS_HORNET[m]] for m in cfg.MAQUINAS} | {"hornet-coo": ips["hornet-coo"]}


def ips_tangle(cfg):
    """IPs dos nós Hornet já em execução (para reaproveitar entre rodadas ou após queda)."""
    return {cfg.NOS_HORNET[m]: ip_overlay(m, cfg.NOS_HORNET[m]) for m in cfg.MAQUINAS}


# =====================================================================
# 4. GATEWAYS E DEVICES
# =====================================================================

def env_gateway(cfg, g, hornet_ip):
    """Mesmas variáveis do exec_architecture_local_continuous.py."""
    return {
        "Zato_Dashboard_Password": "123456",
        "ZATO_SSH_PASSWORD": "123456",
        "Zato_IDE_Password": "123456",
        "Zato_Log_Env_Details": "true",
        "Zato_SAVE_DATA_ENABLED": "True",
        "Zato_COLLECTION_TIME": "2",
        "Zato_PUBLISH_TIME": "6",
        "Zato_AGGREGATION_WINDOW_MINUTES": "10",
        "Zato_DATA_RETENTION_SECONDS": "1200",
        "API_PORT": "3000",
        "TANGLE_NODE_URL": hornet_ip,
        "TANGLE_NODE_PORT": "14265",
        "Zato_TANGLE_API_IP": "127.0.0.1",
        "Zato_TANGLE_API_PORT": "3000",
        "Zato_DLT_MQTT_IP": hornet_ip,
        "Zato_DLT_MQTT_PORT": "1883",
        "Zato_DLT_MQTT_INDEXES": "SVC_DISCOVERY",
        "Zato_NODE_TYPE": str(TIPOS[g["tipo"]]),
        "Zato_HONESTY_RATE": str(g["honestidade"]),
        "Zato_REP_CREDIBILITY_MODE": str(cfg.REP_CREDIBILITY_MODE),
        "Zato_DEVICE_REPUTATION_WEIGHT": str(cfg.DEVICE_REPUTATION_WEIGHT),
        "Zato_EXPLORATION_RATE": str(cfg.EXPLORATION_RATE),
        "Zato_REP_PRIOR_WEIGHT": str(cfg.REP_PRIOR_WEIGHT),
        "Zato_SELECTION_MODE": str(cfg.SELECTION_MODE),
        "Zato_TRUST_THRESHOLD": str(cfg.TRUST_THRESHOLD),
        "Zato_MIN_EVALUATORS": str(cfg.MIN_EVALUATORS),
        "Zato_SELECTION_EXPONENT": str(cfg.SELECTION_EXPONENT),
        "Zato_DISTURBING_HIGH_THRESHOLD": str(cfg.PERTURBADOR_LIMIAR_ALTO),
        "Zato_DISTURBING_LOW_THRESHOLD": "" if cfg.PERTURBADOR_LIMIAR_BAIXO is None else str(cfg.PERTURBADOR_LIMIAR_BAIXO),
        "Zato_GROUP": "cloud/c1",
    }


def por_maquina(cfg):
    return {m: [g for g in cfg.GATEWAYS if g["maquina"] == m] for m in cfg.MAQUINAS}


def remover_gateways_devices(cfg):
    def remover(m):
        nomes = [n for g in cfg.GATEWAYS if g["maquina"] == m for n in [g["nome"], *g["devices_nomes"]]]
        if nomes:
            ssh(m, "docker rm -f " + " ".join(nomes) + " >/dev/null 2>&1; true")
    em_paralelo(remover, cfg.MAQUINAS)


def contar_no_log(m, nomes, texto):
    """Quantas vezes `texto` aparece no log de cada container da máquina m."""
    script = "; ".join(f"echo \"{n} $(docker logs {n} 2>&1 | grep -c {shlex.quote(texto)})\"" for n in nomes)
    saida = ssh(m, script).stdout
    contagem = {}
    for linha in saida.splitlines():
        partes = linha.split()
        if len(partes) == 2 and partes[1].isdigit():
            contagem[partes[0]] = int(partes[1])
    return contagem


def aguardar_logs(cfg, minimo_por_gateway, texto, timeout, rotulo):
    fim = time.time() + timeout
    pendentes = {g["nome"]: g for g in cfg.GATEWAYS}
    while pendentes and time.time() < fim:
        time.sleep(10)
        maquinas = {g["maquina"] for g in pendentes.values()}

        def checar(m):
            return contar_no_log(m, [n for n, g in pendentes.items() if g["maquina"] == m], texto)
        for contagem in em_paralelo(checar, sorted(maquinas)):
            for nome, qtd in contagem.items():
                if nome in pendentes and qtd >= minimo_por_gateway(pendentes[nome]):
                    del pendentes[nome]
        if pendentes:
            print(f"    [{rotulo}] aguardando {', '.join(sorted(pendentes))} ({int(fim - time.time())} s)", flush=True)
    if pendentes:
        raise Erro(f"'{texto}' não apareceu no log de {', '.join(sorted(pendentes))} em {timeout} s")


def subir_gateways_devices(cfg, ips):
    log("  Iniciando os gateways...")

    def iniciar(m):
        hornet_ip = ips[cfg.NOS_HORNET[m]]
        for g in por_maquina(cfg)[m]:
            env = " ".join(f"-e {shlex.quote(f'{k}={v}')}" for k, v in env_gateway(cfg, g, hornet_ip).items())
            rodar(m, f"docker run -d --name {g['nome']} --hostname {g['nome']} --label {ROTULO} "
                     f"--network {REDE} --log-opt max-size=50m --log-opt max-file=3 --entrypoint bash {env} "
                     f"{shlex.quote(cfg.IMG_GATEWAY)} -c 'sleep 10 && /usr/local/bin/entrypoint.sh' >/dev/null",
                  msg=f"iniciar {g['nome']}")
        return m
    em_paralelo(iniciar, cfg.MAQUINAS)
    for g in cfg.GATEWAYS:
        print(f"    {g['nome']:<6} {g['maquina']}  {g['tipo']} ({g['honestidade']}%)  IP {ip_overlay(g['maquina'], g['nome'])}")

    log("  Aguardando os gateways ficarem prontos...")
    aguardar_logs(cfg, lambda g: 1, GATEWAY_READY_LOG, GATEWAY_READY_TIMEOUT, "gateways")

    log("  Iniciando os devices...")

    def iniciar_devices(m):
        for g in por_maquina(cfg)[m]:
            for nome, taxa in zip(g["devices_nomes"], g["devices"]):
                # Na rede overlay o nome do gateway já resolve (sem --link)
                rodar(m, f"docker run -d --name {nome} --label {ROTULO} --network {REDE} "
                         f"--log-opt max-size=10m -e BROKER_IP={g['nome']} -e BROKER_PORT=1883 "
                         f"-e SUCCESS_RATE={taxa} {shlex.quote(cfg.IMG_DEVICE)} "
                         f"bash -c 'sleep {DEVICE_START_DELAY}; python -m app.main; tail -f /dev/null' >/dev/null",
                      msg=f"iniciar {nome}")
    em_paralelo(iniciar_devices, cfg.MAQUINAS)

    log("  Aguardando o registro dos devices na Tangle...")
    aguardar_logs(cfg, lambda g: len(g["devices"]), DEVICE_REGISTERED_LOG, DEVICE_REGISTER_TIMEOUT, "devices")


def containers_parados(cfg):
    """Lista gateways/devices do experimento que não estão rodando."""
    def checar(m):
        esperados = [n for g in cfg.GATEWAYS if g["maquina"] == m for n in [g["nome"], *g["devices_nomes"]]]
        rodando = set(rodar(m, "docker ps --format '{{.Names}}'", msg="listar containers").split())
        return [f"{n} ({m})" for n in esperados if n not in rodando]
    return [x for lista in em_paralelo(checar, cfg.MAQUINAS) for x in lista]


# =====================================================================
# 5. COLETA
# =====================================================================

# =====================================================================
# RECURSOS (docker stats durante a rodada)
# =====================================================================

COLUNAS_RECURSOS = ["t_s", "maquina", "container", "papel", "cpu_pct", "mem_mb", "mem_pct",
                    "rede_rx_mb", "rede_tx_mb", "disco_leitura_mb", "disco_escrita_mb"]
FATOR_MB = {"b": 1e-6, "kb": 1e-3, "kib": 1024 / 1e6, "mb": 1, "mib": 1024 ** 2 / 1e6,
            "gb": 1e3, "gib": 1024 ** 3 / 1e6, "tb": 1e6, "tib": 1024 ** 4 / 1e6}


def _para_mb(texto):
    """'512MiB' -> 536.87 | '3.2kB' -> 0.0032 (MB decimal)."""
    m = re.match(r"\s*([\d.]+)\s*([a-zA-Z]+)", texto or "")
    if not m:
        return None
    return round(float(m.group(1)) * FATOR_MB.get(m.group(2).lower(), float("nan")), 3)


def _par_mb(texto):
    """'3.2MB / 2.9MB' -> (3.2, 2.9)"""
    partes = (texto or "").split("/")
    return (_para_mb(partes[0]), _para_mb(partes[1])) if len(partes) == 2 else (None, None)


def papel_container(nome):
    if nome.startswith("gat"):
        return "gateway"
    if nome.startswith("dev_"):
        return "device"
    if nome == "hornet-coo":
        return "coordenador"
    return "tangle" if nome.startswith("hornet-node") else "outro"


class ColetorRecursos:
    """Roda o docker stats em todas as máquinas a cada INTERVALO_RECURSOS segundos, em segundo plano.
    Mede todos os containers: os que não têm o rótulo ROTULO entram com papel "externo" e são
    avisados no terminal na primeira vez que aparecem. Também registra a carga de cada máquina
    (/proc/loadavg), que inclui processos fora do Docker. t_s é contado no relógio deste computador."""

    def __init__(self, cfg):
        self.cfg = cfg
        self.amostras = []
        self.carga = []                      # {t_s, maquina, load_1m, nucleos_ocupados_pct}
        self.externos = defaultdict(dict)    # maquina -> {container: t_s em que apareceu}
        self.falhas = 0
        self.inicio = time.time()
        self._parar = threading.Event()
        self._thread = threading.Thread(target=self._laco, daemon=True)

    def iniciar(self):
        self._thread.start()
        return self

    def parar(self):
        self._parar.set()
        self._thread.join(timeout=120)

    def _medir(self, m):
        # 1ª linha: load average | 2ª: IDs dos containers do experimento | depois: stats de todos
        cmd = (f"cut -d' ' -f1 /proc/loadavg; "
               f"echo $(docker ps -q --no-trunc --filter label={ROTULO}); "
               f"ids=$(docker ps -q); "
               f"[ -z \"$ids\" ] || docker stats --no-stream --format '{{{{json .}}}}' $ids")
        try:
            proc = ssh(m, cmd, timeout=60, tentativas=1)
        except Erro:
            return m, None
        if proc.returncode != 0:
            return m, None
        saida = proc.stdout.splitlines()
        if len(saida) < 2:
            return m, None
        try:
            load = float(saida[0])
        except ValueError:
            load = None
        nossos = saida[1].split()
        linhas = []
        for linha in saida[2:]:
            try:
                linhas.append(json.loads(linha))
            except json.JSONDecodeError:
                pass
        return m, (load, nossos, linhas)

    def _laco(self):
        while not self._parar.is_set():
            t = round(time.time() - self.inicio)
            for m, medida in em_paralelo(self._medir, self.cfg.MAQUINAS):
                if medida is None:
                    self.falhas += 1
                    continue
                load, nossos, linhas = medida
                nucleos = getattr(self.cfg, "NUCLEOS", {}).get(m)
                self.carga.append({"t_s": t, "maquina": m, "load_1m": load,
                                   "nucleos_ocupados_pct": round(100 * load / nucleos, 1)
                                   if load is not None and nucleos else None})
                for d in linhas:
                    nome = d.get("Name", "")
                    do_experimento = any(i.startswith(d.get("ID", "?")) for i in nossos)
                    papel = papel_container(nome) if do_experimento else "externo"
                    if papel == "externo" and nome not in self.externos[m]:
                        self.externos[m][nome] = t
                        log(f"  [!] Container de fora do experimento em {m}: {nome} "
                            f"(CPU {d.get('CPUPerc', '?')}, memória {(d.get('MemUsage') or '?').split('/')[0].strip()})")
                    rx, tx = _par_mb(d.get("NetIO"))
                    lido, escrito = _par_mb(d.get("BlockIO"))
                    self.amostras.append({
                        "t_s": t, "maquina": m, "container": nome, "papel": papel,
                        "cpu_pct": d.get("CPUPerc", "").rstrip("%"),
                        "mem_mb": _para_mb((d.get("MemUsage") or "").split("/")[0]),
                        "mem_pct": d.get("MemPerc", "").rstrip("%"),
                        "rede_rx_mb": rx, "rede_tx_mb": tx,
                        "disco_leitura_mb": lido, "disco_escrita_mb": escrito,
                    })
            self._parar.wait(INTERVALO_RECURSOS)


def nucleos_maquinas(cfg):
    def medir(m):
        proc = ssh(m, "nproc")
        return m, int(proc.stdout.strip()) if proc.returncode == 0 and proc.stdout.strip().isdigit() else None
    return dict(em_paralelo(medir, cfg.MAQUINAS))


def proxima_pasta(cfg):
    base = os.path.join(PASTA_SAIDA, cfg.NOME)
    os.makedirs(base, exist_ok=True)
    while True:
        nums = [int(m.group(1)) for d in os.listdir(base) if (m := re.fullmatch(r"run_(\d+)", d))]
        caminho = os.path.join(base, f"run_{max(nums, default=0) + 1}")
        try:
            os.makedirs(caminho)
            return caminho
        except FileExistsError:
            continue


def coletar(cfg, inicio=None, fim=None, extra_meta=None, recursos=None):
    pasta = proxima_pasta(cfg)
    log(f"  Coletando dados para {pasta} ...")

    def coletar_gateway(g):
        m, nome = g["maquina"], g["nome"]
        info = {"maquina": m, "config": {k: g[k] for k in ("tipo", "honestidade", "devices")}}
        # Coleta pela rede overlay, de um container temporário na mesma máquina do gateway
        url = f"http://{nome}:{ZATO_PORT}{EXTRACT_ENDPOINT}"
        for t in range(1, 4):
            proc = ssh(m, f"docker run --rm --network {REDE} {IMG_AUX} wget -qO- -T 60 {url}", timeout=180)
            try:
                info["dados"] = json.loads(proc.stdout)
                info["status"] = "sucesso"
                break
            except json.JSONDecodeError:
                info["status"] = "falha"
                info["erro"] = (proc.stderr or proc.stdout).strip()[-300:]
                time.sleep(10)
        logs = ssh(m, f"docker logs {nome}", timeout=300, binario=True)
        with open(os.path.join(pasta, f"{nome}.log"), "wb") as f:
            f.write(logs.stdout + logs.stderr)

        historico = (info.get("dados") or {}).get("data", {}).get("requests_history") or []
        if historico:
            colunas = []
            for linha in historico:
                colunas += [k for k in linha if k not in colunas]
            with open(os.path.join(pasta, f"{nome}_requests.csv"), "w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=colunas)
                w.writeheader()
                w.writerows(historico)
        elif info["status"] == "sucesso":
            info["aviso"] = "requests_history vazio"
        print(f"    {nome:<6} ({m}): {info['status']}  {len(historico)} requisições"
              + (f"  [{info.get('erro', '')}]" if info["status"] != "sucesso" else ""))
        return nome, info

    resultados = dict(em_paralelo(coletar_gateway, cfg.GATEWAYS))
    with open(os.path.join(pasta, "dados_consolidados.json"), "w", encoding="utf-8") as f:
        json.dump({"data_extracao": datetime.now().isoformat(), "total_gateways": len(cfg.GATEWAYS),
                   "gateways": resultados}, f, ensure_ascii=False, indent=2)

    status = "completo" if all(r["status"] == "sucesso" for r in resultados.values()) else "parcial"
    # Se este computador suspender durante a rodada, os gateways seguem rodando e a rodada
    # passa muito dos MINUTOS previstos (requisições a mais, recursos sem amostras): descarta.
    if inicio and fim and status == "completo":
        duracao = (fim - inicio).total_seconds() / 60
        if duracao > cfg.MINUTOS + 2:
            status = "tempo_excedido"
            log(f"  [!] A rodada durou {duracao:.1f} min (previstos {cfg.MINUTOS}): este computador "
                "provavelmente suspendeu. Ela não conta como completa e será refeita.")

    info_recursos = None
    if recursos is not None:
        with open(os.path.join(pasta, "recursos.csv"), "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=COLUNAS_RECURSOS)
            w.writeheader()
            w.writerows(recursos.amostras)
        with open(os.path.join(pasta, "carga.csv"), "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=["t_s", "maquina", "load_1m", "nucleos_ocupados_pct"])
            w.writeheader()
            w.writerows(recursos.carga)
        cargas = [c["nucleos_ocupados_pct"] for c in recursos.carga if c["nucleos_ocupados_pct"] is not None]
        externos = {m: v for m, v in recursos.externos.items() if v}
        info_recursos = {"intervalo_s": INTERVALO_RECURSOS, "linhas": len(recursos.amostras),
                         "medicoes_que_falharam": recursos.falhas,
                         "containers_externos": externos,   # maquina -> {container: t_s em que apareceu}
                         "carga_max_pct_nucleos": max(cargas, default=None)}
        print(f"    recursos.csv: {len(recursos.amostras)} linhas ({recursos.falhas} medição(ões) falharam)")
        if externos:
            print("    [!] Containers de fora do experimento durante a rodada: "
                  + "; ".join(f"{m}: {', '.join(v)}" for m, v in externos.items()))
        else:
            print("    Nenhum container de fora do experimento durante a rodada.")
    meta = {
        "experimento": cfg.NOME,
        "arquivo_config": os.path.basename(cfg.ARQUIVO),
        "status": status,
        "inicio": inicio.isoformat() if inicio else None,
        "fim": fim.isoformat() if fim else None,
        "duracao_minutos": cfg.MINUTOS,
        "maquinas": cfg.MAQUINAS,
        "rep_credibility_mode": cfg.REP_CREDIBILITY_MODE,
        "device_reputation_weight": cfg.DEVICE_REPUTATION_WEIGHT,
        "exploration_rate": cfg.EXPLORATION_RATE,
        "rep_prior_weight": cfg.REP_PRIOR_WEIGHT,
        "selection_mode": cfg.SELECTION_MODE,
        "trust_threshold": cfg.TRUST_THRESHOLD,
        "min_evaluators": cfg.MIN_EVALUATORS,
        "selection_exponent": cfg.SELECTION_EXPONENT,
        "perturbador_limiar_alto": cfg.PERTURBADOR_LIMIAR_ALTO,
        "perturbador_limiar_baixo": cfg.PERTURBADOR_LIMIAR_BAIXO,
        "img_gateway": cfg.IMG_GATEWAY,
        "img_device": cfg.IMG_DEVICE,
        "gateways": [{k: g[k] for k in ("nome", "maquina", "tipo", "honestidade", "devices")} for g in cfg.GATEWAYS],
        "coleta": {n: r["status"] for n, r in resultados.items()},
        "recursos": info_recursos,
        **(extra_meta or {}),
    }
    with open(os.path.join(pasta, "meta.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2)
    log(f"  Rodada salva em {pasta} (status: {status})")
    return pasta, status


def compactar_em_segundo_plano(pasta):
    """Compacta os logs da rodada (analise/compactar_resultados.py) sem segurar a próxima rodada.

    Roda neste computador, então não interfere nas medições das máquinas do laboratório.
    A saída vai para <rodada>/compactacao.log; se falhar, os originais ficam intactos.
    """
    script = os.path.join(DIR_SCRIPTS, "analise", "compactar_resultados.py")
    saida = open(os.path.join(pasta, "compactacao.log"), "w", encoding="utf-8")
    log(f"  Compactando os logs da rodada em segundo plano ({os.path.basename(pasta)}/compactacao.log)")
    return subprocess.Popen([sys.executable, script, pasta], stdout=saida, stderr=subprocess.STDOUT)


# =====================================================================
# 6. LIMPEZA
# =====================================================================

def remover_tudo(cfg):
    log("Removendo os containers do experimento (rótulo tcc.distribuido)...")

    def remover(m):
        ssh(m, f"docker ps -aq --filter label={ROTULO} | xargs -r docker rm -f >/dev/null; true")
        return m
    for m in em_paralelo(remover, cfg.MAQUINAS):
        print(f"    {m}: limpo")


# =====================================================================
# AÇÕES
# =====================================================================

def acao_iniciar(cfg, manter):
    resumo_config(cfg)
    verificar_maquinas(cfg)
    baixar_imagens(cfg)
    relogios = diferenca_relogios(cfg)
    print("    Diferença dos relógios em relação a este computador (s): "
          + ", ".join(f"{m} {d:+}" if d is not None else f"{m} ?" for m, d in relogios.items()))
    nucleos = nucleos_maquinas(cfg)
    cfg.NUCLEOS = nucleos   # usado pelo coletor para dar a carga em % dos núcleos
    montar_swarm(cfg)
    ips = subir_tangle(cfg)

    resumo, compactacoes = [], []
    try:
        for r in range(1, cfg.RODADAS + 1):
            log(f"[5/6] RODADA {r}/{cfg.RODADAS}")
            ordem = preparar_rodada(cfg)
            try:
                subir_gateways_devices(cfg, ips)
            except Erro as e:
                log(f"  [!] Falha ao subir a rodada: {e}")
                remover_gateways_devices(cfg)
                resumo.append((r, None, "falha_subida"))
                continue

            inicio = datetime.now()
            coletor = ColetorRecursos(cfg).iniciar()
            fim_previsto = time.time() + cfg.MINUTOS * 60
            avisados = set()
            while time.time() < fim_previsto:
                restante = fim_previsto - time.time()
                log(f"  Executando... restante {int(restante // 60):02d}:{int(restante % 60):02d}")
                time.sleep(min(60, max(1, restante)))
                try:
                    parados = set(containers_parados(cfg))
                except Erro as e:
                    log(f"  [!] Não consegui verificar os containers: {e}")
                    continue
                for p in sorted(parados - avisados):
                    log(f"  [!] Container parou: {p}")
                avisados |= parados
            fim = datetime.now()
            coletor.parar()

            pasta, status = coletar(cfg, inicio, fim, {
                "rodada": r, "tangle": ips, "diferenca_relogios_s": relogios, "nucleos_cpu": nucleos,
                "containers_que_pararam": sorted(avisados), "sorteio_rodada": ordem}, recursos=coletor)
            resumo.append((r, pasta, status))
            if status == "completo":
                compactacoes.append(compactar_em_segundo_plano(pasta))
            remover_gateways_devices(cfg)
            if r < cfg.RODADAS:
                log(f"  Pausa de {cfg.INTERVALO_ENTRE_RODADAS} s...")
                time.sleep(cfg.INTERVALO_ENTRE_RODADAS)
    except KeyboardInterrupt:
        log("Interrompido (Ctrl+C). Os gateways continuam no ar: rode 'coletar' e/ou 'parar'.")
        raise SystemExit(1)

    log("[6/6] Finalizando...")
    if any(p.poll() is None for p in compactacoes):
        log("  Esperando terminar a compactação das últimas rodadas...")
    for p in compactacoes:
        p.wait()
    if manter:
        print("    --manter: Tangle e Swarm continuam no ar (use 'parar' depois).")
    else:
        remover_tudo(cfg)
        desfazer_swarm(cfg)

    print("\n================ RESUMO ================")
    for r, pasta, status in resumo:
        print(f"  rodada {r}: {status}  {pasta or ''}")


def acao_status(cfg):
    resumo_config(cfg)
    for r in em_paralelo(vm.verificar_maquina, cfg.MAQUINAS):
        if r["ssh"] != "ok":
            print(f"  {r['maquina']}: SSH falhou ({r.get('erro')})")
            continue
        nomes = [c["nome"] for c in r["containers"] if PADRAO_NOMES.match(c["nome"])]
        print(f"  {r['maquina']}: Swarm {r.get('swarm')} | experimento: {', '.join(nomes) or 'nenhum container'}")


def main():
    ap = argparse.ArgumentParser(description="Experimento distribuído nas máquinas do laboratório.")
    ap.add_argument("acao", choices=["iniciar", "coletar", "status", "parar"])
    ap.add_argument("--config", default="config_exemplo.py", help="arquivo do cenário (padrão: config_exemplo.py)")
    ap.add_argument("--senha", action="store_true", help="pede a senha do SSH uma vez")
    ap.add_argument("--manter", action="store_true", help="no fim do 'iniciar', não derruba Tangle e Swarm")
    args = ap.parse_args()

    try:
        cfg = carregar_config(args.config)
        if args.senha and not vm.USAR_SENHA:
            os.environ["SSHPASS"] = getpass.getpass("Senha do SSH: ")
            vm.USAR_SENHA = True
        if vm.USAR_SENHA:
            vm.preparar_askpass()

        if args.acao == "iniciar":
            acao_iniciar(cfg, args.manter)
        elif args.acao == "coletar":
            coletar(cfg, extra_meta={"coleta_manual": True})
        elif args.acao == "status":
            acao_status(cfg)
        else:
            remover_tudo(cfg)
            desfazer_swarm(cfg)
    except Erro as e:
        print(f"\n[ERRO] {e}")
        print("Para limpar as máquinas: python3 experimento_distribuido.py parar --config ... --senha")
        sys.exit(1)
    except KeyboardInterrupt:
        print("\nInterrompido (Ctrl+C). O que já subiu continua nas máquinas: use 'coletar' e/ou 'parar'.")
        sys.exit(1)


if __name__ == "__main__":
    main()
