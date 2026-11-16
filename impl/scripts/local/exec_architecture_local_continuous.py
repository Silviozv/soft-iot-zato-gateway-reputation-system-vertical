#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Executa N rodadas do experimento (Gateways com API Tangle embutida e MQTT direto no Hornet + Devices),
cada uma por X minutos,
e coleta os dados de cada rodada em impl/scripts/resultados/local/run_N.

A Tangle (Hornet) NAO é iniciada aqui: suba-a antes, manualmente.

Uso:
    python3 executar_experimentos.py                      # usa os valores padrão abaixo
    python3 executar_experimentos.py --runs 30 --minutes 40
    python3 executar_experimentos.py --name "30pct_maliciosos"

Recomendado rodar dentro de tmux/screen ou com nohup (30 x 40 min = 20h+).
"""

import argparse
import csv
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime

import requests

# =====================================================================
# CONFIGURAÇÃO DO EXPERIMENTO  (edite aqui)
# =====================================================================

# IP do nó Hornet da Tangle (já em execução)
HORNET_IP = "172.17.0.3"

# Um item por gateway. O número de itens define a quantidade de gateways.
#   node_type     -> vai para Zato_NODE_TYPE
#   honesty_rate  -> vai para Zato_HONESTY_RATE
GATEWAYS = [
    {"node_type": 1, "honesty_rate": 100},
    {"node_type": 1, "honesty_rate": 100},
    {"node_type": 1, "honesty_rate": 100},
    {"node_type": 2, "honesty_rate": 30},   
]

DEVICES_PER_GATEWAY = 1

# Taxa de sucesso (0 a 100) dos devices de cada gateway -> vai para SUCCESS_RATE do device.
# Device honesto: 100. Device malicioso: < 100. Opcionalmente, use "device_success_rate"
# no item do gateway em GATEWAYS para sobrescrever este valor.
DEVICE_SUCCESS_RATE = 100

# Uso da credibilidade no cálculo da reputação -> vai para Zato_REP_CREDIBILITY_MODE
#   0 = sem credibilidade | 1 = credibilidade no momento da avaliação | 2 = credibilidade atual
REP_CREDIBILITY_MODE = 2

# Peso (%) da reputação do device na reputação conjunta -> vai para Zato_DEVICE_REPUTATION_WEIGHT
# O gateway fica com o restante: 20 -> device 20% e gateway 80%.
DEVICE_REPUTATION_WEIGHT = 50

# Exploração na escolha do provedor (%) -> vai para Zato_EXPLORATION_RATE
# Adaptação da seleção probabilística do EigenTrust: nessa porcentagem das requisições, o provedor
# é sorteado entre os demais candidatos com reputação conjunta >= 0,5. 0 = sempre o melhor do ranking.
EXPLORATION_RATE = 10

# Escolha do provedor -> Zato_SELECTION_MODE, Zato_TRUST_THRESHOLD, Zato_MIN_EVALUATORS, Zato_SELECTION_EXPONENT
# 0 = melhor do ranking | 1 = probabilística (novatos em EXPLORATION_RATE %, confiáveis no restante)
SELECTION_MODE = 0
TRUST_THRESHOLD = 0.5
MIN_EVALUATORS = 5
SELECTION_EXPONENT = 1

# Execução
RUNS = 5                      # quantidade de rodadas
DURATION_MINUTES = 10          # tempo de cada rodada (contado após subir os containers)
WARMUP_SECONDS = 0             # tempo extra de aquecimento antes de contar os minutos
COOLDOWN_SECONDS = 30          # pausa entre rodadas
MAX_RETRIES_PER_RUN = 2        # se a subida falhar (ex.: gateway não subiu), tenta de novo
EXPERIMENT_NAME = "experimento"  # só informativo, vai para o meta.json

# Sincronização da subida
# Os devices só são iniciados depois que o serviço de armazenamento de cada gateway
# estiver inscrito nos tópicos MQTT. Senão, a mensagem de conexão do device se perde.
GATEWAY_READY_LOG = "Inscrito nos tópicos"            # linha do soft-iot.storage.service
GATEWAY_READY_TIMEOUT = 300                           # segundos esperando os gateways
DEVICE_REGISTERED_LOG = "registrado na Tangle"        # linha do soft-iot.device.register
DEVICE_REGISTER_TIMEOUT = 120                         # segundos esperando o registro dos devices
DEVICE_START_DELAY = 5                                # espera dentro do container do device

# Coleta
OUTPUT_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "resultados", "local")
ZATO_PORT = "11223"
EXTRACT_ENDPOINT = "/soft-iot/reputation/task/get-data"
SAVE_DOCKER_LOGS = True        # salva `docker logs` de cada gateway junto com os dados

# Imagens
# Imagem do gateway com a Tangle Hornet API embutida (Dockerfile com estágio de build da API)
IMG_GATEWAY = "silviozv/soft-iot-gateway-zato-vertical:1.0.0"
IMG_DEVICE = "silviozv/python-iot-device:1.0.1"

# Porta da Tangle Hornet API dentro de cada gateway (o gateway acessa via 127.0.0.1)
API_PORT = "3000"

# Porta do broker MQTT do Hornet (eventos da Tangle em tempo real)
HORNET_MQTT_PORT = "1883"

# O IP de cada gateway não é mais fixado aqui: sem Zato_GATEWAY_REAL_IP, o próprio
# gateway descobre o seu IP no container (IDManager) e o anuncia aos demais.


# =====================================================================
# UTILITÁRIOS DOCKER
# =====================================================================

def docker(*args, capture=False):
    """Executa `docker ...` sem usar shell."""
    cmd = ["docker", *args]
    if capture:
        return subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                              text=True).stdout.strip()
    return subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def nomes_containers():
    nomes = []
    for i in range(len(GATEWAYS)):
        nomes.append(f"gat{i}")
        nomes += [f"dev_{i}_{z}" for z in range(DEVICES_PER_GATEWAY)]
    return nomes


def limpar_ambiente():
    print("[INFO] Removendo contêineres (gateways, devices)...")
    docker("rm", "-f", *nomes_containers())


def ip_do_container(nome):
    return docker(
        "inspect", "-f",
        "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
        nome, capture=True,
    )


def container_rodando(nome):
    return docker("inspect", "-f", "{{.State.Running}}", nome, capture=True) == "true"


def logs_do_container(nome):
    """Retorna o `docker logs` do container (stdout e stderr juntos)."""
    res = subprocess.run(["docker", "logs", nome], stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT)
    return res.stdout.decode("utf-8", errors="replace")


def aguardar_logs(nomes, texto, minimo, timeout, rotulo):
    """
    Espera até que o log de cada container tenha pelo menos `minimo` ocorrências de `texto`.
    Retorna True se todos atingirem dentro do `timeout`.
    """
    fim = time.time() + timeout
    pendentes = list(nomes)
    while pendentes and time.time() < fim:
        pendentes = [n for n in pendentes if logs_do_container(n).count(texto) < minimo]
        if pendentes:
            restante = int(fim - time.time())
            print(f"\r  [{rotulo}] aguardando {', '.join(pendentes)} ({restante}s)   ",
                  end="", flush=True)
            time.sleep(5)
    print()
    for n in pendentes:
        print(f"  [!] {n}: '{texto}' não apareceu no log em {timeout}s")
    return not pendentes


# =====================================================================
# SUBIDA DO AMBIENTE
# =====================================================================

def iniciar_gateway(i, cfg):
    nome = f"gat{i}"
    env = {
        "Zato_Dashboard_Password": "123456",
        "ZATO_SSH_PASSWORD": "123456",
        "Zato_IDE_Password": "123456",
        "Zato_Log_Env_Details": "true",
        "Zato_SAVE_DATA_ENABLED": "True",
        "Zato_COLLECTION_TIME": "2",
        "Zato_PUBLISH_TIME": "6",
        "Zato_AGGREGATION_WINDOW_MINUTES": "10",
        "Zato_DATA_RETENTION_SECONDS": "1200",
        # API Tangle embutida: o entrypoint.sh gera /etc/tangle-hornet.conf com estes valores
        "API_PORT": API_PORT,
        "TANGLE_NODE_URL": HORNET_IP,
        "TANGLE_NODE_PORT": "14265",
        "Zato_TANGLE_API_IP": "127.0.0.1",
        "Zato_TANGLE_API_PORT": API_PORT,
        # Escuta em tempo real direto no broker MQTT do Hornet (substitui a ponte ZMQ)
        "Zato_DLT_MQTT_IP": HORNET_IP,
        "Zato_DLT_MQTT_PORT": HORNET_MQTT_PORT,
        "Zato_DLT_MQTT_INDEXES": "SVC_DISCOVERY",
        "Zato_NODE_TYPE": str(cfg["node_type"]),
        "Zato_HONESTY_RATE": str(cfg["honesty_rate"]),
        "Zato_REP_CREDIBILITY_MODE": str(REP_CREDIBILITY_MODE),
        "Zato_DEVICE_REPUTATION_WEIGHT": str(DEVICE_REPUTATION_WEIGHT),
        "Zato_EXPLORATION_RATE": str(EXPLORATION_RATE),
        "Zato_SELECTION_MODE": str(SELECTION_MODE),
        "Zato_TRUST_THRESHOLD": str(TRUST_THRESHOLD),
        "Zato_MIN_EVALUATORS": str(MIN_EVALUATORS),
        "Zato_SELECTION_EXPONENT": str(SELECTION_EXPONENT),
        "Zato_GROUP": "cloud/c1",
    }
    args = ["run", "-d", "--name", nome, "--network", "bridge",
            "--entrypoint", "bash"]
    for k, v in env.items():
        args += ["-e", f"{k}={v}"]
    # O entrypoint.sh da imagem sobe a API em segundo plano e depois o Zato.
    # O --entrypoint bash mantém a espera de 10 s antes de iniciar.
    args += [IMG_GATEWAY, "-c", "sleep 10 && /usr/local/bin/entrypoint.sh"]
    docker(*args)
    return nome


def iniciar_device(i, z):
    nome_gat = f"gat{i}"
    taxa_sucesso = GATEWAYS[i].get("device_success_rate", DEVICE_SUCCESS_RATE)
    docker("run", "-d", "--name", f"dev_{i}_{z}", "--network", "bridge",
           "--link", f"{nome_gat}:{nome_gat}",
           "-e", f"BROKER_IP={nome_gat}",
           "-e", "BROKER_PORT=1883",
           "-e", f"SUCCESS_RATE={taxa_sucesso}",
           IMG_DEVICE,
           "bash", "-c", f"sleep {DEVICE_START_DELAY}; python -m app.main; tail -f /dev/null")


def subir_ambiente():
    """
    Sobe tudo. Retorna True se todos os gateways estiverem rodando, com IP,
    prontos para receber devices e com os seus devices registrados.
    """
    limpar_ambiente()

    print("[INFO] Iniciando gateways...")
    for i, cfg in enumerate(GATEWAYS):
        iniciar_gateway(i, cfg)

    ok = True
    for i, cfg in enumerate(GATEWAYS):
        nome = f"gat{i}"
        ip = ip_do_container(nome)
        if not ip or not container_rodando(nome):
            print(f"  [!] {nome}: container não está rodando ou sem IP")
            ok = False
            continue
        print(f"  [+] {nome}  tipo={cfg['node_type']}  honestidade={cfg['honesty_rate']}  IP={ip}")
    if not ok:
        return False

    gateways = [f"gat{i}" for i in range(len(GATEWAYS))]

    # Só inicia os devices quando o armazenamento de todos os gateways estiver escutando
    print("[INFO] Aguardando os gateways ficarem prontos...")
    if not aguardar_logs(gateways, GATEWAY_READY_LOG, 1,
                         GATEWAY_READY_TIMEOUT, "gateways"):
        return False

    print("[INFO] Iniciando devices...")
    for i in range(len(GATEWAYS)):
        for z in range(DEVICES_PER_GATEWAY):
            iniciar_device(i, z)

    # Confere se cada gateway registrou os seus devices antes de começar a contar o tempo
    print("[INFO] Aguardando o registro dos devices...")
    if not aguardar_logs(gateways, DEVICE_REGISTERED_LOG, DEVICES_PER_GATEWAY,
                         DEVICE_REGISTER_TIMEOUT, "devices"):
        return False
    return True


# =====================================================================
# ESPERA E COLETA
# =====================================================================

def aguardar(segundos, rotulo):
    fim = time.time() + segundos
    while True:
        restante = fim - time.time()
        if restante <= 0:
            break
        print(f"\r  [{rotulo}] restante {int(restante // 60):02d}:{int(restante % 60):02d}   ",
              end="", flush=True)
        time.sleep(min(30, restante))
    print()


def reservar_pasta_run():
    """Cria resultados/local/run_N com N = maior existente + 1. Nunca reutiliza pasta."""
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    while True:
        existentes = []
        for d in os.listdir(OUTPUT_DIR):
            m = re.fullmatch(r"run_(\d+)", d)
            if m and os.path.isdir(os.path.join(OUTPUT_DIR, d)):
                existentes.append(int(m.group(1)))
        n = max(existentes, default=0) + 1
        caminho = os.path.join(OUTPUT_DIR, f"run_{n}")
        try:
            os.makedirs(caminho, exist_ok=False)  # falha se já existir -> não sobrescreve
            return n, caminho
        except FileExistsError:
            continue


def requisitar_gateway(nome, tentativas=3):
    ip = ip_do_container(nome)
    if not ip:
        return {"status": "sem_ip"}
    url = f"http://{ip}:{ZATO_PORT}{EXTRACT_ENDPOINT}"
    for t in range(1, tentativas + 1):
        try:
            r = requests.get(url, timeout=30)
            if r.status_code == 200:
                try:
                    return {"ip": ip, "status": "sucesso", "dados": r.json()}
                except json.JSONDecodeError:
                    return {"ip": ip, "status": "sucesso", "dados": r.text}
            erro = f"HTTP {r.status_code}"
        except requests.exceptions.RequestException as e:
            erro = str(e)
        print(f"  [!] {nome}: tentativa {t}/{tentativas} falhou ({erro})")
        time.sleep(10)
    return {"ip": ip, "status": "falha", "erro": erro}


def coletar_dados(pasta):
    """Coleta dados de todos os gateways e grava na pasta (já exclusiva da rodada)."""
    consolidado = {
        "data_extracao": datetime.now().isoformat(),
        "total_gateways": len(GATEWAYS),
        "gateways": {},
    }

    for i in range(len(GATEWAYS)):
        nome = f"gat{i}"
        print(f"  [*] Coletando {nome}...")
        info = requisitar_gateway(nome)
        info["config"] = GATEWAYS[i]
        consolidado["gateways"][nome] = info

        if SAVE_DOCKER_LOGS:
            with open(os.path.join(pasta, f"{nome}.log"), "w", encoding="utf-8") as f:
                subprocess.run(["docker", "logs", nome], stdout=f, stderr=subprocess.STDOUT)

        if info["status"] != "sucesso":
            continue
        try:
            historico = info["dados"]["data"]["requests_history"]
        except (KeyError, TypeError):
            print(f"  [!] {nome}: sem 'requests_history'.")
            continue
        if not historico:
            print(f"  [!] {nome}: 'requests_history' vazio.")
            continue

        colunas = []
        for linha in historico:
            for k in linha.keys():
                if k not in colunas:
                    colunas.append(k)
        with open(os.path.join(pasta, f"{nome}_requests.csv"), "w",
                  newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=colunas)
            w.writeheader()
            w.writerows(historico)

    with open(os.path.join(pasta, "dados_consolidados.json"), "w", encoding="utf-8") as f:
        json.dump(consolidado, f, ensure_ascii=False, indent=4)

    return {n: g["status"] for n, g in consolidado["gateways"].items()}


# =====================================================================
# RODADA E LOOP PRINCIPAL
# =====================================================================

def executar_rodada(minutos, indice, total):
    print(f"\n{'=' * 60}\n RODADA {indice}/{total}  ({datetime.now():%Y-%m-%d %H:%M:%S})\n{'=' * 60}")

    subiu = False
    for tentativa in range(1, MAX_RETRIES_PER_RUN + 2):
        if subir_ambiente():
            subiu = True
            break
        print(f"[!] Falha ao subir o ambiente (tentativa {tentativa}). Limpando e repetindo...")
        limpar_ambiente()
        time.sleep(10)
    if not subiu:
        return None

    inicio = datetime.now()
    if WARMUP_SECONDS:
        aguardar(WARMUP_SECONDS, "aquecimento")
    aguardar(minutos * 60, "execução")
    fim = datetime.now()

    print("[INFO] Coletando dados...")
    n, pasta = reservar_pasta_run()
    resultado = coletar_dados(pasta)

    status = "completo" if all(s == "sucesso" for s in resultado.values()) else "parcial"
    meta = {
        "run": n,
        "experimento": EXPERIMENT_NAME,
        "status": status,
        "inicio": inicio.isoformat(),
        "fim": fim.isoformat(),
        "duracao_minutos": minutos,
        "warmup_segundos": WARMUP_SECONDS,
        "devices_por_gateway": DEVICES_PER_GATEWAY,
        "device_success_rate": DEVICE_SUCCESS_RATE,
        "rep_credibility_mode": REP_CREDIBILITY_MODE,
        "device_reputation_weight": DEVICE_REPUTATION_WEIGHT,
        "exploration_rate": EXPLORATION_RATE,
        "selection_mode": SELECTION_MODE,
        "trust_threshold": TRUST_THRESHOLD,
        "min_evaluators": MIN_EVALUATORS,
        "selection_exponent": SELECTION_EXPONENT,
        "gateways": GATEWAYS,
        "coleta": resultado,
    }
    with open(os.path.join(pasta, "meta.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=4)

    print(f"[OK] Rodada salva em {os.path.abspath(pasta)}  (status: {status})")
    return {"run": n, "status": status}


def main():
    global EXPERIMENT_NAME
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=RUNS)
    ap.add_argument("--minutes", type=float, default=DURATION_MINUTES)
    ap.add_argument("--name", default=EXPERIMENT_NAME)
    args = ap.parse_args()
    EXPERIMENT_NAME = args.name

    print(f"Experimento '{EXPERIMENT_NAME}': {args.runs} rodadas x {args.minutes} min, "
          f"{len(GATEWAYS)} gateways, {DEVICES_PER_GATEWAY} devices/gateway")
    for i, g in enumerate(GATEWAYS):
        print(f"  gat{i}: Zato_NODE_TYPE={g['node_type']}  Zato_HONESTY_RATE={g['honesty_rate']}")

    resumo = []
    try:
        for r in range(1, args.runs + 1):
            res = executar_rodada(args.minutes, r, args.runs)
            resumo.append(res or {"run": None, "status": "falha_subida"})
            limpar_ambiente()
            if r < args.runs:
                print(f"[INFO] Pausa de {COOLDOWN_SECONDS}s...")
                time.sleep(COOLDOWN_SECONDS)
    except KeyboardInterrupt:
        print("\n[!] Interrompido (Ctrl+C).")
    finally:
        limpar_ambiente()

    print("\n================ RESUMO ================")
    for i, r in enumerate(resumo, 1):
        print(f"  tentativa {i}: pasta run_{r['run']}  status={r['status']}")


if __name__ == "__main__":
    if subprocess.run(["docker", "info"], stdout=subprocess.DEVNULL,
                      stderr=subprocess.DEVNULL).returncode != 0:
        sys.exit("Docker não está acessível (rode com permissão para usar o docker).")
    main()