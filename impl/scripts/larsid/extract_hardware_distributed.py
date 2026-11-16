#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Coleta, via SSH, as informações de hardware das máquinas do laboratório
(larsid01 a larsid22) e, opcionalmente, roda um benchmark de CPU em cada uma.

Os dados servem para estimar quantos gateways cada máquina aguenta.

Uso:
    python3 extract_hardware_distributed.py              # só hardware
    python3 extract_hardware_distributed.py --bench      # hardware + benchmark de CPU
    python3 extract_hardware_distributed.py --maquinas larsid01 larsid05

Saída: impl/scripts/resultados/hardware/collect_<N>/hardware_<data>.json e hardware_<data>.csv
"""

import argparse
import csv
import json
import os
import statistics
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

# ==========================================
# CONFIGURAÇÕES
# ==========================================
# Gera a lista: ['larsid01', 'larsid02', ..., 'larsid22']
MAQUINAS_SSH = [f"larsid{i:02d}" for i in range(1, 23)]

# Diretório base onde as coletas serão acumuladas
DIRETORIO_SAIDA = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "resultados", "hardware")

# Prefixo dos arquivos gerados
PREFIXO_ARQUIVO = "hardware_"

# Opções do SSH:
#   StrictHostKeyChecking=accept-new: aceita sozinho a chave de uma máquina nova
#     (a pergunta "Are you sure you want to continue connecting?"), mas ainda
#     recusa se a chave de uma máquina já conhecida mudar.
#   ConnectTimeout: não fica esperando uma máquina desligada.
OPCOES_SSH = ["-o", "StrictHostKeyChecking=accept-new", "-o", "ConnectTimeout=10"]

# Autenticação:
#   - Com chave SSH configurada (recomendado), nada mais é preciso.
#   - Sem chave, use --senha (o script pede a senha uma vez) ou defina a
#     variável de ambiente SSHPASS. A senha nunca fica gravada neste arquivo.
#     Não precisa de sshpass nem de sudo: o próprio ssh lê a senha por meio de
#     um pequeno script auxiliar (SSH_ASKPASS) que só imprime a variável SSHPASS.
USAR_SENHA = bool(os.environ.get("SSHPASS"))
SCRIPT_ASKPASS = None  # criado em preparar_askpass()

# Tempo máximo de cada comando remoto (segundos)
TIMEOUT_HARDWARE = 60
TIMEOUT_BENCH = 600

# Quantas vezes o benchmark roda em cada máquina (usa a mediana)
REPETICOES_BENCH = 3

# Coletas em paralelo (cada máquina é independente)
MAX_PARALELO = 22

# Imagens de interesse para o experimento
FILTRO_IMAGENS = "silviozv|hornet|iota"

# ==========================================
# SCRIPTS REMOTOS
# ==========================================
# Executado na máquina remota com `bash -s`. Imprime uma linha chave=valor por item.
SCRIPT_HARDWARE = r"""
# Saída dos comandos em inglês, independente do idioma da máquina (lscpu, free...)
export LC_ALL=C

lscpu_campo() { lscpu 2>/dev/null | awk -F: -v k="$1" '$1==k {gsub(/^[ \t]+/, "", $2); print $2; exit}'; }

echo "hostname=$(hostname)"
echo "os=$(. /etc/os-release 2>/dev/null && echo "$PRETTY_NAME")"
echo "kernel=$(uname -r)"

echo "cpu_modelo=$(lscpu_campo 'Model name')"
echo "cpu_logicas=$(nproc --all)"
echo "cpu_sockets=$(lscpu_campo 'Socket(s)')"
echo "cpu_nucleos_por_socket=$(lscpu_campo 'Core(s) per socket')"
echo "cpu_threads_por_nucleo=$(lscpu_campo 'Thread(s) per core')"
echo "cpu_mhz_max=$(lscpu_campo 'CPU max MHz')"

echo "ram_total_mb=$(free -m | awk '/^Mem:/ {print $2}')"
echo "ram_disponivel_mb=$(free -m | awk '/^Mem:/ {print $7}')"
echo "swap_total_mb=$(free -m | awk '/^Swap:/ {print $2}')"
echo "swap_usado_mb=$(free -m | awk '/^Swap:/ {print $3}')"

echo "disco_raiz_total_gb=$(df -BG --output=size / | tail -1 | tr -dc '0-9')"
echo "disco_raiz_livre_gb=$(df -BG --output=avail / | tail -1 | tr -dc '0-9')"
echo "disco_tmp_livre_gb=$(df -BG --output=avail /tmp | tail -1 | tr -dc '0-9')"

echo "load_1m=$(cut -d' ' -f1 /proc/loadavg)"
echo "load_5m=$(cut -d' ' -f2 /proc/loadavg)"
echo "load_15m=$(cut -d' ' -f3 /proc/loadavg)"
echo "uptime=$(uptime -p 2>/dev/null)"
echo "usuarios_logados=$(who | wc -l)"

echo "ntp_sincronizado=$(timedatectl show -p NTPSynchronized --value 2>/dev/null)"
echo "python3=$(python3 --version 2>&1)"

if docker info >/dev/null 2>&1; then
    echo "docker_acesso=sim"
    echo "docker_versao=$(docker version -f '{{.Server.Version}}' 2>/dev/null)"
    echo "docker_containers_rodando=$(docker ps -q | wc -l)"
    raiz=$(docker info -f '{{.DockerRootDir}}' 2>/dev/null)
    echo "docker_raiz=$raiz"
    echo "docker_raiz_livre_gb=$(df -BG --output=avail "$raiz" 2>/dev/null | tail -1 | tr -dc '0-9')"
    echo "docker_imagens=$(docker images --format '{{.Repository}}:{{.Tag}}' | grep -E '__FILTRO__' | sort | paste -sd ';')"
else
    echo "docker_acesso=nao"
fi
""".replace("__FILTRO__", FILTRO_IMAGENS)

# Executado na máquina remota com `python3 -`.
# Mede o tempo de uma carga fixa em um núcleo e em todos os núcleos.
# A carga imita o que o gateway faz (Python puro + JSON). Não usa SHA-256 porque
# processadores com a instrução SHA-NI (ex.: Ryzen) ficariam muito à frente sem
# que isso represente o desempenho do gateway.
SCRIPT_BENCH = r"""
import json, os, time
import multiprocessing

# O script chega pela entrada padrão (python3 -). A partir do Python 3.14, o padrão
# no Linux é 'forkserver', que precisa reimportar o script e falha nesse caso.
# Com 'fork', os processos filhos herdam a função já carregada.
Pool = multiprocessing.get_context("fork").Pool

ITERACOES = 60_000

# Mensagem parecida com uma avaliação gravada na Tangle
MENSAGEM = {
    "type": "GW_EVALUATION", "source": "x" * 36, "target": "y" * 36,
    "serviceEvaluation": 1, "nodeCredibility": 0.55, "value": 0.55,
    "timestamp": 1730000000, "historico": [i * 0.01 for i in range(40)],
}

def trabalho(_):
    total = 0.0
    for i in range(ITERACOES):
        # Serialização e leitura de JSON (como nas mensagens da Tangle)
        texto = json.dumps(MENSAGEM)
        dados = json.loads(texto)
        # Cálculo em Python puro (como nas médias de reputação)
        valores = dados["historico"]
        total += sum(v * dados["value"] for v in valores) / len(valores) + (i % 7)
    return total

def medir():
    n = os.cpu_count()
    t = time.time(); trabalho(0); um = time.time() - t
    t = time.time()
    with Pool(n) as p:
        p.map(trabalho, range(n))
    todos = time.time() - t
    return {"um_nucleo_s": um, "todos_nucleos_s": todos, "nucleos": n, "vazao": n / todos}

print(json.dumps(medir()))
"""


# ==========================================
# FUNÇÕES
# ==========================================
def executar_remoto(maquina, comando, entrada, timeout):
    """Executa um comando na máquina via SSH, enviando o script pela entrada padrão."""
    if maquina == "local":
        # Esta própria máquina, sem SSH (usado em --local para comparar)
        return subprocess.run(["bash", "-c", comando], input=entrada, capture_output=True,
                              text=True, timeout=timeout)

    env = None
    if USAR_SENHA:
        # O ssh chama o SCRIPT_ASKPASS para obter a senha, em vez de perguntar no terminal.
        # NumberOfPasswordPrompts=1: com senha errada, falha logo em vez de tentar 3 vezes.
        cmd = ["ssh", *OPCOES_SSH, "-o", "NumberOfPasswordPrompts=1", maquina, comando]
        env = dict(os.environ, SSH_ASKPASS=SCRIPT_ASKPASS, SSH_ASKPASS_REQUIRE="force",
                   DISPLAY=os.environ.get("DISPLAY", ":0"))
    else:
        # BatchMode: sem chave configurada, falha na hora em vez de travar pedindo senha
        cmd = ["ssh", *OPCOES_SSH, "-o", "BatchMode=yes", maquina, comando]
    return subprocess.run(cmd, input=entrada, capture_output=True, text=True, timeout=timeout,
                          env=env, start_new_session=True)


def preparar_askpass():
    """Cria o script auxiliar que entrega a senha ao ssh (apagado ao final)."""
    global SCRIPT_ASKPASS
    import atexit
    import tempfile

    fd, caminho = tempfile.mkstemp(prefix="askpass_", suffix=".sh")
    with os.fdopen(fd, "w") as f:
        f.write('#!/bin/sh\nprintf "%s\\n" "$SSHPASS"\n')
    os.chmod(caminho, 0o700)
    atexit.register(lambda: os.path.exists(caminho) and os.remove(caminho))
    SCRIPT_ASKPASS = caminho


def coletar_hardware(maquina):
    """Retorna um dicionário com as informações de hardware da máquina."""
    res = executar_remoto(maquina, "bash -s", SCRIPT_HARDWARE, TIMEOUT_HARDWARE)

    if res.returncode != 0:
        erro = res.stderr.strip().splitlines()
        raise RuntimeError(erro[-1] if erro else f"código de saída {res.returncode}")

    info = {}
    for linha in res.stdout.splitlines():
        if "=" in linha:
            chave, valor = linha.split("=", 1)
            info[chave.strip()] = valor.strip()

    info["diferenca_relogio_s"] = medir_diferenca_relogio(maquina)
    return info


def medir_diferenca_relogio(maquina, tentativas=3):
    """
    Diferença entre o relógio da máquina e o local, em segundos. O momento do
    comando remoto é estimado como o meio da chamada SSH mais rápida.
    Importa porque as mensagens na Tangle são ordenadas pelo timestamp de cada máquina.
    """
    melhor = None
    for _ in range(tentativas):
        t0 = time.time()
        res = executar_remoto(maquina, "date +%s.%N", "", TIMEOUT_HARDWARE)
        t1 = time.time()
        try:
            remoto = float(res.stdout.strip())
        except ValueError:
            continue
        if melhor is None or (t1 - t0) < melhor[0]:
            melhor = (t1 - t0, remoto - (t0 + t1) / 2)

    return round(melhor[1], 3) if melhor else ""


def rodar_benchmark(maquina):
    """Roda o benchmark REPETICOES_BENCH vezes e devolve as medianas."""
    medicoes = []
    for _ in range(REPETICOES_BENCH):
        res = executar_remoto(maquina, "python3 -", SCRIPT_BENCH, TIMEOUT_BENCH)
        if res.returncode != 0:
            erro = res.stderr.strip().splitlines()
            raise RuntimeError(erro[-1] if erro else f"código de saída {res.returncode}")
        medicoes.append(json.loads(res.stdout.strip().splitlines()[-1]))

    return {
        "bench_um_nucleo_s": round(statistics.median(m["um_nucleo_s"] for m in medicoes), 3),
        "bench_todos_nucleos_s": round(statistics.median(m["todos_nucleos_s"] for m in medicoes), 3),
        "bench_vazao": round(statistics.median(m["vazao"] for m in medicoes), 4),
    }


def coletar_maquina(maquina, com_bench):
    """Coleta tudo de uma máquina. Nunca lança exceção: registra o erro no resultado."""
    print(f"[*] Conectando em {maquina}...")
    resultado = {"maquina": maquina}

    try:
        resultado.update(coletar_hardware(maquina))
        resultado["status"] = "sucesso"
        print(f"[+] {maquina}: hardware coletado.")
    except subprocess.TimeoutExpired:
        resultado["status"] = "timeout"
        print(f"[!] {maquina}: tempo esgotado.")
        return resultado
    except Exception as e:
        resultado["status"] = "falha_ssh"
        resultado["erro"] = str(e)
        print(f"[!] {maquina}: falha de comunicação SSH ({e}).")
        return resultado

    if com_bench:
        try:
            resultado.update(rodar_benchmark(maquina))
            print(f"[+] {maquina}: benchmark concluído.")
        except Exception as e:
            resultado["erro_bench"] = str(e)
            print(f"[!] {maquina}: falha no benchmark ({e}).")

    return resultado


def obter_proximo_diretorio():
    os.makedirs(DIRETORIO_SAIDA, exist_ok=True)
    numeros_coleta = []

    for nome_pasta in os.listdir(DIRETORIO_SAIDA):
        caminho_pasta = os.path.join(DIRETORIO_SAIDA, nome_pasta)
        if os.path.isdir(caminho_pasta) and nome_pasta.startswith("collect_"):
            try:
                numeros_coleta.append(int(nome_pasta.split("_")[1]))
            except ValueError:
                pass

    proximo_numero = max(numeros_coleta) + 1 if numeros_coleta else 1
    novo_diretorio = os.path.join(DIRETORIO_SAIDA, f"collect_{proximo_numero}")
    os.makedirs(novo_diretorio, exist_ok=True)
    return novo_diretorio


def salvar_dados(resultados):
    diretorio_atual = obter_proximo_diretorio()
    timestamp_atual = datetime.now().strftime("%Y%m%d_%H%M%S")

    caminho_json = os.path.join(diretorio_atual, f"{PREFIXO_ARQUIVO}{timestamp_atual}.json")
    with open(caminho_json, "w", encoding="utf-8") as f:
        json.dump({"data_extracao": datetime.now().isoformat(), "maquinas": resultados},
                  f, ensure_ascii=False, indent=4)

    # Une as chaves de todas as máquinas, mantendo a ordem em que aparecem
    colunas = []
    for r in resultados:
        for chave in r:
            if chave not in colunas:
                colunas.append(chave)

    caminho_csv = os.path.join(diretorio_atual, f"{PREFIXO_ARQUIVO}{timestamp_atual}.csv")
    with open(caminho_csv, "w", newline="", encoding="utf-8") as f:
        escritor = csv.DictWriter(f, fieldnames=colunas)
        escritor.writeheader()
        escritor.writerows(resultados)

    print(f"\n[📁] Dados salvos em: {os.path.abspath(diretorio_atual)}")


def imprimir_resumo(resultados):
    print("\n" + "=" * 110)
    print(f"{'Máquina':<10} {'Status':<10} {'CPUs':>5} {'RAM (GB)':>9} {'Livre (GB)':>11} "
          f"{'Disco (GB)':>11} {'Load 1m':>8} {'Docker':>7} {'Relógio (s)':>12} {'Vazão':>8} {'Fator':>6}")
    print("-" * 110)

    for r in resultados:
        def gb(chave):
            try:
                return f"{int(r[chave]) / 1024:.1f}"
            except (KeyError, ValueError):
                return "-"

        print(f"{r['maquina']:<10} {r.get('status', '-'):<10} {r.get('cpu_logicas', '-'):>5} "
              f"{gb('ram_total_mb'):>9} {gb('ram_disponivel_mb'):>11} "
              f"{r.get('docker_raiz_livre_gb', r.get('disco_raiz_livre_gb', '-')):>11} "
              f"{r.get('load_1m', '-'):>8} {r.get('docker_acesso', '-'):>7} "
              f"{str(r.get('diferenca_relogio_s', '-')):>12} {str(r.get('bench_vazao', '-')):>8} "
              f"{str(r.get('fator_vs_local', '-')):>6}")

    print("=" * 110)

    acessiveis = [r for r in resultados if r.get("status") == "sucesso"]
    print(f"Máquinas acessíveis: {len(acessiveis)} de {len(resultados)}")

    modelos = {}
    for r in acessiveis:
        chave = (r.get("cpu_modelo"), r.get("cpu_logicas"), r.get("ram_total_mb"))
        modelos.setdefault(chave, []).append(r["maquina"])

    print("\nGrupos de hardware (mesma CPU, núcleos e RAM):")
    for (modelo, cpus, ram), maquinas in modelos.items():
        try:
            ram_gb = f"{int(ram) / 1024:.1f} GB"
        except (TypeError, ValueError):
            ram_gb = "?"
        print(f"  - {modelo} | {cpus} CPUs | {ram_gb}: {', '.join(maquinas)}")

    avisos = []
    for r in acessiveis:
        try:
            if float(r.get("load_1m", 0)) > 0.5 * int(r.get("cpu_logicas", 1)):
                avisos.append(f"{r['maquina']}: máquina ocupada (load {r['load_1m']}), benchmark pode estar distorcido")
        except ValueError:
            pass
        if r.get("docker_acesso") != "sim":
            avisos.append(f"{r['maquina']}: sem acesso ao Docker para este usuário")
        try:
            if abs(float(r.get("diferenca_relogio_s", 0))) > 1:
                avisos.append(f"{r['maquina']}: relógio diferente do local em {r['diferenca_relogio_s']} s")
        except ValueError:
            pass
        if r.get("ntp_sincronizado") == "no":
            avisos.append(f"{r['maquina']}: NTP não sincronizado")

    if avisos:
        print("\nAvisos:")
        for a in avisos:
            print(f"  [!] {a}")


def main():
    ap = argparse.ArgumentParser(description="Coleta o hardware das máquinas do laboratório via SSH.")
    ap.add_argument("--bench", action="store_true", help="roda também o benchmark de CPU")
    ap.add_argument("--maquinas", nargs="+", default=MAQUINAS_SSH, help="lista de máquinas (padrão: larsid01 a larsid22)")
    ap.add_argument("--senha", action="store_true", help="pede a senha do SSH uma vez e usa em todas as máquinas")
    ap.add_argument("--local", action="store_true",
                    help="inclui esta máquina (linha 'local') para comparar o benchmark com as remotas")
    args = ap.parse_args()

    maquinas = list(args.maquinas)
    if args.local:
        maquinas.insert(0, "local")

    global USAR_SENHA
    if args.senha and not USAR_SENHA:
        import getpass
        # A senha fica só na memória deste processo e dos ssh que ele abre
        os.environ["SSHPASS"] = getpass.getpass("Senha do SSH: ")
        USAR_SENHA = True

    if USAR_SENHA:
        preparar_askpass()

    with ThreadPoolExecutor(max_workers=MAX_PARALELO) as executor:
        resultados = list(executor.map(lambda m: coletar_maquina(m, args.bench), maquinas))

    # Fator de velocidade em relação a esta máquina (vazão remota / vazão local)
    base = next((r.get("bench_vazao") for r in resultados if r["maquina"] == "local"), None)
    if base:
        for r in resultados:
            if r.get("bench_vazao"):
                r["fator_vs_local"] = round(r["bench_vazao"] / base, 2)

    salvar_dados(resultados)
    imprimir_resumo(resultados)


if __name__ == "__main__":
    main()
