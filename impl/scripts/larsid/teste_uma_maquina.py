"""
Teste do sistema em UMA máquina do laboratório, controlado do seu computador por SSH.

Na máquina escolhida:
  1. sobe a Tangle sem Fogbed (hornet_sem_fogbed.sh: 1 nó + coordenador)
  2. roda o exec_architecture_local_continuous.py (sem modificá-lo) com 4 gateways
     e 2 devices por gateway, em segundo plano (nohup): se o SSH cair, o teste continua
  3. no fim, traz os resultados para resultados/ssh/<maquina>/ no seu computador e derruba a Tangle

Uso (de impl/scripts/larsid):
  python3 teste_uma_maquina.py iniciar --senha                       # larsid01, 1 rodada de 10 min
  python3 teste_uma_maquina.py iniciar --senha --maquina larsid02 --rodadas 3 --minutos 30
  python3 teste_uma_maquina.py acompanhar --senha                    # volta a acompanhar (após Ctrl+C ou queda)
  python3 teste_uma_maquina.py coletar --senha                       # só traz os resultados
  python3 teste_uma_maquina.py parar --senha                         # interrompe e limpa a máquina

Ctrl+C durante o acompanhamento só para de acompanhar: o teste continua na máquina.
"""

import argparse
import getpass
import io
import json
import os
import re
import shlex
import subprocess
import sys
import tarfile
import time
from datetime import datetime

import verificar_maquinas as vm

# =====================================================================
# CONFIGURAÇÃO DO TESTE (edite aqui)
# =====================================================================

MAQUINA_PADRAO = "larsid01"
RODADAS_PADRAO = 1
MINUTOS_PADRAO = 10

# 4 gateways (mesma configuração do exec_architecture_local_continuous.py)
GATEWAYS = [
    {"node_type": 1, "honesty_rate": 100},
    {"node_type": 1, "honesty_rate": 100},
    {"node_type": 1, "honesty_rate": 100},
    {"node_type": 2, "honesty_rate": 30},
]
DEVICES_PER_GATEWAY = 2

# Nós da Tangle (além do coordenador)
NOS_TANGLE = 1

# Pasta na máquina remota (no home, não em /tmp, que tem pouco espaço)
PASTA_REMOTA = "tcc_teste_uma_maquina"

# Pasta local onde os resultados são guardados (relativa a impl/scripts)
DIR_SCRIPTS = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PASTA_LOCAL = os.path.join(DIR_SCRIPTS, "resultados", "ssh")

DIR_LARSID = os.path.dirname(os.path.abspath(__file__))
EXEC_SCRIPT = os.path.join(DIR_SCRIPTS, "local", "exec_architecture_local_continuous.py")
TANGLE_SCRIPT = os.path.join(DIR_LARSID, "hornet_sem_fogbed.sh")
TANGLE_CONFIG = os.path.join(DIR_LARSID, "hornet_config")

# Nomes de containers que o teste usa (para checar conflitos antes de começar)
PADRAO_CONTAINERS = re.compile(r"^(gat\d+|dev_\d+_\d+|hornet-node\d+|hornet-coo)$")

# Executado na máquina remota: troca constantes do exec_architecture_local_continuous.py
# sem modificar o arquivo e usa urllib se a biblioteca requests não estiver instalada.
LANCADOR = r'''
import json, os, sys, types

# PID deste processo (usado por 'acompanhar' e 'parar')
with open("controlador.pid", "w") as f:
    f.write(str(os.getpid()))

cfg = json.load(open("config_teste.json", encoding="utf-8"))

try:
    import requests  # noqa: F401
except ImportError:
    import urllib.request, urllib.error

    class RequestException(Exception):
        pass

    class _Resposta:
        def __init__(self, codigo, texto):
            self.status_code, self.text = codigo, texto
        def json(self):
            return json.loads(self.text)

    def get(url, timeout=None):
        try:
            with urllib.request.urlopen(url, timeout=timeout) as r:
                return _Resposta(r.status, r.read().decode("utf-8", "replace"))
        except urllib.error.HTTPError as e:
            return _Resposta(e.code, e.read().decode("utf-8", "replace"))
        except Exception as e:
            raise RequestException(str(e))

    shim = types.ModuleType("requests")
    shim.get = get
    shim.exceptions = types.SimpleNamespace(RequestException=RequestException)
    sys.modules["requests"] = shim
    print("[INFO] Biblioteca requests ausente: usando urllib.")

import exec_architecture_local_continuous as e

for chave, valor in cfg["constantes"].items():
    setattr(e, chave, valor)

sys.argv = ["exec", "--runs", str(cfg["rodadas"]), "--minutes", str(cfg["minutos"]),
            "--name", cfg["nome"]]
e.main()
print("[FIM] Controlador terminou.")
'''


# =====================================================================
# SSH
# =====================================================================

def ssh(maquina, comando, entrada=None, timeout=120, binario=False):
    """Roda um comando por SSH (mesma autenticação do verificar_maquinas.py)."""
    env = None
    if vm.USAR_SENHA:
        cmd = ["ssh", *vm.OPCOES_SSH, "-o", "NumberOfPasswordPrompts=1", maquina, comando]
        env = dict(os.environ, SSH_ASKPASS=vm.SCRIPT_ASKPASS, SSH_ASKPASS_REQUIRE="force",
                   DISPLAY=os.environ.get("DISPLAY", ":0"))
    else:
        cmd = ["ssh", *vm.OPCOES_SSH, "-o", "BatchMode=yes", maquina, comando]
    return subprocess.run(cmd, input=entrada, capture_output=True, text=not binario,
                          timeout=timeout, env=env, start_new_session=True)


def ssh_ok(maquina, comando, timeout=120, mensagem="falhou"):
    try:
        proc = ssh(maquina, comando, timeout=timeout)
    except subprocess.TimeoutExpired:
        print(f"[ERRO] {mensagem}: o SSH não respondeu em {timeout} s.\n"
              "       Se o experimento já tinha começado, ele continua na máquina:\n"
              "       python3 teste_uma_maquina.py acompanhar --senha")
        sys.exit(1)
    if proc.returncode != 0:
        print(f"[ERRO] {mensagem}:\n{(proc.stdout + proc.stderr).strip()[-2000:]}")
        sys.exit(1)
    return proc.stdout


def pasta_remota():
    return f"$HOME/{PASTA_REMOTA}"


# =====================================================================
# ETAPAS
# =====================================================================

def ler_imagens():
    """Lê IMG_GATEWAY e IMG_DEVICE do exec_architecture_local_continuous.py."""
    texto = open(EXEC_SCRIPT, encoding="utf-8").read()
    imagens = {}
    for nome in ("IMG_GATEWAY", "IMG_DEVICE"):
        m = re.search(rf'^{nome}\s*=\s*"([^"]+)"', texto, re.M)
        if not m:
            sys.exit(f"[ERRO] {nome} não encontrado em {EXEC_SCRIPT}")
        imagens[nome] = m.group(1)
    return imagens


def controlador_rodando(maquina):
    proc = ssh(maquina, f'pid=$(cat {pasta_remota()}/controlador.pid 2>/dev/null) && kill -0 "$pid" 2>/dev/null && echo sim')
    return proc.stdout.strip() == "sim"


def verificar_maquina(maquina):
    print(f"==> [1/6] Verificando {maquina}...")
    r = vm.verificar_maquina(maquina)
    if r["ssh"] != "ok":
        sys.exit(f"[ERRO] SSH com {maquina}: {r.get('erro')}")
    if r.get("docker") != "sim":
        sys.exit(f"[ERRO] {maquina}: sem acesso ao Docker.")
    print(f"    SSH ok | carga {r.get('load', '?').split(' ')[0]} | usuários logados {r.get('usuarios', '?')} | "
          f"{len(r['containers'])} container(s) rodando")

    if controlador_rodando(maquina):
        sys.exit(f"[ERRO] Já existe um teste rodando em {maquina}. "
                 "Use 'acompanhar' para ver ou 'parar' para interromper.")

    conflitos = [c["nome"] for c in r["containers"] if PADRAO_CONTAINERS.match(c["nome"])]
    if conflitos:
        sys.exit(f"[ERRO] {maquina} já tem containers com os nomes usados no teste: {', '.join(conflitos)}.\n"
                 "       Remova-os antes (remover_containers.py) para não apagar algo de outra pessoa.")
    outros = [c["nome"] for c in r["containers"] if not c["projeto"]]
    if outros:
        print(f"    Aviso: containers de outras pessoas na máquina (não serão tocados): {', '.join(outros)}")


def enviar_arquivos(maquina, rodadas, minutos, imagens):
    print("==> [2/6] Enviando os scripts...")
    config = {
        "rodadas": rodadas,
        "minutos": minutos,
        "nome": f"ssh_{maquina}_{len(GATEWAYS)}gw_{DEVICES_PER_GATEWAY}dev",
        "constantes": {
            "GATEWAYS": GATEWAYS,
            "DEVICES_PER_GATEWAY": DEVICES_PER_GATEWAY,
            "HORNET_IP": None,  # preenchido depois que a Tangle sobe
            "OUTPUT_DIR": "data_relatorio_final",  # na pasta remota, onde a coleta busca
        },
    }

    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        tar.add(EXEC_SCRIPT, arcname="exec_architecture_local_continuous.py")
        tar.add(TANGLE_SCRIPT, arcname="hornet_sem_fogbed.sh")
        tar.add(TANGLE_CONFIG, arcname="hornet_config")
        for nome, conteudo in (("lancador.py", LANCADOR),
                               ("config_teste.json", json.dumps(config, indent=2))):
            dados = conteudo.encode("utf-8")
            info = tarfile.TarInfo(nome)
            info.size, info.mtime = len(dados), time.time()
            tar.addfile(info, io.BytesIO(dados))

    proc = ssh(maquina, f"mkdir -p {pasta_remota()} && tar xzf - -C {pasta_remota()}",
               entrada=buf.getvalue(), binario=True)
    if proc.returncode != 0:
        sys.exit(f"[ERRO] Falha ao enviar arquivos: {proc.stderr.decode(errors='replace')}")
    print(f"    Enviados para ~/{PASTA_REMOTA}/  (imagens: {imagens['IMG_GATEWAY']}, {imagens['IMG_DEVICE']})")


def baixar_imagens(maquina, imagens):
    print("==> [3/6] Baixando as imagens do Docker Hub (pode demorar na primeira vez)...")
    for img in (imagens["IMG_GATEWAY"], imagens["IMG_DEVICE"], "larsid/fogbed-iota-node:v3.0.4-beta"):
        inicio = time.time()
        ssh_ok(maquina, f"docker pull -q {shlex.quote(img)}", timeout=1800,
               mensagem=f"docker pull {img}")
        print(f"    {img}  ({time.time() - inicio:.0f} s)")


def subir_tangle(maquina):
    print(f"==> [4/6] Subindo a Tangle ({NOS_TANGLE} nó + coordenador)...")
    saida = ssh_ok(maquina,
                   f"cd {pasta_remota()} && chmod +x hornet_sem_fogbed.sh && "
                   f"PUBLICAR_PORTAS=0 ./hornet_sem_fogbed.sh {NOS_TANGLE} > tangle.log 2>&1; "
                   f"status=$?; tail -n 25 tangle.log; exit $status",
                   timeout=900, mensagem="Falha ao subir a Tangle")
    print("    " + "\n    ".join(saida.strip().splitlines()[-12:]))
    if "ainda não saudável" in saida:
        print("    Aviso: algum nó não ficou saudável a tempo; o teste segue, mas confira o tangle.log.")

    ip = ssh_ok(maquina, "docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' hornet-node0",
                mensagem="IP do hornet-node0").strip()
    # Grava o IP do nó na configuração do teste
    ssh_ok(maquina,
           f"cd {pasta_remota()} && python3 -c \"import json; c=json.load(open('config_teste.json')); "
           f"c['constantes']['HORNET_IP']='{ip}'; json.dump(c, open('config_teste.json','w'), indent=2)\"",
           mensagem="Gravar HORNET_IP")
    print(f"    HORNET_IP = {ip}")


def iniciar_controlador(maquina):
    print("==> [5/6] Iniciando o experimento em segundo plano (nohup)...")
    # O "cd" fica separado: com "cd ... && nohup ... &", o bash põe em segundo plano
    # um subshell que herda a saída do SSH, e o SSH só retorna quando o experimento acaba.
    ssh_ok(maquina,
           f"cd {pasta_remota()} || exit 1; "
           f"nohup setsid python3 -u lancador.py > execucao.log 2>&1 < /dev/null & "
           f"echo $! > controlador.pid",
           timeout=60, mensagem="Falha ao iniciar o controlador")
    time.sleep(5)
    if not controlador_rodando(maquina):
        print(ssh(maquina, f"tail -n 30 {pasta_remota()}/execucao.log").stdout)
        sys.exit("[ERRO] O controlador terminou logo após iniciar (veja o log acima).")
    print(f"    Rodando. Log na máquina: ~/{PASTA_REMOTA}/execucao.log")


def acompanhar(maquina, intervalo=60):
    print(f"==> [6/6] Acompanhando {maquina} a cada {intervalo} s (Ctrl+C só para de acompanhar)...")
    ultima = ""
    try:
        while True:
            try:
                proc = ssh(maquina, f"tail -c 4000 {pasta_remota()}/execucao.log 2>/dev/null", timeout=60)
                linhas = [l for l in re.split(r"[\r\n]+", proc.stdout) if l.strip()]
                if linhas and linhas[-1] != ultima:
                    ultima = linhas[-1]
                    print(f"    [{datetime.now():%H:%M:%S}] {ultima.strip()}")
                rodando = controlador_rodando(maquina)
            except subprocess.TimeoutExpired:
                print(f"    [{datetime.now():%H:%M:%S}] sem resposta do SSH; o teste continua na máquina, tentando de novo...")
                rodando = True
            if not rodando:
                print("    Controlador terminou.")
                return True
            time.sleep(intervalo)
    except KeyboardInterrupt:
        print(f"\n    Parei de acompanhar. O teste continua em {maquina}.")
        print("    Para voltar: python3 teste_uma_maquina.py acompanhar --senha")
        return False


def coletar(maquina):
    print(f"==> Trazendo os resultados de {maquina}...")
    proc = ssh(maquina,
               f"cd {pasta_remota()} && tar czf - --ignore-failed-read data_relatorio_final "
               f"execucao.log tangle.log config_teste.json 2>/dev/null",
               timeout=1800, binario=True)
    if not proc.stdout:
        print("[ERRO] Nada para trazer (o teste chegou a gerar resultados?).")
        return
    destino = os.path.join(PASTA_LOCAL, maquina)
    os.makedirs(destino, exist_ok=True)
    with tarfile.open(fileobj=io.BytesIO(proc.stdout), mode="r:gz") as tar:
        tar.extractall(destino, filter="data")
    runs = sorted(os.listdir(os.path.join(destino, "data_relatorio_final"))) \
        if os.path.isdir(os.path.join(destino, "data_relatorio_final")) else []
    print(f"    Salvo em {destino}")
    for r in runs:
        meta = os.path.join(destino, "data_relatorio_final", r, "meta.json")
        status = json.load(open(meta)).get("status", "?") if os.path.exists(meta) else "sem meta.json"
        print(f"      {r}: {status}")


def derrubar_tangle(maquina):
    print("==> Derrubando a Tangle...")
    proc = ssh(maquina, f"cd {pasta_remota()} && ./hornet_sem_fogbed.sh parar")
    print("    " + (proc.stdout.strip() or proc.stderr.strip() or "ok"))


def parar(maquina):
    print(f"==> Interrompendo o teste em {maquina}...")
    ssh(maquina, f'pid=$(cat {pasta_remota()}/controlador.pid 2>/dev/null) && kill -INT -- -"$pid" 2>/dev/null; sleep 5; '
                 f'kill -- -"$pid" 2>/dev/null; true')
    # Containers do teste (mesmos nomes do exec_architecture_local_continuous.py)
    nomes = [f"gat{i}" for i in range(len(GATEWAYS))] + \
            [f"dev_{i}_{z}" for i in range(len(GATEWAYS)) for z in range(DEVICES_PER_GATEWAY)]
    ssh(maquina, "docker rm -f " + " ".join(nomes) + " >/dev/null 2>&1; true")
    print(f"    Containers removidos: {', '.join(nomes)}")
    derrubar_tangle(maquina)


# =====================================================================
# MAIN
# =====================================================================

def main():
    ap = argparse.ArgumentParser(description="Teste do sistema em uma máquina do laboratório, por SSH.")
    ap.add_argument("acao", choices=["iniciar", "acompanhar", "coletar", "parar"])
    ap.add_argument("--maquina", default=MAQUINA_PADRAO)
    ap.add_argument("--rodadas", type=int, default=RODADAS_PADRAO)
    ap.add_argument("--minutos", type=float, default=MINUTOS_PADRAO)
    ap.add_argument("--senha", action="store_true", help="pede a senha do SSH uma vez")
    ap.add_argument("--manter-tangle", action="store_true", help="não derruba a Tangle no fim")
    args = ap.parse_args()

    if args.senha and not vm.USAR_SENHA:
        os.environ["SSHPASS"] = getpass.getpass("Senha do SSH: ")
        vm.USAR_SENHA = True
    if vm.USAR_SENHA:
        vm.preparar_askpass()

    m = args.maquina
    if args.acao == "iniciar":
        imagens = ler_imagens()
        print(f"Teste em {m}: {len(GATEWAYS)} gateways x {DEVICES_PER_GATEWAY} devices, "
              f"{args.rodadas} rodada(s) de {args.minutos:g} min\n")
        verificar_maquina(m)
        enviar_arquivos(m, args.rodadas, args.minutos, imagens)
        baixar_imagens(m, imagens)
        subir_tangle(m)
        iniciar_controlador(m)
        terminou = acompanhar(m)
    elif args.acao == "acompanhar":
        terminou = acompanhar(m)
    elif args.acao == "coletar":
        coletar(m)
        return
    else:
        parar(m)
        return

    if terminou:
        coletar(m)
        if not args.manter_tangle:
            derrubar_tangle(m)
        print("\nPronto.")


if __name__ == "__main__":
    main()
