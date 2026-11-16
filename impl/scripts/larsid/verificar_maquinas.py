"""
Verifica as máquinas do laboratório por SSH:
  - se a conexão SSH funciona (e, se não, por quê)
  - se o Docker está acessível e o estado do Swarm
  - quais containers estão rodando (e quantos estão parados)
  - carga da CPU e usuários logados (para saber se alguém está usando)

Uso:
  python3 verificar_maquinas.py --senha                    # todas (larsid01 a larsid22)
  python3 verificar_maquinas.py --senha --maquinas larsid01 larsid02
  python3 verificar_maquinas.py --senha --repetir 60       # repete a cada 60 s (Ctrl+C para sair)
  python3 verificar_maquinas.py                            # sem --senha: só funciona com chave SSH
"""

import argparse
import os
import re
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

# =====================================================================
# CONFIGURAÇÃO
# =====================================================================

MAQUINAS_SSH = [f"larsid{i:02d}" for i in range(1, 23)]

OPCOES_SSH = ["-o", "StrictHostKeyChecking=accept-new", "-o", "ConnectTimeout=10"]
TIMEOUT_SSH = 30
MAX_PARALELO = 22

# Containers deste projeto (pelo nome da imagem ou do container); os demais
# aparecem como "outro" (provavelmente de outra pessoa usando a máquina)
FILTRO_PROJETO = re.compile(
    r"silviozv|fogbed-iota|hornet|iota|busybox|^gat|^dev|^node|^coo|swarmteste", re.I)

USAR_SENHA = bool(os.environ.get("SSHPASS"))
SCRIPT_ASKPASS = None  # criado em preparar_askpass()

# Executado em cada máquina (enviado pela entrada padrão)
SCRIPT_REMOTO = r"""
export LC_ALL=C
echo "hostname=$(hostname)"
echo "load=$(cut -d' ' -f1-3 /proc/loadavg)"
echo "usuarios=$(who | wc -l)"
if docker info >/dev/null 2>&1; then
    echo "docker=sim"
    echo "swarm=$(docker info -f '{{.Swarm.LocalNodeState}}')"
    echo "parados=$(docker ps -aq --filter status=exited --filter status=created | wc -l)"
    docker ps --format 'CT|{{.Names}}|{{.Image}}|{{.Status}}|{{.Networks}}'
else
    echo "docker=nao"
fi
"""


# =====================================================================
# SSH
# =====================================================================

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


def executar_remoto(maquina, comando, entrada, timeout):
    """Executa um comando na máquina via SSH, enviando o script pela entrada padrão."""
    env = None
    if USAR_SENHA:
        # O ssh chama o SCRIPT_ASKPASS para obter a senha, em vez de perguntar no terminal
        cmd = ["ssh", *OPCOES_SSH, "-o", "NumberOfPasswordPrompts=1", maquina, comando]
        env = dict(os.environ, SSH_ASKPASS=SCRIPT_ASKPASS, SSH_ASKPASS_REQUIRE="force",
                   DISPLAY=os.environ.get("DISPLAY", ":0"))
    else:
        # BatchMode: sem chave configurada, falha na hora em vez de travar pedindo senha
        cmd = ["ssh", *OPCOES_SSH, "-o", "BatchMode=yes", maquina, comando]
    return subprocess.run(cmd, input=entrada, capture_output=True, text=True, timeout=timeout,
                          env=env, start_new_session=True)


def explicar_erro_ssh(stderr):
    """Traduz o erro do ssh para uma causa curta."""
    texto = stderr.lower()
    if "permission denied" in texto:
        return "senha/chave recusada" if USAR_SENHA else "precisa de senha (use --senha) ou chave"
    if "host key verification failed" in texto or "identification has changed" in texto:
        return "chave do host mudou (veja ~/.ssh/known_hosts)"
    if "connection refused" in texto:
        return "conexão recusada (SSH desligado?)"
    if "timed out" in texto:
        return "sem resposta (timeout)"
    if "no route to host" in texto or "network is unreachable" in texto:
        return "inacessível pela rede"
    if "could not resolve" in texto:
        return "nome não encontrado (veja ~/.ssh/config)"
    linhas = [l for l in stderr.strip().splitlines() if l.strip()]
    return linhas[-1][:60] if linhas else "erro desconhecido"


# =====================================================================
# VERIFICAÇÃO
# =====================================================================

def verificar_maquina(maquina):
    r = {"maquina": maquina, "ssh": "falha", "containers": []}
    inicio = time.time()
    try:
        proc = executar_remoto(maquina, "bash -s", SCRIPT_REMOTO, TIMEOUT_SSH)
    except subprocess.TimeoutExpired:
        r["erro"] = f"sem resposta em {TIMEOUT_SSH} s"
        return r
    r["tempo_s"] = round(time.time() - inicio, 1)

    if proc.returncode == 255 or "hostname=" not in proc.stdout:
        r["erro"] = explicar_erro_ssh(proc.stderr)
        return r

    r["ssh"] = "ok"
    for linha in proc.stdout.splitlines():
        if linha.startswith("CT|"):
            _, nome, imagem, status, redes = (linha.split("|") + [""] * 5)[:5]
            r["containers"].append({
                "nome": nome, "imagem": imagem, "status": status, "redes": redes,
                "projeto": bool(FILTRO_PROJETO.search(nome) or FILTRO_PROJETO.search(imagem)),
            })
        elif "=" in linha:
            chave, valor = linha.split("=", 1)
            r[chave] = valor.strip()
    return r


def imprimir(resultados):
    autenticacao = "senha" if USAR_SENHA else "chave"
    print(f"\nVerificação em {datetime.now():%d/%m/%Y %H:%M:%S}  (autenticação: {autenticacao})\n")

    cab = f"{'Máquina':<10} {'SSH':<4} {'Tempo':>6}  {'Docker':<6} {'Swarm':<9} {'Carga 1m':>8} " \
          f"{'Usuários':>8} {'Rodando':>7} {'Parados':>7}"
    print(cab)
    print("-" * len(cab))
    for r in resultados:
        if r["ssh"] != "ok":
            print(f"{r['maquina']:<10} {'FALHA':<5} {r.get('erro', '')}")
            continue
        load = r.get("load", "").split(" ")[0]
        print(f"{r['maquina']:<10} {'ok':<4} {r['tempo_s']:>5}s  {r.get('docker', '?'):<6} "
              f"{r.get('swarm', '-'):<9} {load:>8} {r.get('usuarios', '?'):>8} "
              f"{len(r['containers']):>7} {r.get('parados', '-'):>7}")

    com_containers = [r for r in resultados if r["containers"]]
    if com_containers:
        print("\nContainers rodando:")
        for r in com_containers:
            print(f"  {r['maquina']} ({len(r['containers'])}):")
            for c in r["containers"]:
                dono = "projeto" if c["projeto"] else "OUTRO"
                print(f"    [{dono:<7}] {c['nome']:<28} {c['imagem']:<45} {c['status']}")

    ok = [r for r in resultados if r["ssh"] == "ok"]
    total = sum(len(r["containers"]) for r in ok)
    outros = sum(1 for r in ok for c in r["containers"] if not c["projeto"])
    print(f"\nResumo: SSH ok em {len(ok)}/{len(resultados)} máquinas | "
          f"{total} container(s) rodando em {len(com_containers)} máquina(s)"
          + (f" | {outros} de OUTRAS pessoas" if outros else ""))

    avisos = []
    for r in ok:
        if r.get("docker") == "nao":
            avisos.append(f"{r['maquina']}: sem acesso ao Docker")
        if r.get("swarm") not in (None, "inactive"):
            avisos.append(f"{r['maquina']}: Swarm '{r['swarm']}'")
        if r.get("usuarios", "0") != "0":
            avisos.append(f"{r['maquina']}: {r['usuarios']} usuário(s) logado(s)")
        try:
            if float(r.get("load", "0").split(" ")[0]) > 2:
                avisos.append(f"{r['maquina']}: carga alta ({r['load'].split(' ')[0]})")
        except ValueError:
            pass
    if avisos:
        print("\nAtenção:")
        for a in avisos:
            print(f"  - {a}")


def main():
    ap = argparse.ArgumentParser(description="Verifica SSH, Docker e containers das máquinas do laboratório.")
    ap.add_argument("--maquinas", nargs="+", default=MAQUINAS_SSH,
                    help="lista de máquinas (padrão: larsid01 a larsid22)")
    ap.add_argument("--senha", action="store_true", help="pede a senha do SSH uma vez e usa em todas as máquinas")
    ap.add_argument("--repetir", type=int, metavar="SEGUNDOS",
                    help="repete a verificação a cada SEGUNDOS (Ctrl+C para sair)")
    args = ap.parse_args()

    global USAR_SENHA
    if args.senha and not USAR_SENHA:
        import getpass
        # A senha fica só na memória deste processo e dos ssh que ele abre
        os.environ["SSHPASS"] = getpass.getpass("Senha do SSH: ")
        USAR_SENHA = True
    if USAR_SENHA:
        preparar_askpass()

    try:
        while True:
            with ThreadPoolExecutor(max_workers=MAX_PARALELO) as executor:
                resultados = list(executor.map(verificar_maquina, args.maquinas))
            if args.repetir:
                print("\033[2J\033[H", end="")  # limpa a tela entre as repetições
            imprimir(resultados)
            if not args.repetir:
                break
            print(f"\nPróxima verificação em {args.repetir} s (Ctrl+C para sair)...")
            time.sleep(args.repetir)
    except KeyboardInterrupt:
        print()


if __name__ == "__main__":
    main()
