"""
Apaga imagens Docker de uma lista nas máquinas do laboratório, por SSH.

Só apaga as imagens da lista IMAGENS (ou as passadas em --imagens).
Imagem usada por algum container (rodando ou parado) NÃO é apagada: o
Docker recusa. Remova antes os containers com remover_containers.py.

Sempre mostra o que vai ser apagado e pede confirmação antes.

Uso:
  python3 remover_imagens.py --senha                          # larsid01 a larsid22
  python3 remover_imagens.py --senha --maquinas larsid01 larsid02
  python3 remover_imagens.py --senha --imagens silviozv/python-iot-device:1.0.1
  python3 remover_imagens.py --senha --sim                    # não pede confirmação
"""

import argparse
import getpass
import os
import shlex
import subprocess
from concurrent.futures import ThreadPoolExecutor

import verificar_maquinas as vm

# =====================================================================
# IMAGENS A APAGAR (edite aqui)
# =====================================================================

IMAGENS = [
    "silviozv/soft-iot-gateway-zato-vertical:1.0.0",
    "silviozv/soft-iot-gateway-zato-vertical:1.0.1",
    "silviozv/python-iot-device:1.0.1",
]

TIMEOUT_REMOCAO = 300


def script_listar(imagens):
    """Para cada imagem: se existe na máquina, tamanho e quantos containers a usam."""
    linhas = ["export LC_ALL=C", 'echo "hostname=$(hostname)"']
    for img in imagens:
        q = shlex.quote(img)
        linhas.append(
            f"if docker image inspect {q} >/dev/null 2>&1; then "
            f"echo \"IMG|{img}|sim|$(docker image inspect -f '{{{{.Size}}}}' {q})"
            f"|$(docker ps -aq --filter ancestor={q} | wc -l)\"; "
            f"else echo \"IMG|{img}|nao|0|0\"; fi"
        )
    return "\n".join(linhas) + "\n"


def listar(maquina, imagens):
    r = {"maquina": maquina, "ok": False, "imagens": []}
    try:
        proc = vm.executar_remoto(maquina, "bash -s", script_listar(imagens), vm.TIMEOUT_SSH)
    except subprocess.TimeoutExpired:
        r["erro"] = f"sem resposta em {vm.TIMEOUT_SSH} s"
        return r
    if proc.returncode == 255 or "hostname=" not in proc.stdout:
        r["erro"] = vm.explicar_erro_ssh(proc.stderr)
        return r
    r["ok"] = True
    for linha in proc.stdout.splitlines():
        if linha.startswith("IMG|"):
            _, img, existe, tamanho, usos = linha.split("|")
            r["imagens"].append({
                "imagem": img, "existe": existe == "sim",
                "tamanho_gb": int(tamanho or 0) / 1e9, "containers": int(usos or 0),
            })
    return r


def remover(maquina, imagens):
    """docker image rm, sem forçar (falha se algum container usa a imagem)."""
    comando = "docker image rm " + " ".join(shlex.quote(i) for i in imagens)
    try:
        proc = vm.executar_remoto(maquina, comando, "", TIMEOUT_REMOCAO)
    except subprocess.TimeoutExpired:
        return maquina, False, f"sem resposta em {TIMEOUT_REMOCAO} s"
    erro = proc.stderr.strip().splitlines()[-1] if proc.returncode != 0 and proc.stderr.strip() else ""
    return maquina, proc.returncode == 0, erro


def main():
    ap = argparse.ArgumentParser(description="Apaga imagens Docker de uma lista nas máquinas do laboratório.")
    ap.add_argument("--maquinas", nargs="+", default=vm.MAQUINAS_SSH,
                    help="lista de máquinas (padrão: larsid01 a larsid22)")
    ap.add_argument("--imagens", nargs="+", default=IMAGENS,
                    help="imagens a apagar (padrão: a lista IMAGENS do script)")
    ap.add_argument("--senha", action="store_true", help="pede a senha do SSH uma vez e usa em todas as máquinas")
    ap.add_argument("--sim", action="store_true", help="não pede confirmação")
    args = ap.parse_args()

    if args.senha and not vm.USAR_SENHA:
        # A senha fica só na memória deste processo e dos ssh que ele abre
        os.environ["SSHPASS"] = getpass.getpass("Senha do SSH: ")
        vm.USAR_SENHA = True
    if vm.USAR_SENHA:
        vm.preparar_askpass()

    print("==> Procurando as imagens:")
    for img in args.imagens:
        print(f"    {img}")
    with ThreadPoolExecutor(max_workers=vm.MAX_PARALELO) as ex:
        listas = list(ex.map(lambda m: listar(m, args.imagens), args.maquinas))

    plano = {}
    bloqueadas = []
    for r in listas:
        if not r["ok"]:
            print(f"  {r['maquina']:<10} FALHA: {r['erro']}")
            continue
        for i in r["imagens"]:
            if not i["existe"]:
                continue
            if i["containers"]:
                bloqueadas.append((r["maquina"], i))
            else:
                plano.setdefault(r["maquina"], []).append(i)

    if bloqueadas:
        print("\nNão serão apagadas (usadas por containers; rode antes o remover_containers.py):")
        for maquina, i in bloqueadas:
            print(f"  {maquina:<10} {i['imagem']:<50} {i['containers']} container(s)")

    if not plano:
        print("\nNenhuma imagem para apagar.")
        return

    total = sum(len(v) for v in plano.values())
    espaco = sum(i["tamanho_gb"] for v in plano.values() for i in v)
    print(f"\nSerão APAGADAS {total} imagem(ns) em {len(plano)} máquina(s) (~{espaco:.1f} GB):")
    for maquina, imgs in plano.items():
        for i in imgs:
            print(f"  {maquina:<10} {i['imagem']:<50} {i['tamanho_gb']:.2f} GB")

    if not args.sim:
        resp = input("\nConfirma? Digite 'sim' para continuar: ").strip().lower()
        if resp != "sim":
            print("Cancelado. Nada foi apagado.")
            return

    print("\n==> Apagando...")
    with ThreadPoolExecutor(max_workers=vm.MAX_PARALELO) as ex:
        resultados = list(ex.map(lambda item: remover(item[0], [i["imagem"] for i in item[1]]),
                                 plano.items()))

    ok = 0
    for maquina, sucesso, erro in resultados:
        n = len(plano[maquina])
        if sucesso:
            ok += n
        print(f"  {maquina:<10} {'ok' if sucesso else 'ERRO: ' + erro}  ({n} imagem(ns))")
    print(f"\nTotal: {ok}/{total} imagem(ns) apagada(s).")


if __name__ == "__main__":
    main()
