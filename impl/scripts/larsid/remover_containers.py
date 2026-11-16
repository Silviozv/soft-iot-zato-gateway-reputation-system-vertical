"""
Para e remove containers nas máquinas do laboratório, por SSH.

Por padrão remove SÓ os containers deste projeto (mesmo critério do
verificar_maquinas.py: imagens silviozv/..., fogbed-iota, hornet, nomes gat*,
dev*, node*, coo*...). As máquinas são compartilhadas: containers de outras
pessoas só são removidos com --todos.

Sempre mostra o que vai ser removido e pede confirmação antes.

Uso:
  python3 remover_containers.py --senha                        # só os do projeto, larsid01 a larsid22
  python3 remover_containers.py --senha --maquinas larsid01 larsid02
  python3 remover_containers.py --senha --todos                # TODOS os containers (inclusive de outras pessoas)
  python3 remover_containers.py --senha --sim                  # não pede confirmação
"""

import argparse
import getpass
import os
import subprocess
from concurrent.futures import ThreadPoolExecutor

import verificar_maquinas as vm

TIMEOUT_REMOCAO = 180

# Lista todos os containers (rodando e parados)
SCRIPT_LISTAR = r"""
export LC_ALL=C
echo "hostname=$(hostname)"
docker ps -a --format 'CT|{{.ID}}|{{.Names}}|{{.Image}}|{{.Status}}'
"""


def listar(maquina):
    r = {"maquina": maquina, "ok": False, "containers": []}
    try:
        proc = vm.executar_remoto(maquina, "bash -s", SCRIPT_LISTAR, vm.TIMEOUT_SSH)
    except subprocess.TimeoutExpired:
        r["erro"] = f"sem resposta em {vm.TIMEOUT_SSH} s"
        return r
    if proc.returncode == 255 or "hostname=" not in proc.stdout:
        r["erro"] = vm.explicar_erro_ssh(proc.stderr)
        return r
    r["ok"] = True
    for linha in proc.stdout.splitlines():
        if linha.startswith("CT|"):
            _, cid, nome, imagem, status = (linha.split("|") + [""] * 5)[:5]
            r["containers"].append({
                "id": cid, "nome": nome, "imagem": imagem, "status": status,
                "projeto": bool(vm.FILTRO_PROJETO.search(nome) or vm.FILTRO_PROJETO.search(imagem)),
            })
    return r


def remover(maquina, ids):
    """docker rm -f para (se estiver rodando) e remove de uma vez."""
    try:
        proc = vm.executar_remoto(maquina, "xargs -r docker rm -f", "\n".join(ids) + "\n", TIMEOUT_REMOCAO)
    except subprocess.TimeoutExpired:
        return maquina, 0, f"sem resposta em {TIMEOUT_REMOCAO} s"
    removidos = len([l for l in proc.stdout.splitlines() if l.strip()])
    erro = proc.stderr.strip().splitlines()[-1] if proc.returncode != 0 and proc.stderr.strip() else ""
    return maquina, removidos, erro


def main():
    ap = argparse.ArgumentParser(description="Para e remove containers nas máquinas do laboratório.")
    ap.add_argument("--maquinas", nargs="+", default=vm.MAQUINAS_SSH,
                    help="lista de máquinas (padrão: larsid01 a larsid22)")
    ap.add_argument("--senha", action="store_true", help="pede a senha do SSH uma vez e usa em todas as máquinas")
    ap.add_argument("--todos", action="store_true",
                    help="remove TODOS os containers, inclusive os de outras pessoas")
    ap.add_argument("--sim", action="store_true", help="não pede confirmação")
    args = ap.parse_args()

    if args.senha and not vm.USAR_SENHA:
        # A senha fica só na memória deste processo e dos ssh que ele abre
        os.environ["SSHPASS"] = getpass.getpass("Senha do SSH: ")
        vm.USAR_SENHA = True
    if vm.USAR_SENHA:
        vm.preparar_askpass()

    print("==> Listando containers...")
    with ThreadPoolExecutor(max_workers=vm.MAX_PARALELO) as ex:
        listas = list(ex.map(listar, args.maquinas))

    plano = {}
    preservados = 0
    for r in listas:
        if not r["ok"]:
            print(f"  {r['maquina']:<10} FALHA: {r['erro']}")
            continue
        alvo = [c for c in r["containers"] if args.todos or c["projeto"]]
        preservados += len(r["containers"]) - len(alvo)
        if alvo:
            plano[r["maquina"]] = alvo

    if not plano:
        print("\nNenhum container para remover.")
        if preservados:
            print(f"({preservados} container(s) de outras pessoas mantido(s); use --todos para removê-los.)")
        return

    total = sum(len(v) for v in plano.values())
    print(f"\nSerão PARADOS e REMOVIDOS {total} container(s):")
    for maquina, alvo in plano.items():
        print(f"  {maquina} ({len(alvo)}):")
        for c in alvo:
            dono = "projeto" if c["projeto"] else "OUTRO"
            print(f"    [{dono:<7}] {c['nome']:<28} {c['imagem']:<45} {c['status']}")
    if preservados:
        print(f"\nMantidos: {preservados} container(s) que não são do projeto (use --todos para incluí-los).")
    if args.todos and any(not c["projeto"] for v in plano.values() for c in v):
        print("\nATENÇÃO: a lista inclui containers [OUTRO], provavelmente de outras pessoas.")

    if not args.sim:
        resp = input("\nConfirma a remoção? Digite 'sim' para continuar: ").strip().lower()
        if resp != "sim":
            print("Cancelado. Nada foi removido.")
            return

    print("\n==> Removendo...")
    with ThreadPoolExecutor(max_workers=vm.MAX_PARALELO) as ex:
        resultados = list(ex.map(lambda item: remover(item[0], [c["id"] for c in item[1]]), plano.items()))

    removidos_total = 0
    for maquina, removidos, erro in resultados:
        removidos_total += removidos
        esperado = len(plano[maquina])
        situacao = "ok" if removidos == esperado else f"ERRO: {erro or 'removeu menos que o esperado'}"
        print(f"  {maquina:<10} {removidos}/{esperado} removido(s)  {situacao}")
    print(f"\nTotal: {removidos_total}/{total} container(s) removido(s).")


if __name__ == "__main__":
    main()
