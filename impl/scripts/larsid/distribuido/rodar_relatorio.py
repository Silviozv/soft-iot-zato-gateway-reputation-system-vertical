"""
Roda em sequência os três pesos (0, 50 e 100%) de um cenário do relatório.

  python3 rodar_relatorio.py c1            # relatorio_c1_peso0, peso50 e peso100
  python3 rodar_relatorio.py c1 --pesos 50 # só um peso
  python3 rodar_relatorio.py lim50 lim60 lim70 --pesos 0   # vários cenários em sequência

- Pede a senha do SSH uma vez e a repassa para as três execuções.
- Retoma de onde parou: conta as rodadas já completas de cada peso (run_* com status
  "completo" no meta.json) e executa só as que faltam. Se o computador cair, basta rodar
  'parar' e chamar este script de novo.
- Se um peso falhar, limpa as máquinas ('parar') e segue para o próximo.
- A saída de cada peso também vai para resultados/distribuido/<nome>/execucao.log.

Rode dentro do tmux (de preferência numa máquina do LARSID):
  tmux new -s relatorio
  python3 rodar_relatorio.py c1
  (Ctrl+B, D para sair; tmux attach -t relatorio para voltar)
"""

import argparse
import getpass
import importlib.util
import json
import os
import subprocess
import sys
from datetime import datetime

DIR_AQUI = os.path.dirname(os.path.abspath(__file__))
PASTA_SAIDA = os.path.join(os.path.dirname(os.path.dirname(DIR_AQUI)), "resultados", "distribuido")
EXPERIMENTO = os.path.join(DIR_AQUI, "experimento_distribuido.py")


def log(msg):
    print(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] {msg}", flush=True)


def rodadas_previstas(arquivo):
    sys.path.insert(0, DIR_AQUI)
    spec = importlib.util.spec_from_file_location("cenario", arquivo)
    cfg = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cfg)
    return cfg.NOME, cfg.RODADAS


def rodadas_completas(nome):
    base = os.path.join(PASTA_SAIDA, nome)
    if not os.path.isdir(base):
        return 0
    total = 0
    for d in os.listdir(base):
        meta = os.path.join(base, d, "meta.json")
        if d.startswith("run_") and os.path.exists(meta):
            try:
                total += json.load(open(meta)).get("status") == "completo"
            except json.JSONDecodeError:
                pass
    return total


def executar(acao, arquivo, env, saida=None):
    """Roda o experimento_distribuido.py mostrando a saída no terminal (e num arquivo, se pedido)."""
    cmd = [sys.executable, "-u", EXPERIMENTO, acao, "--config", arquivo]
    proc = subprocess.Popen(cmd, cwd=DIR_AQUI, env=env, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True, bufsize=1)
    arq = open(saida, "a", encoding="utf-8") if saida else None
    for linha in proc.stdout:
        print(linha, end="", flush=True)
        if arq:
            arq.write(linha)
            arq.flush()
    if arq:
        arq.close()
    return proc.wait()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cenarios", nargs="+", help="c1, c2, c3, c4, lim50, ... (um ou mais, em sequência)")
    ap.add_argument("--pesos", nargs="+", type=int, default=[0, 50, 100])
    args = ap.parse_args()

    arquivos = [os.path.join(DIR_AQUI, f"relatorio_{c}_peso{p}.py")
                for c in args.cenarios for p in args.pesos]
    faltando = [a for a in arquivos if not os.path.exists(a)]
    if faltando:
        sys.exit("Arquivos de cenário não encontrados:\n  " + "\n  ".join(faltando))

    plano = []
    for arquivo in arquivos:
        nome, previstas = rodadas_previstas(arquivo)
        feitas = rodadas_completas(nome)
        plano.append((arquivo, nome, max(previstas - feitas, 0), feitas, previstas))

    log(f"Cenário(s) {', '.join(c.upper() for c in args.cenarios)}:")
    for _, nome, faltam, feitas, previstas in plano:
        print(f"    {nome}: {feitas}/{previstas} rodadas completas, faltam {faltam}")
    total = sum(p[2] for p in plano)
    if total == 0:
        log("Nada a fazer: todas as rodadas já estão completas.")
        return
    print(f"    Estimativa: ~{total * 45 / 60:.1f} h (cerca de 45 min por rodada)")

    env = dict(os.environ)
    if not env.get("SSHPASS"):
        env["SSHPASS"] = getpass.getpass("Senha do SSH: ")

    resumo = []
    for arquivo, nome, faltam, feitas, previstas in plano:
        if faltam == 0:
            resumo.append((nome, "já completo"))
            continue
        log(f"===== {nome}: {faltam} rodada(s) =====")
        os.makedirs(os.path.join(PASTA_SAIDA, nome), exist_ok=True)
        saida = os.path.join(PASTA_SAIDA, nome, "execucao.log")
        env_peso = dict(env, TCC_RODADAS=str(faltam))
        try:
            codigo = executar("iniciar", arquivo, env_peso, saida)
        except KeyboardInterrupt:
            log("Interrompido (Ctrl+C). Rode 'parar' para limpar as máquinas antes de recomeçar:")
            print(f"    python3 experimento_distribuido.py parar --config {os.path.basename(arquivo)} --senha")
            sys.exit(1)
        if codigo != 0:
            log(f"[!] {nome} terminou com erro ({codigo}). Limpando as máquinas e seguindo...")
            executar("parar", arquivo, env, saida)
        completas = rodadas_completas(nome)
        resumo.append((nome, f"{completas}/{previstas} rodadas completas"))

    log("Resumo:")
    for nome, estado in resumo:
        print(f"    {nome}: {estado}")
    print("\nMétricas: python3 ../../analise/metricas.py ../../resultados/distribuido/<nome>")


if __name__ == "__main__":
    main()
