"""
Compacta com gzip os arquivos grandes das rodadas completas, sem perder nada.

Em cada pasta run_N com status "completo" no meta.json:
  gatN.log                -> gatN.log.gz
  dados_consolidados.json -> dados_consolidados.json.gz
Os demais arquivos (meta.json, CSVs, metricas.json) ficam como estão.

Segurança:
  - Rodadas sem status "completo" (em andamento ou com falha) não são tocadas.
  - Cada arquivo é compactado num temporário (.gz.parcial). Depois, o .gz é descompactado
    e comparado com o original (SHA-256). Só se forem idênticos o original é apagado.
  - Se o script for interrompido, o original continua lá; o temporário é refeito na próxima vez.

O metricas.py, o grafico_rodada.py e o comparar_capacidade.py leem os .gz direto.
Para ver um log compactado: zcat gat0.log.gz | less   ou   zgrep RANKING gat0.log.gz
Para descompactar:          gunzip gat0.log.gz

Uso:
  python3 compactar_resultados.py ../resultados/distribuido/relatorio_c1_peso0
  python3 compactar_resultados.py ../resultados/distribuido            # todas as configurações
  python3 compactar_resultados.py ../resultados/distribuido --simular  # só mostra o que faria
"""

import argparse
import glob
import gzip
import hashlib
import json
import os
import shutil
import sys
from concurrent.futures import ProcessPoolExecutor

PADROES = ("gat*.log", "dados_consolidados.json")
BLOCO = 1024 * 1024


def rodada_completa(run):
    try:
        return json.load(open(os.path.join(run, "meta.json"))).get("status") == "completo"
    except (OSError, json.JSONDecodeError):
        return False


def achar_rodadas(pastas):
    """Pastas run_* dentro das pastas dadas (aceita a própria rodada, a configuração ou a raiz)."""
    runs = set()
    for p in pastas:
        p = os.path.normpath(p)
        if os.path.basename(p).startswith("run_"):
            runs.add(p)
        runs.update(glob.glob(os.path.join(p, "run_*")))
        runs.update(glob.glob(os.path.join(p, "*", "run_*")))
    return sorted(r for r in runs if os.path.isdir(r))


def sha256_de(f):
    h = hashlib.sha256()
    for bloco in iter(lambda: f.read(BLOCO), b""):
        h.update(bloco)
    return h.hexdigest()


def compactar(caminho):
    """Compacta, confere e apaga o original. Retorna (caminho, bytes antes, bytes depois, erro)."""
    destino, temp = caminho + ".gz", caminho + ".gz.parcial"
    antes = os.path.getsize(caminho)
    try:
        h = hashlib.sha256()
        with open(caminho, "rb") as orig, gzip.open(temp, "wb", compresslevel=6) as gz:
            for bloco in iter(lambda: orig.read(BLOCO), b""):
                h.update(bloco)
                gz.write(bloco)
        with gzip.open(temp, "rb") as gz:
            if sha256_de(gz) != h.hexdigest():
                raise ValueError("o conteúdo descompactado não confere com o original")
        shutil.copystat(caminho, temp)          # mantém a data original do arquivo
        os.replace(temp, destino)
        os.remove(caminho)
        return caminho, antes, os.path.getsize(destino), None
    except Exception as e:  # noqa: BLE001 - qualquer falha deixa o original intacto
        if os.path.exists(temp):
            os.remove(temp)
        return caminho, antes, 0, str(e)


def gb(b):
    return f"{b / 1024 ** 3:.2f} GB"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("pastas", nargs="+", help="pastas de rodada, de configuração ou a raiz dos resultados")
    ap.add_argument("--simular", action="store_true", help="só lista o que seria compactado")
    ap.add_argument("--processos", type=int, default=2, help="arquivos compactados ao mesmo tempo (padrão 2)")
    args = ap.parse_args()

    runs = achar_rodadas(args.pastas)
    if not runs:
        sys.exit("Nenhuma pasta run_* encontrada.")

    arquivos, puladas = [], []
    for run in runs:
        if not rodada_completa(run):
            puladas.append(run)
            continue
        for padrao in PADROES:
            arquivos += [c for c in glob.glob(os.path.join(run, padrao)) if os.path.isfile(c)]

    for run in puladas:
        print(f"[pulada] {run}: sem status 'completo' (em andamento ou com falha)")
    total = sum(os.path.getsize(c) for c in arquivos)
    print(f"{len(runs) - len(puladas)} rodada(s) completa(s), {len(arquivos)} arquivo(s) a compactar ({gb(total)})")
    if not arquivos:
        print("Nada a fazer: tudo já está compactado.")
        return
    if args.simular:
        por_run = {}
        for c in arquivos:
            por_run.setdefault(os.path.dirname(c), []).append(c)
        for run, cs in sorted(por_run.items()):
            print(f"  {run}: {len(cs)} arquivo(s), {gb(sum(os.path.getsize(c) for c in cs))}")
        return

    # prioridade baixa, para não atrapalhar o acompanhamento do experimento
    try:
        os.nice(10)
    except OSError:
        pass

    antes = depois = feitos = 0
    erros = []
    with ProcessPoolExecutor(max_workers=max(1, args.processos)) as ex:
        for i, (c, a, d, erro) in enumerate(ex.map(compactar, arquivos), 1):
            if erro:
                erros.append((c, erro))
                continue
            antes, depois, feitos = antes + a, depois + d, feitos + 1
            if i % 52 == 0 or i == len(arquivos):
                print(f"  {i}/{len(arquivos)} arquivos  ({gb(antes)} -> {gb(depois)})", flush=True)

    print(f"\nCompactados: {feitos} arquivo(s), {gb(antes)} -> {gb(depois)} "
          f"(economia de {gb(antes - depois)})")
    if erros:
        print(f"[!] {len(erros)} arquivo(s) com erro (o original foi mantido):")
        for c, e in erros:
            print(f"    {c}: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
