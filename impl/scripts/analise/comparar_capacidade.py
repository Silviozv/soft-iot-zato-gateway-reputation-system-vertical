"""
Compara execuções do teste de capacidade (gateways por máquina).

Para cada execução mostra, desconsiderando os primeiros minutos (aquecimento):
  - memória e CPU somadas por máquina (recursos.csv)
  - tempo das requisições, vazão e falhas (gatX_requests.csv)
  - tempo das leituras e escritas na Tangle (linhas LEDGER_TEMPO dos logs)

Uso (de impl/scripts/analise):
  python3 comparar_capacidade.py ../resultados/distribuido/capacidade_d4/run_1 \
                        ../resultados/distribuido/capacidade_d7/run_1 \
                        ../resultados/distribuido/capacidade_d10/run_1
A primeira execução é a referência: as outras mostram a variação em relação a ela.
"""

import argparse
import csv
import glob
import json
import os
import re
from collections import defaultdict
from datetime import datetime

from abrir_gz import abrir_texto, listar

FMT_CSV = "%Y-%m-%d %H:%M:%S"
LEDGER = re.compile(r"LEDGER_TEMPO (leitura|escrita) ([\d.]+) ms")


def mediana(v):
    v = sorted(v)
    return v[len(v) // 2] if v else float("nan")


def p90(v):
    v = sorted(v)
    return v[int(len(v) * 0.9)] if v else float("nan")


def analisar(pasta, aquecimento_s):
    meta = json.load(open(os.path.join(pasta, "meta.json")))
    gateways = meta["gateways"]
    maquinas = meta["maquinas"]
    por_maquina = defaultdict(int)
    for g in gateways:
        por_maquina[g["maquina"]] += 1
    ram_total = None
    r = {"nome": meta.get("experimento", os.path.basename(pasta)),
         "gw_por_maquina": max(por_maquina.values()),
         "gateways": len(gateways), "maquinas": len(maquinas),
         "pararam": len(meta.get("containers_que_pararam") or [])}

    # Recursos: soma de todos os containers da máquina em cada amostra
    cpu, mem = defaultdict(float), defaultdict(float)
    with open(os.path.join(pasta, "recursos.csv")) as f:
        for x in csv.DictReader(f):
            if float(x["t_s"]) < aquecimento_s:
                continue
            k = (x["maquina"], x["t_s"])
            cpu[k] += float(x["cpu_pct"])
            mem[k] += float(x["mem_mb"])
            if ram_total is None and float(x["mem_pct"]) > 0:
                ram_total = float(x["mem_mb"]) / float(x["mem_pct"]) * 100
    nucleos = max((meta.get("nucleos_cpu") or {}).values(), default=None)
    r["cpu_med"] = mediana(cpu.values()) / 100   # em núcleos
    r["cpu_p90"] = p90(cpu.values()) / 100
    r["cpu_p90_pct"] = r["cpu_p90"] / nucleos * 100 if nucleos else float("nan")
    r["mem_max_gb"] = max(mem.values(), default=0) / 1024
    r["mem_max_pct"] = max(mem.values(), default=0) / ram_total * 100 if ram_total else float("nan")

    # Requisições (depois do aquecimento)
    inicio = None
    linhas = []
    for caminho in glob.glob(os.path.join(pasta, "gat*_requests.csv")):
        with open(caminho) as f:
            for x in csv.DictReader(f):
                s = datetime.strptime(x["start_request_time"], FMT_CSV)
                linhas.append((s, x))
                inicio = s if inicio is None or s < inicio else inicio
    duracoes, concluidas, falhas = [], 0, 0
    ultimo = inicio
    for s, x in linhas:
        if (s - inicio).total_seconds() < aquecimento_s:
            continue
        ultimo = max(ultimo, s)
        if x["status"].startswith("FINISHED"):
            concluidas += 1
            fim = datetime.strptime(x["finish_request_time"], FMT_CSV)
            duracoes.append((fim - s).total_seconds())
        elif x["status"] in ("FAILED", "TIMEOUT", "FAILED_DATA_CONSUMPTION", "FAILED_NO_SERVICES"):
            falhas += 1
    minutos = max((ultimo - inicio).total_seconds() - aquecimento_s, 1) / 60
    r["req_med"] = mediana(duracoes)
    r["req_p90"] = p90(duracoes)
    r["vazao"] = concluidas / minutos / len(gateways)   # requisições por minuto por gateway
    r["falhas_pct"] = falhas / max(concluidas + falhas, 1) * 100

    # Tempo na Tangle (todas as linhas: o log não tem o tempo relativo ao início)
    leit, escr = [], []
    for caminho in listar(pasta, "gat*.log"):
        with abrir_texto(caminho) as f:
            for linha in f:
                m = LEDGER.search(linha)
                if m:
                    (leit if m.group(1) == "leitura" else escr).append(float(m.group(2)))
    r["leit_med"], r["escr_med"] = mediana(leit), mediana(escr)
    return r


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("pastas", nargs="+", help="pastas run_N; a primeira é a referência")
    ap.add_argument("--aquecimento", type=float, default=5, help="minutos iniciais desconsiderados (padrão 5)")
    a = ap.parse_args()

    res = [analisar(p, a.aquecimento * 60) for p in a.pastas]
    ref = res[0]

    def var(chave, r):
        if r is ref or not ref[chave]:
            return ""
        return f" ({(r[chave] / ref[chave] - 1) * 100:+.0f}%)"

    linhas = [
        ("Gateways por máquina", lambda r: f"{r['gw_por_maquina']} ({r['gateways']} em {r['maquinas']} máq.)"),
        ("Memória máx. por máquina", lambda r: f"{r['mem_max_gb']:.1f} GB ({r['mem_max_pct']:.0f}% da RAM)"),
        ("CPU por máquina (mediana)", lambda r: f"{r['cpu_med']:.1f} núcleos"),
        ("CPU por máquina (p90)", lambda r: f"{r['cpu_p90']:.1f} núcleos ({r['cpu_p90_pct']:.0f}%)"),
        ("Requisição (mediana)", lambda r: f"{r['req_med']:.0f} s{var('req_med', r)}"),
        ("Requisição (p90)", lambda r: f"{r['req_p90']:.0f} s{var('req_p90', r)}"),
        ("Vazão por gateway", lambda r: f"{r['vazao']:.2f} req/min{var('vazao', r)}"),
        ("Falhas e timeouts", lambda r: f"{r['falhas_pct']:.1f}%"),
        ("Leitura na Tangle (mediana)", lambda r: f"{r['leit_med']:.0f} ms{var('leit_med', r)}"),
        ("Escrita na Tangle (mediana)", lambda r: f"{r['escr_med']:.0f} ms{var('escr_med', r)}"),
        ("Containers que pararam", lambda r: str(r["pararam"])),
    ]
    larg = max(len(n) for n, _ in linhas)
    colunas = [[f(r) for r in res] for _, f in linhas]
    largc = [max(len(r["nome"]), *(len(c[i]) for c in colunas)) for i, r in enumerate(res)]
    print(" " * larg + " | " + " | ".join(r["nome"].ljust(w) for r, w in zip(res, largc)))
    for (nome, _), c in zip(linhas, colunas):
        print(nome.ljust(larg) + " | " + " | ".join(v.ljust(w) for v, w in zip(c, largc)))
    print(f"\nAquecimento desconsiderado: {a.aquecimento:g} min. Variações em relação a {ref['nome']}.")


if __name__ == "__main__":
    main()
