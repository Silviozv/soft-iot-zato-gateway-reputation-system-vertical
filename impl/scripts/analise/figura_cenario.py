"""
Figura de um cenário para o relatório: evolução da confiança de honestos e maliciosos.

Para cada peso do Device (0, 50 e 100%), um painel com o valor médio, minuto a minuto,
dos nós honestos e dos maliciosos, com a faixa de ± 1 desvio padrão entre as rodadas:
  Gateways: reputação R      (cenários com Gateways maliciosos: C2 e C4)
  Devices:  confiança direta Cd (cenários com Devices maliciosos: C3 e C4)
No C4 a figura tem duas linhas de painéis, uma para cada camada.

Como é calculado (mesmas séries do metricas.py):
  1. Em cada rodada, as linhas "RANKING:" de todos os logs dão R de cada Gateway e Cd de
     cada Device candidato, a cada escolha de fornecedor. O instante zero é a primeira
     requisição da rodada.
  2. Para cada nó, a média dos seus valores em cada minuto; depois, a média entre os nós
     do mesmo tipo (honesto ou malicioso). Assim, cada nó pesa igual, mesmo os pouco vistos.
  3. Entre as rodadas: média e desvio padrão de cada minuto.
As séries por minuto de cada rodada ficam em run_N/evolucao.json e são reaproveitadas
(--refazer recalcula).

Uso:
  python3 figura_cenario.py c2
  python3 figura_cenario.py c4 --processos 3
Saída: resultados/distribuido/figuras/evolucao_<c>.pdf (para o LaTeX) e .png (para conferir).
"""

import argparse
import json
import os
import statistics
import sys
from collections import defaultdict
from datetime import datetime
from multiprocessing import Pool

from abrir_gz import existe
from grafico_rodada import ESTILO, corretor_de_horario, ler_csvs, ler_meta
from metricas import FMT_CSV, LIMIAR, honestidade_devices, ler_log, ordem_natural, rodadas_completas

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

VERSAO = 1
DIR_AQUI = os.path.dirname(os.path.abspath(__file__))
DIR_RESULTADOS = os.path.join(os.path.dirname(DIR_AQUI), "resultados", "distribuido")
PESOS = (0, 50, 100)
CAMADAS = {
    "gateway": {"titulo": "Gateways", "eixo": "Reputação ($R$)"},
    "device": {"titulo": "Devices", "eixo": "Confiança direta ($Cd$)"},
}
TIPOS = ("honesto", "malicioso")


# =====================================================================
# UMA RODADA -> séries por minuto
# =====================================================================

def series_por_minuto(pasta):
    """{camada: {tipo: {minuto: valor médio}}} e quantos nós de cada tipo."""
    meta, gateways = ler_meta(pasta)
    cfg = {g.get("nome", f"gat{i}"): g for i, g in enumerate(meta["gateways"])}
    linhas, ids = ler_csvs(pasta, gateways)
    corrigir = corretor_de_horario(meta, gateways)

    rankings, leituras = [], {}
    for g in gateways:
        caminho = os.path.join(pasta, f"{g['nome']}.log")
        if not existe(caminho):
            continue
        r, _, l = ler_log(caminho)
        rankings += [(corrigir(g["nome"], h), rk) for h, rk in r]
        leituras[g["nome"]] = l

    hon_dev = honestidade_devices(cfg, leituras)
    gw_mal = {n for n, c in cfg.items() if c.get("tipo") in ("malicioso", "perturbador")}
    dev_mal = {d for d, (_, h) in hon_dev.items() if h < 100}

    inicios = [corrigir(n, datetime.strptime(x["start_request_time"], FMT_CSV))
               for n, rows in linhas.items() for x in rows if x["start_request_time"]]
    t0 = min(inicios)

    # nó -> minuto -> valores
    valores = {"gateway": defaultdict(lambda: defaultdict(list)),
               "device": defaultdict(lambda: defaultdict(list))}
    for t, rk in rankings:
        minuto = int((t - t0) // 60)
        if minuto < 0:
            continue
        vistos = set()
        for c in rk:
            nome = ids.get(c["node_id"])
            if nome and nome not in vistos:
                valores["gateway"][nome][minuto].append(c["reputation"])
                vistos.add(nome)
            if c["device_id"] in hon_dev:
                valores["device"][c["device_id"]][minuto].append(c["device_reputation"])

    tipo_de = {"gateway": lambda n: "malicioso" if n in gw_mal else "honesto",
               "device": lambda d: "malicioso" if d in dev_mal else "honesto"}
    saida, contagem = {}, {}
    for camada, por_no in valores.items():
        # média de cada nó no minuto, depois média entre os nós do tipo
        acum = {t: defaultdict(list) for t in TIPOS}
        nos = {t: 0 for t in TIPOS}
        for no, minutos in por_no.items():
            tipo = tipo_de[camada](no)
            nos[tipo] += 1
            for m, vs in minutos.items():
                acum[tipo][m].append(statistics.mean(vs))
        saida[camada] = {t: {str(m): statistics.mean(v) for m, v in sorted(acum[t].items())} for t in TIPOS}
        contagem[camada] = nos
    return {"versao": VERSAO, "series": saida, "nos": contagem}


def da_rodada(args):
    run, refazer = args
    cache = os.path.join(run, "evolucao.json")
    if not refazer and os.path.exists(cache):
        try:
            dados = json.load(open(cache))
            if dados.get("versao") == VERSAO:
                return run, dados
        except (OSError, json.JSONDecodeError):
            pass
    dados = series_por_minuto(run)
    with open(cache, "w", encoding="utf-8") as f:
        json.dump(dados, f)
    return run, dados


# =====================================================================
# ENTRE AS RODADAS
# =====================================================================

def combinar(rodadas, camada, tipo):
    """(minutos, médias, desvios) entre as rodadas que têm aquele minuto."""
    por_minuto = defaultdict(list)
    for r in rodadas:
        for m, v in r["series"][camada][tipo].items():
            por_minuto[int(m)].append(v)
    minutos = sorted(por_minuto)
    # descarta minutos finais com poucas rodadas (a última fração de minuto da rodada)
    n_max = max((len(v) for v in por_minuto.values()), default=0)
    minutos = [m for m in minutos if len(por_minuto[m]) >= max(1, n_max // 2)]
    medias = [statistics.mean(por_minuto[m]) for m in minutos]
    desvios = [statistics.stdev(por_minuto[m]) if len(por_minuto[m]) > 1 else 0 for m in minutos]
    return minutos, medias, desvios


def estilo_artigo():
    plt.rcParams.update({
        "font.family": "serif", "font.serif": ["Times New Roman", "Times", "Nimbus Roman", "DejaVu Serif"],
        "mathtext.fontset": "stix", "font.size": 8, "axes.titlesize": 8, "axes.labelsize": 8,
        "xtick.labelsize": 7, "ytick.labelsize": 7, "legend.fontsize": 7,
        "axes.spines.top": False, "axes.spines.right": False,
        "axes.grid": True, "grid.color": "#e4e3df", "grid.linewidth": 0.6,
        "axes.edgecolor": "#52514e", "legend.frameon": False,
        "figure.facecolor": "white", "axes.facecolor": "white", "savefig.facecolor": "white",
    })


def desenhar(cenario, dados_por_peso, camadas, saida, perturbador=False):
    """perturbador=True (C5, C6): a curva dos Gateways não honestos vira "Perturbadores"."""
    estilo_artigo()
    fig, eixos = plt.subplots(len(camadas), len(PESOS), figsize=(7.16, 2.1 * len(camadas)),
                              sharex=True, sharey=True, squeeze=False)
    for i, camada in enumerate(camadas):
        for j, peso in enumerate(PESOS):
            ax = eixos[i][j]
            rodadas = dados_por_peso.get(peso, [])
            ax.axhline(LIMIAR, color="#52514e", linestyle=":", linewidth=0.8, zorder=1)
            for tipo in TIPOS:
                minutos, medias, desvios = combinar(rodadas, camada, tipo) if rodadas else ([], [], [])
                if not minutos:
                    continue
                est = ESTILO[tipo]
                rotulo = tipo.capitalize() + "s"
                if perturbador and camada == "gateway" and tipo == "malicioso":
                    est, rotulo = ESTILO["perturbador"], "Perturbadores"
                x = [m + 0.5 for m in minutos]      # centro do minuto
                ax.fill_between(x, [a - b for a, b in zip(medias, desvios)],
                                [a + b for a, b in zip(medias, desvios)],
                                color=est["cor"], alpha=0.18, linewidth=0, zorder=2)
                ax.plot(x, medias, color=est["cor"], linestyle=est["linha"], linewidth=1.3,
                        label=rotulo, zorder=3)
            titulo = f"Peso do Device: {peso}%"
            if not rodadas:
                titulo += " (sem dados)"
            ax.set_title(titulo)
            ax.set_ylim(0, 1.02)
            ax.set_xlim(0, 40)
            ax.set_xticks(range(0, 41, 10))
            if j == 0:
                ax.set_ylabel(CAMADAS[camada]["eixo"])
            if i == len(camadas) - 1:
                ax.set_xlabel("Tempo (min)")
    alcas, rotulos = eixos[0][0].get_legend_handles_labels()
    for linha in eixos:
        for ax in linha:
            if not alcas:
                alcas, rotulos = ax.get_legend_handles_labels()
    if alcas:
        fig.legend(alcas, rotulos, loc="upper center", ncol=len(alcas), bbox_to_anchor=(0.5, 1.0))
    fig.tight_layout(rect=(0, 0, 1, 0.93 if len(camadas) == 1 else 0.96))
    for fmt in ("pdf", "png"):
        fig.savefig(f"{saida}.{fmt}", dpi=300)
    plt.close(fig)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cenario", help="c2, c3 ou c4 (ou o prefixo de outra configuração, ex.: teste)")
    ap.add_argument("--camadas", nargs="+", choices=list(CAMADAS),
                    help="padrão: as camadas que têm maliciosos no cenário")
    ap.add_argument("--processos", type=int, default=3)
    ap.add_argument("--refazer", action="store_true", help="ignora os evolucao.json já calculados")
    ap.add_argument("--saida", default=os.path.join(DIR_RESULTADOS, "figuras"))
    args = ap.parse_args()

    cenario = args.cenario.lower()
    runs_por_peso = {}
    for p in PESOS:
        pasta = os.path.join(DIR_RESULTADOS, f"relatorio_{cenario}_peso{p}")
        if os.path.isdir(pasta):
            runs_por_peso[p] = sorted(rodadas_completas(pasta)[0], key=ordem_natural)
    tarefas = [(r, args.refazer) for runs in runs_por_peso.values() for r in runs]
    if not tarefas:
        sys.exit(f"Nenhuma rodada completa em relatorio_{cenario}_peso*.")
    print(f"{len(tarefas)} rodada(s): " + ", ".join(f"peso {p}: {len(r)}" for p, r in runs_por_peso.items()))

    with Pool(max(1, args.processos)) as pool:
        resultados = dict(pool.imap_unordered(da_rodada, tarefas))
    dados_por_peso = {p: [resultados[r] for r in runs] for p, runs in runs_por_peso.items()}

    camadas = args.camadas
    if not camadas:
        tem_mal = lambda c: any(r["nos"][c]["malicioso"] for rs in dados_por_peso.values() for r in rs)
        camadas = [c for c in CAMADAS if tem_mal(c)] or ["gateway"]
    # cenário com perturbadores (e sem maliciosos)? lê o meta.json da primeira rodada
    tipos_gw = set()
    for runs in runs_por_peso.values():
        for r in runs[:1]:
            try:
                tipos_gw |= {g.get("tipo", "honesto") for g in json.load(open(os.path.join(r, "meta.json")))["gateways"]}
            except (OSError, KeyError, json.JSONDecodeError):
                pass
    perturbador = "perturbador" in tipos_gw and "malicioso" not in tipos_gw
    os.makedirs(args.saida, exist_ok=True)
    saida = os.path.join(args.saida, f"evolucao_{cenario}")
    desenhar(cenario, dados_por_peso, camadas, saida, perturbador)

    for c in camadas:
        nos = {t: sorted({r["nos"][c][t] for rs in dados_por_peso.values() for r in rs}) for t in TIPOS}
        print(f"  {CAMADAS[c]['titulo']}: honestos {nos['honesto']}, maliciosos {nos['malicioso']} por rodada")
    print(f"Figura salva em {saida}.pdf e {saida}.png")


if __name__ == "__main__":
    main()
