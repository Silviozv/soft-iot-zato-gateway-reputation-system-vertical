"""
Figura da confiança direta dos Devices separada pelo tipo do Device e do Gateway dono.

Quem avalia o Device é só o Gateway dono (notas gravadas em DEV_EVAL_<device>), e o Gateway
malicioso inverte as notas conforme a sua conduta. Por isso a Cd de um Device depende também
de quem o avalia. A figura mostra quatro grupos:
  Device honesto   em Gateway honesto
  Device malicioso em Gateway honesto
  Device honesto   em Gateway malicioso   (tende a virar falso positivo)
  Device malicioso em Gateway malicioso   (tende a escapar da detecção)

A Cd não depende do peso do Device (o peso só muda a escolha do fornecedor, não as notas do
dono). Por isso, por padrão, a figura tem um painel só, com as rodadas de todos os pesos
juntas. Com --por-peso, um painel por peso.

Como é calculado (mesmas séries do figura_cenario.py e do metricas.py):
  1. Em cada rodada, as linhas "RANKING:" de todos os logs dão Cd de cada Device candidato a
     cada escolha de fornecedor. O instante zero é a primeira requisição da rodada.
  2. Para cada Device, a média dos seus valores em cada minuto; depois, a média entre os
     Devices do mesmo grupo. Assim, cada Device pesa igual.
  3. Entre as rodadas: média e desvio padrão de cada minuto.
A honestidade de cada Device e o seu dono vêm de metricas.honestidade_devices.
As séries de cada rodada ficam em run_N/evolucao_dev_gw.json (--refazer recalcula).

Uso:
  python3 figura_confianca_devices.py c4
  python3 figura_confianca_devices.py c4 --por-peso --processos 2
Saída: resultados/distribuido/figuras/devices_por_gateway_<c>.pdf e .png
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
from figura_cenario import DIR_RESULTADOS, PESOS, estilo_artigo
from grafico_rodada import corretor_de_horario, ler_csvs, ler_meta
from metricas import FMT_CSV, LIMIAR, honestidade_devices, ler_log, ordem_natural, rodadas_completas

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

VERSAO = 1
# grupo = "<tipo do Device>_<tipo do Gateway>"
GRUPOS = ("hon_hon", "mal_hon", "hon_mal", "mal_mal")
ESTILO_GRUPO = {
    "hon_hon": {"cor": "#2a78d6", "linha": "-", "rotulo": "Device honesto, Gateway honesto"},
    "mal_hon": {"cor": "#eb6834", "linha": "--", "rotulo": "Device malicioso, Gateway honesto"},
    "hon_mal": {"cor": "#eda100", "linha": "-.", "rotulo": "Device honesto, Gateway malicioso"},
    "mal_mal": {"cor": "#7a4fbf", "linha": ":", "rotulo": "Device malicioso, Gateway malicioso"},
}


def series_por_minuto(pasta):
    """{grupo: {minuto: valor médio}} e quantos Devices há em cada grupo."""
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
    grupo_de = {}
    for dev, (dono, h) in hon_dev.items():
        tipo_dev = "mal" if h < 100 else "hon"
        tipo_gw = "mal" if dono in gw_mal else "hon"
        grupo_de[dev] = f"{tipo_dev}_{tipo_gw}"

    inicios = [corrigir(n, datetime.strptime(x["start_request_time"], FMT_CSV))
               for n, rows in linhas.items() for x in rows if x["start_request_time"]]
    t0 = min(inicios)

    valores = defaultdict(lambda: defaultdict(list))   # device -> minuto -> valores
    for t, rk in rankings:
        minuto = int((t - t0) // 60)
        if minuto < 0:
            continue
        for c in rk:
            if c["device_id"] in grupo_de:
                valores[c["device_id"]][minuto].append(c["device_reputation"])

    acum = {gr: defaultdict(list) for gr in GRUPOS}
    for dev, minutos in valores.items():
        for m, vs in minutos.items():
            acum[grupo_de[dev]][m].append(statistics.mean(vs))
    series = {gr: {str(m): statistics.mean(v) for m, v in sorted(acum[gr].items())} for gr in GRUPOS}
    contagem = {gr: sum(1 for g in grupo_de.values() if g == gr) for gr in GRUPOS}
    return {"versao": VERSAO, "series": series, "nos": contagem}


def da_rodada(args):
    run, refazer = args
    cache = os.path.join(run, "evolucao_dev_gw.json")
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


def combinar(rodadas, grupo):
    """(minutos, médias, desvios) entre as rodadas que têm aquele minuto."""
    por_minuto = defaultdict(list)
    for r in rodadas:
        for m, v in r["series"][grupo].items():
            por_minuto[int(m)].append(v)
    n_max = max((len(v) for v in por_minuto.values()), default=0)
    minutos = [m for m in sorted(por_minuto) if len(por_minuto[m]) >= max(1, n_max // 2)]
    medias = [statistics.mean(por_minuto[m]) for m in minutos]
    desvios = [statistics.stdev(por_minuto[m]) if len(por_minuto[m]) > 1 else 0 for m in minutos]
    return minutos, medias, desvios


def desenhar_painel(ax, rodadas, titulo):
    ax.axhline(LIMIAR, color="#52514e", linestyle=":", linewidth=0.8, zorder=1)
    for gr in GRUPOS:
        minutos, medias, desvios = combinar(rodadas, gr) if rodadas else ([], [], [])
        if not minutos:
            continue
        est = ESTILO_GRUPO[gr]
        x = [m + 0.5 for m in minutos]
        ax.fill_between(x, [a - b for a, b in zip(medias, desvios)],
                        [a + b for a, b in zip(medias, desvios)],
                        color=est["cor"], alpha=0.18, linewidth=0, zorder=2)
        ax.plot(x, medias, color=est["cor"], linestyle=est["linha"], linewidth=1.3,
                label=est["rotulo"], zorder=3)
    if titulo:
        ax.set_title(titulo)
    ax.set_ylim(0, 1.02)
    ax.set_xlim(0, 40)
    ax.set_xticks(range(0, 41, 10))
    ax.set_xlabel("Tempo (min)")


def desenhar(dados_por_peso, por_peso, saida):
    estilo_artigo()
    if por_peso:
        fig, eixos = plt.subplots(1, len(PESOS), figsize=(7.16, 2.4), sharex=True, sharey=True)
        for ax, peso in zip(eixos, PESOS):
            rodadas = dados_por_peso.get(peso, [])
            desenhar_painel(ax, rodadas, f"Peso do Device: {peso}%" + ("" if rodadas else " (sem dados)"))
        ncol, topo = 2, 0.84
    else:
        # uma coluna do IEEE (3,5 pol.); rodadas de todos os pesos juntas
        fig, ax = plt.subplots(figsize=(3.5, 2.8))
        eixos = [ax]
        desenhar_painel(ax, [r for rs in dados_por_peso.values() for r in rs], None)
        ncol, topo = 1, 0.72
    eixos[0].set_ylabel("Confiança direta ($Cd$)")
    alcas, rotulos = eixos[0].get_legend_handles_labels()
    if alcas:
        fig.legend(alcas, rotulos, loc="upper center", ncol=ncol, bbox_to_anchor=(0.5, 1.0))
    fig.tight_layout(rect=(0, 0, 1, topo))
    for fmt in ("pdf", "png"):
        fig.savefig(f"{saida}.{fmt}", dpi=300)
    plt.close(fig)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cenario", help="c4 (cenário com Gateways e Devices maliciosos)")
    ap.add_argument("--por-peso", action="store_true", help="um painel por peso (padrão: um painel só)")
    ap.add_argument("--processos", type=int, default=2)
    ap.add_argument("--refazer", action="store_true", help="ignora os evolucao_dev_gw.json já calculados")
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

    os.makedirs(args.saida, exist_ok=True)
    sufixo = "_por_peso" if args.por_peso else ""
    saida = os.path.join(args.saida, f"devices_por_gateway_{cenario}{sufixo}")
    desenhar(dados_por_peso, args.por_peso, saida)

    for gr in GRUPOS:
        nos = sorted({r["nos"][gr] for rs in dados_por_peso.values() for r in rs})
        print(f"  {ESTILO_GRUPO[gr]['rotulo']}: {nos} por rodada")
    conjuntos = dict(dados_por_peso)
    conjuntos["todos"] = [r for rs in dados_por_peso.values() for r in rs]
    for p, rs in conjuntos.items():
        finais = []
        for gr in GRUPOS:
            minutos, medias, _ = combinar(rs, gr)
            ult = [v for m, v in zip(minutos, medias) if m >= 35]
            finais.append(f"{gr}: {statistics.mean(ult):.3f}" if ult else f"{gr}: ---")
        print(f"  peso {p}: Cd média nos últimos 5 min -> " + ", ".join(finais))
    print(f"Figura salva em {saida}.pdf e {saida}.png")


if __name__ == "__main__":
    main()
