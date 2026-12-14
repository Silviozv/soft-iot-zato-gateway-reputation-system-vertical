"""
Figura do efeito dos Devices maliciosos na reputação dos Gateways honestos.

Para cada peso do Device (0, 50 e 100%), um painel com a reputação média, minuto a minuto,
dos Gateways honestos separados pela quantidade de Devices maliciosos conectados a eles
(0, 1 ou 2), com a faixa de ± 1 desvio padrão entre as rodadas. Mostra por que Gateways
honestos com Devices maliciosos podem ficar abaixo do limiar (TFP do Gateway no C3) e como
o peso do Device muda a reputação dos que têm apenas um Device malicioso.

Com --com-maliciosos (útil no C4), os Gateways maliciosos entram como mais três grupos:
a cor indica quantos Devices maliciosos o Gateway tem, e a linha, a sua conduta
(contínua para honesto, tracejada para malicioso). Sem a opção, só os honestos aparecem.

Como é calculado (mesmas séries do figura_cenario.py e do metricas.py):
  1. Em cada rodada, as linhas "RANKING:" de todos os logs dão R de cada Gateway a cada
     escolha de fornecedor. O instante zero é a primeira requisição da rodada.
  2. Para cada Gateway, a média dos seus valores em cada minuto; depois, a média entre os
     Gateways do mesmo grupo. Assim, cada Gateway pesa igual.
  3. Entre as rodadas: média e desvio padrão de cada minuto.
O número de Devices maliciosos de cada Gateway vem do meta.json (honestidade < 100).
As séries de cada rodada ficam em run_N/evolucao_gw_devices.json (--refazer recalcula).

Uso:
  python3 figura_reputacao_gateways.py c3
  python3 figura_reputacao_gateways.py c3 --processos 2
Saída: resultados/distribuido/figuras/gateways_por_devices_<c>.pdf e .png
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
from metricas import FMT_CSV, LIMIAR, ler_log, ordem_natural, rodadas_completas

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

VERSAO = 2
GRUPOS = ("0", "1", "2")
GRUPOS_MAL = ("m0", "m1", "m2")   # Gateways maliciosos com 0, 1 ou 2 Devices maliciosos
COR_N = {"0": "#2a78d6", "1": "#eda100", "2": "#eb6834"}
ESTILO_GRUPO = {
    "0": {"cor": "#2a78d6", "linha": "-", "rotulo": "Nenhum Device malicioso"},
    "1": {"cor": "#eda100", "linha": "-.", "rotulo": "Um Device malicioso"},
    "2": {"cor": "#eb6834", "linha": "--", "rotulo": "Dois Devices maliciosos"},
}


def series_por_minuto(pasta):
    """{grupo: {minuto: valor médio}} e quantos Gateways honestos há em cada grupo."""
    meta, gateways = ler_meta(pasta)
    cfg = {g.get("nome", f"gat{i}"): g for i, g in enumerate(meta["gateways"])}
    linhas, ids = ler_csvs(pasta, gateways)
    corrigir = corretor_de_horario(meta, gateways)

    # grupo de cada Gateway honesto = quantos Devices maliciosos ele tem
    grupo_de = {}
    for nome, c in cfg.items():
        tipo = c.get("tipo", "honesto")
        if tipo not in ("honesto", "malicioso", "perturbador"):
            continue
        n_mal = sum(1 for h in c.get("devices", []) if h < 100)
        grupo_de[nome] = ("" if tipo == "honesto" else "m") + str(min(n_mal, 2))

    rankings = []
    for g in gateways:
        caminho = os.path.join(pasta, f"{g['nome']}.log")
        if not existe(caminho):
            continue
        r, _, _ = ler_log(caminho)
        rankings += [(corrigir(g["nome"], h), rk) for h, rk in r]

    inicios = [corrigir(n, datetime.strptime(x["start_request_time"], FMT_CSV))
               for n, rows in linhas.items() for x in rows if x["start_request_time"]]
    t0 = min(inicios)

    valores = defaultdict(lambda: defaultdict(list))   # gateway -> minuto -> valores
    for t, rk in rankings:
        minuto = int((t - t0) // 60)
        if minuto < 0:
            continue
        vistos = set()
        for c in rk:
            nome = ids.get(c["node_id"])
            if nome in grupo_de and nome not in vistos:
                valores[nome][minuto].append(c["reputation"])
                vistos.add(nome)

    todos = GRUPOS + GRUPOS_MAL
    acum = {gr: defaultdict(list) for gr in todos}
    for nome, minutos in valores.items():
        for m, vs in minutos.items():
            acum[grupo_de[nome]][m].append(statistics.mean(vs))
    series = {gr: {str(m): statistics.mean(v) for m, v in sorted(acum[gr].items())} for gr in todos}
    contagem = {gr: sum(1 for g in grupo_de.values() if g == gr) for gr in todos}
    return {"versao": VERSAO, "series": series, "nos": contagem}


def da_rodada(args):
    run, refazer = args
    cache = os.path.join(run, "evolucao_gw_devices.json")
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


NOME_NAO_HONESTO = "malicioso"   # vira "perturbador" no C6 (definido no main)


def estilo_de(gr, com_maliciosos):
    """Cor, linha e rótulo de um grupo. Sem --com-maliciosos, mantém o estilo da Figura 9."""
    if not com_maliciosos:
        return ESTILO_GRUPO[gr]
    n = gr[-1]
    mal = gr.startswith("m")
    qtd = {"0": "nenhum Device malicioso", "1": "um Device malicioso", "2": "dois Devices maliciosos"}[n]
    return {"cor": COR_N[n], "linha": "--" if mal else "-",
            "rotulo": f"Gateway {NOME_NAO_HONESTO if mal else 'honesto'}, {qtd}"}


def desenhar(dados_por_peso, saida, com_maliciosos=False):
    estilo_artigo()
    grupos = GRUPOS + GRUPOS_MAL if com_maliciosos else GRUPOS
    altura = 2.6 if com_maliciosos else 2.2
    fig, eixos = plt.subplots(1, len(PESOS), figsize=(7.16, altura), sharex=True, sharey=True)
    for ax, peso in zip(eixos, PESOS):
        rodadas = dados_por_peso.get(peso, [])
        ax.axhline(LIMIAR, color="#52514e", linestyle=":", linewidth=0.8, zorder=1)
        for gr in grupos:
            minutos, medias, desvios = combinar(rodadas, gr) if rodadas else ([], [], [])
            if not minutos:
                continue
            est = estilo_de(gr, com_maliciosos)
            x = [m + 0.5 for m in minutos]
            ax.fill_between(x, [a - b for a, b in zip(medias, desvios)],
                            [a + b for a, b in zip(medias, desvios)],
                            color=est["cor"], alpha=0.18, linewidth=0, zorder=2)
            ax.plot(x, medias, color=est["cor"], linestyle=est["linha"], linewidth=1.3,
                    label=est["rotulo"], zorder=3)
        ax.set_title(f"Peso do Device: {peso}%" + ("" if rodadas else " (sem dados)"))
        ax.set_ylim(0, 1.02)
        ax.set_xlim(0, 40)
        ax.set_xticks(range(0, 41, 10))
        ax.set_xlabel("Tempo (min)")
    eixos[0].set_ylabel("Reputação ($R$)")
    alcas, rotulos = [], []
    for ax in eixos:
        if not alcas:
            alcas, rotulos = ax.get_legend_handles_labels()
    if alcas and com_maliciosos:
        # ordena para a legenda ter uma linha por conduta do Gateway (3 colunas)
        ordem = {r: i for i, r in enumerate(rotulos)}
        pares = sorted(zip(alcas, rotulos), key=lambda p: (not p[1].startswith("Gateway honesto"), ordem[p[1]]))
        alcas, rotulos = zip(*pares)
        # o matplotlib preenche por coluna: intercala para ficar uma conduta por linha
        if len(alcas) == 6:
            idx = [0, 3, 1, 4, 2, 5]
            alcas, rotulos = [alcas[i] for i in idx], [rotulos[i] for i in idx]
        fig.legend(alcas, rotulos, loc="upper center", ncol=3, bbox_to_anchor=(0.5, 1.0))
        fig.tight_layout(rect=(0, 0, 1, 0.84))
    elif alcas:
        fig.legend(alcas, rotulos, loc="upper center", ncol=len(alcas), bbox_to_anchor=(0.5, 1.0))
        fig.tight_layout(rect=(0, 0, 1, 0.92))
    else:
        fig.tight_layout(rect=(0, 0, 1, 0.92))
    for fmt in ("pdf", "png"):
        fig.savefig(f"{saida}.{fmt}", dpi=300)
    plt.close(fig)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cenario", help="c3 ou c4 (cenários com Devices maliciosos)")
    ap.add_argument("--processos", type=int, default=2)
    ap.add_argument("--com-maliciosos", action="store_true",
                    help="inclui os Gateways maliciosos (linha tracejada), útil no C4")
    ap.add_argument("--refazer", action="store_true", help="ignora os evolucao_gw_devices.json já calculados")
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
    global NOME_NAO_HONESTO
    for runs in runs_por_peso.values():
        for r in runs[:1]:
            try:
                tipos = {g.get("tipo") for g in json.load(open(os.path.join(r, "meta.json")))["gateways"]}
                if "perturbador" in tipos and "malicioso" not in tipos:
                    NOME_NAO_HONESTO = "perturbador"
            except (OSError, KeyError, json.JSONDecodeError):
                pass
    sufixo = "_com_maliciosos" if args.com_maliciosos else ""
    saida = os.path.join(args.saida, f"gateways_por_devices_{cenario}{sufixo}")
    desenhar(dados_por_peso, saida, args.com_maliciosos)

    grupos = GRUPOS + GRUPOS_MAL if args.com_maliciosos else GRUPOS
    for gr in grupos:
        nos = sorted({r["nos"][gr] for rs in dados_por_peso.values() for r in rs})
        print(f"  grupo {gr} (m = Gateway malicioso; número = Devices maliciosos): {nos} por rodada")
    for p, rs in dados_por_peso.items():
        finais = []
        for gr in grupos:
            minutos, medias, _ = combinar(rs, gr)
            ult = [v for m, v in zip(minutos, medias) if m >= 35]
            finais.append(f"{gr}: {statistics.mean(ult):.3f}" if ult else f"{gr}: ---")
        print(f"  peso {p}: reputação média nos últimos 5 min -> " + ", ".join(finais))
    print(f"Figura salva em {saida}.pdf e {saida}.png")


if __name__ == "__main__":
    main()
