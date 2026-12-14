"""
Gráficos da evolução da confiança ao longo de uma execução.

Gera, na pasta <run>/graficos/:
  reputacao_gateways.png   reputação R de cada gateway ao longo do tempo
  confianca_devices.png    confiança direta média dos devices de cada gateway
  credibilidade.png        credibilidade de cada gateway como avaliador
  escolhas.png             quantas vezes cada gateway foi escolhido como fornecedor

De onde vêm os dados:
  - R e confiança dos devices: linhas "RANKING:" do log de um gateway observador,
    que a cada requisição calcula esses valores para todos os candidatos.
    O observador não aparece no próprio ranking, então seus valores vêm de um
    segundo observador.
  - Credibilidade e escolhas: arquivos <gat>_requests.csv.

Os horários são corrigidos pela diferença de relógio de cada máquina
(meta.json -> diferenca_relogios_s), quando existir.

Uso:
  python3 grafico_rodada.py ../resultados/distribuido/relatorio_c2_peso50/run_1
  python3 grafico_rodada.py <run> --observadores gat2 gat4 --pdf
"""

import argparse
import ast
import csv
import json
import os
from collections import Counter, defaultdict
from datetime import datetime

from abrir_gz import abrir_texto, existe

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

# Cor e estilo de linha por tipo (a linha diferencia os tipos mesmo sem cor)
ESTILO = {
    "honesto":     {"cor": "#2a78d6", "linha": "-"},
    "malicioso":   {"cor": "#eb6834", "linha": "--"},
    "egoista":     {"cor": "#1baf7a", "linha": ":"},
    "perturbador": {"cor": "#eda100", "linha": "-."},
}
TIPO_POR_NUMERO = {1: "honesto", 2: "malicioso", 3: "egoista", 4: "perturbador"}

TINTA = "#0b0b0b"
TINTA_2 = "#52514e"
GRADE = "#e4e3df"
FUNDO = "#fcfcfb"

FMT_CSV = "%Y-%m-%d %H:%M:%S"
FMT_LOG = "%Y-%m-%d %H:%M:%S,%f"
MAX_ROTULOS = 4   # no máximo 4 linhas com o nome escrito no gráfico


# =====================================================================
# LEITURA
# =====================================================================

def ler_meta(pasta):
    meta = json.load(open(os.path.join(pasta, "meta.json")))
    gateways = []
    for i, g in enumerate(meta["gateways"]):
        nome = g.get("nome", f"gat{i}")
        tipo = g.get("tipo") or TIPO_POR_NUMERO.get(g.get("node_type"), "honesto")
        gateways.append({"nome": nome, "tipo": tipo, "maquina": g.get("maquina")})
    return meta, gateways


def ler_csvs(pasta, gateways):
    linhas, ids = {}, {}
    for g in gateways:
        caminho = os.path.join(pasta, f"{g['nome']}_requests.csv")
        if not os.path.exists(caminho):
            print(f"[aviso] não achei {caminho}")
            continue
        linhas[g["nome"]] = list(csv.DictReader(open(caminho)))
        for x in linhas[g["nome"]]:
            if x["id_evaluator"]:
                ids[x["id_evaluator"]] = g["nome"]
                break
    return linhas, ids


def ler_ranking(caminho):
    """Lê as linhas 'RANKING:' de um log: lista de (horário, ranking)."""
    pontos = []
    with abrir_texto(caminho) as f:
        for linha in f:
            i = linha.find("RANKING: [")
            if i < 0:
                continue
            fim = linha.rfind("]")
            try:
                ranking = ast.literal_eval(linha[i + 9:fim + 1])
                horario = datetime.strptime(linha[:23], FMT_LOG)
            except (ValueError, SyntaxError):
                continue
            pontos.append((horario, ranking))
    return pontos


# =====================================================================
# SÉRIES
# =====================================================================

def corretor_de_horario(meta, gateways):
    """Corrige o horário de um gateway pela diferença de relógio da máquina dele."""
    dif = meta.get("diferenca_relogios_s") or {}
    maquina = {g["nome"]: g["maquina"] for g in gateways}

    def corrigir(nome, horario):
        d = dif.get(maquina.get(nome)) or 0
        return horario.timestamp() - d
    return corrigir


def series_do_ranking(pasta, observadores, ids, corrigir):
    """{gateway: [(t, R)]} e {gateway: [(t, Cd médio)]} a partir dos logs."""
    rep, cd = defaultdict(list), defaultdict(list)
    for obs in observadores:
        caminho = os.path.join(pasta, f"{obs}.log")
        if not existe(caminho):
            print(f"[aviso] não achei {caminho}")
            continue
        print(f"Lendo o ranking de {obs}.log...")
        for horario, ranking in ler_ranking(caminho):
            t = corrigir(obs, horario)
            por_gw = defaultdict(list)
            for c in ranking:
                nome = ids.get(c["node_id"])
                if nome and nome != obs:
                    por_gw[nome].append(c)
            for nome, cands in por_gw.items():
                # cada gateway vem do primeiro observador que o enxerga
                if rep.get(nome) and rep[nome][0][2] != obs:
                    continue
                rep[nome].append((t, cands[0]["reputation"], obs))
                cd[nome].append((t, sum(c["device_reputation"] for c in cands) / len(cands), obs))
    limpar = lambda d: {k: [(t, v) for t, v, _ in sorted(s)] for k, s in d.items()}
    return limpar(rep), limpar(cd)


def series_credibilidade(linhas, corrigir):
    cred = {}
    for nome, rows in linhas.items():
        s = []
        for x in rows:
            if x["status"] != "FINISHED" or not x["new_credibility_evaluator"]:
                continue
            t = corrigir(nome, datetime.strptime(x["start_request_time"], FMT_CSV))
            if not s and x["old_credibility_evaluator"]:
                s.append((t, float(x["old_credibility_evaluator"])))
            s.append((t, float(x["new_credibility_evaluator"])))
        if s:
            cred[nome] = s
    return cred


def contar_escolhas(linhas, ids):
    escolhas = Counter()
    for rows in linhas.values():
        for x in rows:
            if x["status"] == "FINISHED" and x["id_provider"]:
                escolhas[ids.get(x["id_provider"], x["id_provider"][:8])] += 1
    return escolhas


# =====================================================================
# GRÁFICOS
# =====================================================================

def estilo_base():
    plt.rcParams.update({
        "figure.facecolor": FUNDO, "axes.facecolor": FUNDO,
        "axes.edgecolor": TINTA_2, "axes.labelcolor": TINTA, "text.color": TINTA,
        "xtick.color": TINTA_2, "ytick.color": TINTA_2,
        "axes.spines.top": False, "axes.spines.right": False,
        "axes.grid": True, "grid.color": GRADE, "grid.linewidth": 0.8,
        "font.size": 10, "axes.titlesize": 12, "axes.titleweight": "bold",
        "legend.frameon": False,
    })


def legenda_tipos(ax, tipos):
    alcas = [plt.Line2D([], [], color=ESTILO[t]["cor"], linestyle=ESTILO[t]["linha"], linewidth=2, label=t.capitalize())
             for t in ESTILO if t in tipos]
    ax.legend(handles=alcas, loc="upper left", bbox_to_anchor=(1.01, 1), title="Tipo do gateway")


def grafico_linhas(series, gateways, t0, titulo, eixo_y, saida, destacar_de=None, formatos=("png",)):
    """Uma linha por gateway, colorida pelo tipo. Nomeia até MAX_ROTULOS linhas que se destacam."""
    tipo = {g["nome"]: g["tipo"] for g in gateways}
    fig, ax = plt.subplots(figsize=(10, 4.8))
    finais = {}
    for nome in [g["nome"] for g in gateways]:
        s = series.get(nome)
        if not s:
            continue
        x = [(t - t0) / 60 for t, _ in s]
        y = [v for _, v in s]
        est = ESTILO[tipo[nome]]
        # honestos embaixo, para não esconderem os outros tipos quando os valores coincidem
        ax.plot(x, y, color=est["cor"], linestyle=est["linha"], linewidth=1.6, alpha=0.85,
                zorder=2 if tipo[nome] == "honesto" else 3)
        finais[nome] = (x[-1], y[-1])

    # Nomeia as linhas que mais se afastam do valor de referência (ou nenhuma)
    if destacar_de is not None:
        candidatos = sorted(finais, key=lambda n: -abs(finais[n][1] - destacar_de))
        rotulos = [n for n in candidatos if abs(finais[n][1] - destacar_de) > 0.02][:MAX_ROTULOS]
        # afasta verticalmente rótulos muito próximos
        posicoes, ultimo = {}, None
        for nome in sorted(rotulos, key=lambda n: -finais[n][1]):
            y = finais[nome][1]
            if ultimo is not None and ultimo - y < 0.045:
                y = ultimo - 0.045
            posicoes[nome] = ultimo = y
        for nome, y in posicoes.items():
            ax.annotate(nome, (finais[nome][0], finais[nome][1]), xytext=(finais[nome][0], y),
                        textcoords="data", xycoords="data", va="center", fontsize=9, color=TINTA_2,
                        annotation_clip=False)
        parados = [n for n in finais if abs(finais[n][1] - destacar_de) <= 0.02]
        if parados:
            nomes_tipo = Counter(tipo[n] for n in parados)
            detalhe = ", ".join(f"{q} {t}{'s' if q > 1 else ''}" for t, q in nomes_tipo.items())
            ax.annotate(f"{len(parados)} gateways em {destacar_de} ({detalhe})", (2, destacar_de),
                        xytext=(0, -12), textcoords="offset points", fontsize=9, color=TINTA_2)

    ax.set_title(titulo, loc="left")
    ax.set_xlabel("Tempo desde o início (min)")
    ax.set_ylabel(eixo_y)
    ax.set_ylim(-0.02, 1.05)
    ax.set_xlim(left=0)
    legenda_tipos(ax, set(tipo.values()))
    salvar(fig, saida, formatos)


def grafico_escolhas(escolhas, gateways, saida, formatos=("png",)):
    numero = lambda g: int("".join(c for c in g["nome"] if c.isdigit()) or 0)
    ordem = sorted(gateways, key=lambda g: (escolhas.get(g["nome"], 0), -numero(g)))
    fig, ax = plt.subplots(figsize=(10, max(3, 0.32 * len(ordem) + 1)))
    ax.set_axisbelow(True)
    valores = [escolhas.get(g["nome"], 0) for g in ordem]
    nomes = [g["nome"] if g["tipo"] == "honesto" else f"{g['nome']} ({g['tipo']})" for g in ordem]
    cores = [ESTILO[g["tipo"]]["cor"] for g in ordem]
    hachuras = ["//" if g["tipo"] != "honesto" else "" for g in ordem]
    barras = ax.barh(nomes, valores, color=cores, height=0.7, edgecolor=FUNDO, linewidth=2)
    for b, h in zip(barras, hachuras):
        b.set_hatch(h)
    total = sum(valores) or 1
    for b, v in zip(barras, valores):
        if v:
            ax.text(b.get_width(), b.get_y() + b.get_height() / 2, f" {v} ({100 * v / total:.0f}%)",
                    va="center", fontsize=9, color=TINTA_2)
    ax.set_title("Vezes que cada gateway foi escolhido como fornecedor", loc="left")
    ax.set_xlabel("Requisições atendidas")
    ax.grid(axis="y", visible=False)
    ax.set_xlim(0, max(valores + [1]) * 1.18)
    legenda_tipos(ax, {g["tipo"] for g in gateways})
    salvar(fig, saida, formatos)


def salvar(fig, saida, formatos):
    fig.tight_layout()
    for fmt in formatos:
        fig.savefig(f"{saida}.{fmt}", dpi=200)
    plt.close(fig)
    print(f"  {saida}.{formatos[0]}")


# =====================================================================
# MAIN
# =====================================================================

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("pasta", help="pasta da execução (ex.: ../resultados/distribuido/relatorio_c2_peso50/run_1)")
    ap.add_argument("--observadores", nargs="+",
                    help="gateways cujos logs fornecem R e confiança dos devices (padrão: os 2 primeiros honestos)")
    ap.add_argument("--pdf", action="store_true", help="salva também em PDF (vetorial, bom para o LaTeX)")
    args = ap.parse_args()

    meta, gateways = ler_meta(args.pasta)
    linhas, ids = ler_csvs(args.pasta, gateways)
    corrigir = corretor_de_horario(meta, gateways)
    observadores = args.observadores or [g["nome"] for g in gateways if g["tipo"] == "honesto"][:2]
    formatos = ("png", "pdf") if args.pdf else ("png",)

    rep, cd = series_do_ranking(args.pasta, observadores, ids, corrigir)
    cred = series_credibilidade(linhas, corrigir)
    escolhas = contar_escolhas(linhas, ids)

    inicios = [s[0][0] for d in (rep, cd, cred) for s in d.values() if s]
    if not inicios:
        raise SystemExit("Nenhum dado encontrado.")
    t0 = min(inicios)

    saida = os.path.join(args.pasta, "graficos")
    os.makedirs(saida, exist_ok=True)
    estilo_base()
    print("Gráficos salvos:")
    grafico_linhas(rep, gateways, t0, "Reputação dos gateways ao longo do tempo", "Reputação (R)",
                   os.path.join(saida, "reputacao_gateways"), destacar_de=0.5, formatos=formatos)
    grafico_linhas(cd, gateways, t0, "Confiança direta média dos devices de cada gateway",
                   "Confiança direta (Cd)", os.path.join(saida, "confianca_devices"), formatos=formatos)
    grafico_linhas(cred, gateways, t0, "Credibilidade dos gateways como avaliadores", "Credibilidade",
                   os.path.join(saida, "credibilidade"), formatos=formatos)
    grafico_escolhas(escolhas, gateways, os.path.join(saida, "escolhas"), formatos=formatos)


if __name__ == "__main__":
    main()
