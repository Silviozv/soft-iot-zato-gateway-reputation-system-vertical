"""
Métricas de confiança e de infraestrutura de uma execução (ou de todas as rodadas de um cenário).

Confiança (valores finais vêm das linhas "RANKING:" dos logs, que todo requisitor grava
a cada escolha com R de cada Gateway e Cd de cada Device candidato):
  TDM        maliciosos que terminaram com valor < 0,5 / total de maliciosos
  TFP        honestos que terminaram com valor < 0,5 / total de honestos
  PR         média de |valor final - comportamento real|
             Device: real = honestidade do Device
             Gateway: real = honestidade do Gateway x honestidade média dos seus Devices
                      (o requisitor avalia o dado entregue pela dupla)
  TC         requisições atendidas por provedor honesto / requisições atendidas
  TRM        1 - (fração maliciosa observada / fração maliciosa de uma escolha aleatória)
             A escolha aleatória usa os mesmos candidatos de cada RANKING.
  T_det      minutos desde o início até o valor cair abaixo de 0,5 e não voltar (média dos detectados)
  Cobertura  Gateways escolhidos ao menos uma vez / total de Gateways

  TDM, TFP, PR e T_det saem separados para Gateways e Devices.
  TC e TRM saem em dois níveis: pelo Gateway provedor e pela dupla (Gateway e Device honestos).

Infraestrutura:
  TR         escritas na Tangle com status 200 / duração (s)
  LOLE       tempo médio de escrita e de leitura (linhas "LEDGER_TEMPO" dos logs)
  CPU/Mem    média de recursos.csv por container, depois média entre os containers do papel

A honestidade de cada Device é ligada ao seu ID pela fração de leituras válidas que o
próprio Gateway registrou ("[AVALIACAO DEVICE] ... valores=[...]"): dentro de cada Gateway,
o Device com menos leituras válidas recebe a menor honestidade configurada.

Uso:
  python3 metricas.py ../resultados/distribuido/<cenario>          # todas as rodadas
  python3 metricas.py ../resultados/distribuido/<cenario>/run_1    # uma rodada
"""

import argparse
import ast
import csv
import json
import os
import re
import statistics
from collections import defaultdict
from datetime import datetime

from grafico_evolucao import corretor_de_horario, ler_csvs, ler_meta

FMT_CSV = "%Y-%m-%d %H:%M:%S"
FMT_LOG = "%Y-%m-%d %H:%M:%S,%f"
LIMIAR = 0.5

RE_TEMPO = re.compile(r"LEDGER_TEMPO (escrita|leitura) ([0-9.]+) ms \S+ (\d+)")
RE_AVAL_DEV = re.compile(r"\[AVALIACAO DEVICE\] device=(\S+) .*?valores=(\[[^\]]*\])")


def media(xs):
    return statistics.mean(xs) if xs else None


def razao(a, b):
    return a / b if b else None


# =====================================================================
# LEITURA DOS LOGS (uma passada por arquivo)
# =====================================================================

def ler_log(caminho):
    """Rankings, tempos de acesso à Tangle e leituras recebidas dos Devices."""
    rankings, tempos = [], {"escrita": [], "leitura": []}
    leituras = defaultdict(lambda: [0, 0])  # device -> [válidas, total]
    with open(caminho, errors="replace") as f:
        for linha in f:
            if "LEDGER_TEMPO" in linha:
                m = RE_TEMPO.search(linha)
                if m and m.group(3) == "200":
                    tempos[m.group(1)].append(float(m.group(2)))
            elif "RANKING: [" in linha:
                i, fim = linha.find("RANKING: ["), linha.rfind("]")
                try:
                    rankings.append((datetime.strptime(linha[:23], FMT_LOG),
                                     ast.literal_eval(linha[i + 9:fim + 1])))
                except (ValueError, SyntaxError):
                    pass
            elif "[AVALIACAO DEVICE]" in linha:
                m = RE_AVAL_DEV.search(linha)
                if not m:
                    continue
                for v in ast.literal_eval(m.group(2)):
                    try:
                        ok = 0.0 <= float(v) <= 100.0
                    except ValueError:
                        ok = False
                    leituras[m.group(1)][0] += ok
                    leituras[m.group(1)][1] += 1
    return rankings, tempos, leituras


# =====================================================================
# UMA RODADA
# =====================================================================

def honestidade_devices(gateways_cfg, leituras_por_gw):
    """device_id -> (gateway, honestidade configurada)."""
    hon = {}
    for nome, cfg in gateways_cfg.items():
        devs = leituras_por_gw.get(nome, {})
        ordem = sorted(devs, key=lambda d: devs[d][0] / max(devs[d][1], 1))
        for dev, h in zip(ordem, sorted(cfg["devices"])):
            hon[dev] = (nome, h)
    return hon


def ultimo_abaixo(serie):
    """(valor final, instante em que caiu abaixo do limiar e não voltou, ou None)."""
    if not serie:
        return None, None
    final = serie[-1][1]
    if final >= LIMIAR:
        return final, None
    i = len(serie) - 1
    while i > 0 and serie[i - 1][1] < LIMIAR:
        i -= 1
    return final, serie[i][0]


def taxas(finais, maliciosos):
    mal = [n for n in finais if n in maliciosos]
    hon = [n for n in finais if n not in maliciosos]
    tdm = razao(sum(finais[n] < LIMIAR for n in mal), len(mal))
    tfp = razao(sum(finais[n] < LIMIAR for n in hon), len(hon))
    return tdm, tfp, len(mal), len(hon)


def analisar_run(pasta):
    meta, gateways = ler_meta(pasta)
    cfg = {g.get("nome", f"gat{i}"): g for i, g in enumerate(meta["gateways"])}
    linhas, ids = ler_csvs(pasta, gateways)
    corrigir = corretor_de_horario(meta, gateways)

    rankings, tempos, leituras_por_gw = [], {"escrita": [], "leitura": []}, {}
    for g in gateways:
        caminho = os.path.join(pasta, f"{g['nome']}.log")
        if not os.path.exists(caminho):
            continue
        r, t, l = ler_log(caminho)
        rankings += [(corrigir(g["nome"], h), rk) for h, rk in r]
        for k in tempos:
            tempos[k] += t[k]
        leituras_por_gw[g["nome"]] = l

    hon_dev = honestidade_devices(cfg, leituras_por_gw)
    gw_mal = {n for n, c in cfg.items() if c.get("tipo") in ("malicioso", "perturbador")}
    dev_mal = {d for d, (_, h) in hon_dev.items() if h < 100}

    # instante zero: primeira requisição
    inicios = [corrigir(n, datetime.strptime(x["start_request_time"], FMT_CSV))
               for n, rows in linhas.items() for x in rows if x["start_request_time"]]
    t0 = min(inicios)

    # séries de R (Gateway) e Cd (Device) vindas de todos os rankings
    serie_gw, serie_dev = defaultdict(list), defaultdict(list)
    base_gw, base_dupla = [], []
    for t, rk in sorted(rankings, key=lambda p: p[0]):
        vistos = set()
        for c in rk:
            nome = ids.get(c["node_id"])
            if nome and nome not in vistos:
                serie_gw[nome].append((t, c["reputation"]))
                vistos.add(nome)
            serie_dev[c["device_id"]].append((t, c["device_reputation"]))
        cands = [(ids.get(c["node_id"]), c["device_id"]) for c in rk]
        if cands:
            base_gw.append(sum(g in gw_mal for g, _ in cands) / len(cands))
            base_dupla.append(sum(g in gw_mal or d in dev_mal for g, d in cands) / len(cands))

    # valores finais, detecção e precisão
    fin_gw, det_gw, pr_gw = {}, [], []
    for nome, s in serie_gw.items():
        final, t_det = ultimo_abaixo(s)
        fin_gw[nome] = final
        if nome in gw_mal and t_det is not None:
            det_gw.append((t_det - t0) / 60)
        devs = [h for d, (g, h) in hon_dev.items() if g == nome] or cfg[nome]["devices"]
        real = cfg[nome].get("honestidade", 100) / 100 * statistics.mean(devs) / 100
        pr_gw.append(abs(final - real))

    fin_dev, det_dev, pr_dev = {}, [], []
    for dev, s in serie_dev.items():
        if dev not in hon_dev:
            continue
        final, t_det = ultimo_abaixo(s)
        fin_dev[dev] = final
        if dev in dev_mal and t_det is not None:
            det_dev.append((t_det - t0) / 60)
        pr_dev.append(abs(final - hon_dev[dev][1] / 100))

    # interações efetivamente atendidas
    atendidas = [x for rows in linhas.values() for x in rows
                 if x["id_provider"] and x["status"] in
                 ("FINISHED", "FINISHED_INVALID_DATA", "FAILED_DATA_CONSUMPTION")]
    prov = [(ids.get(x["id_provider"]), x["id_device"]) for x in atendidas]
    obs_gw = razao(sum(g in gw_mal for g, _ in prov), len(prov))
    obs_dupla = razao(sum(g in gw_mal or d in dev_mal for g, d in prov), len(prov))
    escolhidos = {g for g, _ in prov if g}

    tdm_g, tfp_g, n_mg, n_hg = taxas(fin_gw, gw_mal)
    tdm_d, tfp_d, n_md, n_hd = taxas(fin_dev, dev_mal)

    def trm(obs, base):
        b = media(base)
        return None if obs is None or not b else 1 - obs / b

    confianca = {
        "TDM_gateway": tdm_g, "TDM_device": tdm_d,
        "TFP_gateway": tfp_g, "TFP_device": tfp_d,
        "PR_gateway": media(pr_gw), "PR_device": media(pr_dev),
        "TC_gateway": None if obs_gw is None else 1 - obs_gw,
        "TC_dupla": None if obs_dupla is None else 1 - obs_dupla,
        "TRM_gateway": trm(obs_gw, base_gw), "TRM_dupla": trm(obs_dupla, base_dupla),
        "Tdet_gateway_min": media(det_gw), "Tdet_device_min": media(det_dev),
        "Cobertura": razao(len(escolhidos), len(cfg)),
        "_contagens": {
            "gateways_maliciosos": n_mg, "gateways_honestos": n_hg,
            "devices_maliciosos": n_md, "devices_honestos": n_hd,
            "gateways_maliciosos_detectados_tempo": len(det_gw),
            "devices_maliciosos_detectados_tempo": len(det_dev),
            "requisicoes_atendidas": len(prov), "rankings": len(base_gw),
            "devices_mapeados": len(hon_dev),
        },
    }

    # infraestrutura
    duracao_s = meta.get("duracao_minutos", 0) * 60
    recursos = defaultdict(lambda: defaultdict(list))
    caminho = os.path.join(pasta, "recursos.csv")
    if os.path.exists(caminho):
        for x in csv.DictReader(open(caminho)):
            recursos[x["papel"]][x["container"]].append((float(x["cpu_pct"]), float(x["mem_mb"])))

    def por_papel(papel, i):
        return media([media([v[i] for v in vals]) for vals in recursos[papel].values()])

    infra = {
        "TR_escritas_s": razao(len(tempos["escrita"]), duracao_s),
        "LOLE_escrita_ms": media(tempos["escrita"]),
        "LOLE_leitura_ms": media(tempos["leitura"]),
        "CPU_gateway_pct": por_papel("gateway", 0),
        "CPU_tangle_pct": por_papel("tangle", 0),
        "Mem_gateway_MB": por_papel("gateway", 1),
        "Mem_tangle_MB": por_papel("tangle", 1),
        "_contagens": {"escritas": len(tempos["escrita"]), "leituras": len(tempos["leitura"]),
                       "nos_hornet": len(recursos["tangle"]), "gateways": len(recursos["gateway"])},
    }
    return {"run": os.path.basename(os.path.normpath(pasta)),
            "device_reputation_weight": meta.get("device_reputation_weight"),
            "confianca": confianca, "infraestrutura": infra}


# =====================================================================
# SAÍDA
# =====================================================================

def combinar(resultados, bloco):
    chaves = [k for k in resultados[0][bloco] if not k.startswith("_")]
    saida = {}
    for k in chaves:
        vals = [r[bloco][k] for r in resultados if r[bloco][k] is not None]
        saida[k] = {"media": media(vals),
                    "desvio": statistics.stdev(vals) if len(vals) > 1 else None,
                    "n": len(vals)}
    return saida


def imprimir(titulo, comb):
    print(f"\n{titulo}")
    for k, v in comb.items():
        m = "—" if v["media"] is None else f"{v['media']:.3f}"
        d = "" if v["desvio"] is None else f" ± {v['desvio']:.3f}"
        print(f"  {k:22s} {m}{d}   (n={v['n']})")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("pasta", help="pasta do cenário (com run_*) ou de uma rodada")
    args = ap.parse_args()

    pasta = os.path.normpath(args.pasta)
    runs = sorted(os.path.join(pasta, d) for d in os.listdir(pasta) if d.startswith("run_"))
    runs = runs or [pasta]

    resultados = []
    for run in runs:
        print(f"Analisando {run}...")
        r = analisar_run(run)
        resultados.append(r)
        json.dump(r, open(os.path.join(run, "metricas.json"), "w"), indent=2, ensure_ascii=False)

    comb = {"confianca": combinar(resultados, "confianca"),
            "infraestrutura": combinar(resultados, "infraestrutura"),
            "rodadas": [r["run"] for r in resultados]}
    if len(runs) > 1 or runs[0] != pasta:
        json.dump(comb, open(os.path.join(pasta, "metricas.json"), "w"), indent=2, ensure_ascii=False)

    print(f"\nPeso do Device: {resultados[0]['device_reputation_weight']}%   rodadas: {len(resultados)}")
    imprimir("Confiança", comb["confianca"])
    imprimir("Infraestrutura", comb["infraestrutura"])
    print("\nContagens da última rodada:", resultados[-1]["confianca"]["_contagens"])


if __name__ == "__main__":
    main()
