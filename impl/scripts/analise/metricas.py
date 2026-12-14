"""
Métricas de confiança e de infraestrutura das rodadas de uma configuração (cenário + peso).

Confiança (as séries vêm das linhas "RANKING:" dos logs, que todo requisitor grava a cada
escolha com R de cada Gateway e Cd de cada Device candidato):
  Valor final  média da série nos últimos JANELA_FINAL_MIN minutos da rodada
  TDM        maliciosos com valor final < 0,5 / total de maliciosos
  TFP        honestos com valor final < 0,5 / total de honestos
  PR         média de |valor final - comportamento real|
             Device: real = honestidade do Device
             Gateway: real = honestidade do Gateway x honestidade média dos seus Devices
                      (o requisitor avalia o dado entregue pela dupla)
  TC         requisições atendidas por provedor honesto / requisições atendidas
  TRM        1 - (fração maliciosa observada / fração maliciosa de uma escolha aleatória)
             A escolha aleatória usa os mesmos candidatos de cada RANKING.
  T_det      minutos desde a primeira requisição até o valor cair abaixo de 0,5 e não voltar,
             média dos maliciosos detectados (Det = quantos foram detectados, Mal = total)
  Jain       (soma x)^2 / (n * soma x^2), x = requisições atendidas por cada Gateway honesto
             (honestos nunca escolhidos entram com x = 0)

  TDM, TFP, PR e T_det saem separados para Gateways e Devices.
  TC e TRM saem em dois níveis: pelo Gateway provedor e pela dupla (Gateway e Device honestos).

Infraestrutura:
  TR         escritas na Tangle com status 200 / duração (s)
  Tempos     tempo médio de escrita e de leitura (linhas "LEDGER_TEMPO" dos logs)
  CPU/Mem    média de recursos.csv por container, depois média entre os containers do papel
  Com várias pastas (os três pesos de um cenário), a infraestrutura também sai junta
  (todas as rodadas) em <cenario>_infraestrutura.json, com um aviso se os pesos diferirem.

A honestidade de cada Device é ligada ao seu ID pela fração de leituras válidas que o
próprio Gateway registrou ("[AVALIACAO DEVICE] ... valores=[...]"): dentro de cada Gateway,
o Device com menos leituras válidas recebe a menor honestidade configurada.

Só entram rodadas com status "completo" no meta.json. O resultado de cada rodada fica em
run_N/metricas.json e é reaproveitado nas próximas chamadas (--refazer recalcula tudo).
Os logs podem estar compactados (gatN.log.gz).

Uso:
  python3 metricas.py ../resultados/distribuido/relatorio_c1_peso0     # uma configuração
  python3 metricas.py --cenario c1                                     # os três pesos do C1
  python3 metricas.py ../resultados/distribuido/relatorio_c1_peso0/run_1   # uma rodada
"""

import argparse
import ast
import csv
import json
import os
import re
import statistics
import sys
from collections import Counter, defaultdict
from datetime import datetime
from multiprocessing import Pool

from abrir_gz import abrir_texto, existe
from grafico_rodada import corretor_de_horario, ler_csvs, ler_meta

VERSAO = 2                 # muda quando o cálculo muda: invalida os metricas.json das rodadas
FMT_CSV = "%Y-%m-%d %H:%M:%S"
FMT_LOG = "%Y-%m-%d %H:%M:%S,%f"
LIMIAR = 0.5
JANELA_FINAL_MIN = 5
PESOS = (0, 50, 100)
TOL_PESOS = 0.05           # diferença relativa entre pesos que gera aviso na infraestrutura

DIR_AQUI = os.path.dirname(os.path.abspath(__file__))
DIR_RESULTADOS = os.path.join(os.path.dirname(DIR_AQUI), "resultados", "distribuido")

RE_TEMPO = re.compile(r"LEDGER_TEMPO (escrita|leitura) ([0-9.]+) ms \S+ (\d+)")
RE_AVAL_DEV = re.compile(r"\[AVALIACAO DEVICE\] device=(\S+) .*?valores=(\[[^\]]*\])")
STATUS_ATENDIDA = ("FINISHED", "FINISHED_INVALID_DATA", "FAILED_DATA_CONSUMPTION")


def media(xs):
    return statistics.mean(xs) if xs else None


def razao(a, b):
    return a / b if b else None


def ordem_natural(nome):
    return [int(p) if p.isdigit() else p for p in re.split(r"(\d+)", nome)]


# =====================================================================
# LEITURA DOS LOGS (uma passada por arquivo)
# =====================================================================

def ler_log(caminho):
    """Rankings, tempos de acesso à Tangle e leituras recebidas dos Devices."""
    rankings, tempos = [], {"escrita": [], "leitura": []}
    leituras = defaultdict(lambda: [0, 0])  # device -> [válidas, total]
    with abrir_texto(caminho) as f:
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
    return rankings, tempos, dict(leituras)


# =====================================================================
# AUXILIARES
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


def valor_final(serie, t_fim):
    """Média da série nos últimos JANELA_FINAL_MIN minutos (o último valor, se não houver pontos)."""
    janela = [v for t, v in serie if t >= t_fim - JANELA_FINAL_MIN * 60]
    return statistics.mean(janela) if janela else serie[-1][1]


def instante_deteccao(serie):
    """Início do último trecho abaixo do limiar, se a série termina abaixo dele; senão None."""
    if not serie or serie[-1][1] >= LIMIAR:
        return None
    i = len(serie) - 1
    while i > 0 and serie[i - 1][1] < LIMIAR:
        i -= 1
    return serie[i][0]


def jain(xs):
    soma2 = sum(x * x for x in xs)
    return sum(xs) ** 2 / (len(xs) * soma2) if soma2 else None


def deteccao(series, finais, maliciosos, t0):
    """(detectados, tempos de detecção em minutos) dos maliciosos."""
    detectados, tempos = 0, []
    for n in maliciosos:
        if n not in finais or finais[n] >= LIMIAR:
            continue
        detectados += 1
        t = instante_deteccao(series[n])
        if t is not None:
            tempos.append((t - t0) / 60)
    return detectados, tempos


# =====================================================================
# UMA RODADA
# =====================================================================

def analisar_run(pasta):
    meta, gateways = ler_meta(pasta)
    cfg = {g.get("nome", f"gat{i}"): g for i, g in enumerate(meta["gateways"])}
    linhas, ids = ler_csvs(pasta, gateways)
    corrigir = corretor_de_horario(meta, gateways)

    rankings, tempos, leituras_por_gw = [], {"escrita": [], "leitura": []}, {}
    for g in gateways:
        caminho = os.path.join(pasta, f"{g['nome']}.log")
        if not existe(caminho):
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
    rankings.sort(key=lambda p: p[0])
    for t, rk in rankings:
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
    t_fim = rankings[-1][0] if rankings else t0

    # valores finais e precisão
    fin_gw, pr_gw = {}, []
    for nome, s in serie_gw.items():
        fin_gw[nome] = valor_final(s, t_fim)
        devs = [h for d, (g, h) in hon_dev.items() if g == nome] or cfg[nome]["devices"]
        real = cfg[nome].get("honestidade", 100) / 100 * statistics.mean(devs) / 100
        pr_gw.append(abs(fin_gw[nome] - real))

    fin_dev, pr_dev = {}, []
    for dev, s in serie_dev.items():
        if dev not in hon_dev:
            continue
        fin_dev[dev] = valor_final(s, t_fim)
        pr_dev.append(abs(fin_dev[dev] - hon_dev[dev][1] / 100))

    n_det_gw, det_gw = deteccao(serie_gw, fin_gw, gw_mal, t0)
    n_det_dev, det_dev = deteccao(serie_dev, fin_dev, dev_mal, t0)

    def taxa_abaixo(finais, grupo):
        grupo = [n for n in grupo if n in finais]
        return razao(sum(finais[n] < LIMIAR for n in grupo), len(grupo))

    gw_hon = [n for n in cfg if n not in gw_mal]
    dev_hon = [d for d in hon_dev if d not in dev_mal]

    # interações efetivamente atendidas
    atendidas = [x for rows in linhas.values() for x in rows
                 if x["id_provider"] and x["status"] in STATUS_ATENDIDA]
    prov = [(ids.get(x["id_provider"]), x["id_device"]) for x in atendidas]
    obs_gw = razao(sum(g in gw_mal for g, _ in prov), len(prov))
    obs_dupla = razao(sum(g in gw_mal or d in dev_mal for g, d in prov), len(prov))
    por_gw = Counter(g for g, _ in prov if g)

    def trm(obs, base):
        b = media(base)
        return None if obs is None or not b else 1 - obs / b

    confianca = {
        "TDM_gateway": taxa_abaixo(fin_gw, gw_mal), "TDM_device": taxa_abaixo(fin_dev, dev_mal),
        "TFP_gateway": taxa_abaixo(fin_gw, gw_hon), "TFP_device": taxa_abaixo(fin_dev, dev_hon),
        "PR_gateway": media(pr_gw), "PR_device": media(pr_dev),
        "TC_gateway": None if obs_gw is None else 1 - obs_gw,
        "TC_dupla": None if obs_dupla is None else 1 - obs_dupla,
        "TRM_gateway": trm(obs_gw, base_gw), "TRM_dupla": trm(obs_dupla, base_dupla),
        "Tdet_gateway_min": media(det_gw), "Tdet_device_min": media(det_dev),
        "Det_gateway": n_det_gw, "Mal_gateway": len(gw_mal),
        "Det_device": n_det_dev, "Mal_device": len(dev_mal),
        "Jain_gateway": jain([por_gw.get(n, 0) for n in gw_hon]),
        "_contagens": {
            "gateways_maliciosos": len(gw_mal), "gateways_honestos": len(gw_hon),
            "devices_maliciosos": len(dev_mal), "devices_honestos": len(dev_hon),
            "gateways_detectados_sem_tempo": n_det_gw - len(det_gw),
            "devices_detectados_sem_tempo": n_det_dev - len(det_dev),
            "requisicoes_atendidas": len(prov), "rankings": len(base_gw),
            "devices_mapeados": len(hon_dev),
            "honestos_nunca_escolhidos": sum(por_gw.get(n, 0) == 0 for n in gw_hon),
        },
    }

    # infraestrutura
    duracao_s = meta.get("duracao_minutos", 0) * 60
    recursos = defaultdict(lambda: defaultdict(list))
    caminho = os.path.join(pasta, "recursos.csv")
    if existe(caminho):
        with abrir_texto(caminho) as f:
            for x in csv.DictReader(f):
                try:
                    recursos[x["papel"]][x["container"]].append((float(x["cpu_pct"]), float(x["mem_mb"])))
                except ValueError:
                    pass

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
    return {"versao": VERSAO, "run": os.path.basename(os.path.normpath(pasta)),
            "device_reputation_weight": meta.get("device_reputation_weight"),
            "confianca": confianca, "infraestrutura": infra}


def resultado_da_rodada(args):
    """Usa o metricas.json da rodada se ele for da versão atual; senão calcula e grava."""
    run, refazer = args
    arq = os.path.join(run, "metricas.json")
    if not refazer and os.path.exists(arq):
        try:
            r = json.load(open(arq))
            if r.get("versao") == VERSAO:
                return r, "reaproveitada"
        except json.JSONDecodeError:
            pass
    r = analisar_run(run)
    with open(arq, "w") as f:
        json.dump(r, f, indent=2, ensure_ascii=False)
    return r, "calculada"


# =====================================================================
# VÁRIAS RODADAS
# =====================================================================

def rodadas_completas(pasta):
    """(rodadas completas, rodadas ignoradas) de uma configuração."""
    completas, ignoradas = [], []
    for d in sorted(os.listdir(pasta), key=ordem_natural):
        run = os.path.join(pasta, d)
        if not d.startswith("run_") or not os.path.isdir(run):
            continue
        try:
            status = json.load(open(os.path.join(run, "meta.json"))).get("status")
        except (OSError, json.JSONDecodeError):
            status = None
        (completas if status == "completo" else ignoradas).append(run)
    return completas, ignoradas


def combinar(resultados, bloco):
    chaves = [k for k in resultados[0][bloco] if not k.startswith("_")]
    saida = {}
    for k in chaves:
        vals = [r[bloco][k] for r in resultados if r[bloco].get(k) is not None]
        saida[k] = {"media": media(vals),
                    "desvio": statistics.stdev(vals) if len(vals) > 1 else None,
                    "n": len(vals)}
    return saida


def fmt(v, casas=3):
    return "—" if v is None else f"{v:.{casas}f}"


def imprimir(titulo, comb):
    print(f"\n{titulo}")
    for k, v in comb.items():
        d = "" if v["desvio"] is None else f" ± {v['desvio']:.3f}"
        print(f"  {k:22s} {fmt(v['media'])}{d}   (n={v['n']})")


def analisar_configuracao(pasta, refazer, processos):
    runs, ignoradas = rodadas_completas(pasta)
    for run in ignoradas:
        print(f"[!] Ignorando {run}: rodada sem status 'completo'")
    if not runs:
        print(f"[!] Nenhuma rodada completa em {pasta}")
        return None

    print(f"\n=== {os.path.basename(os.path.normpath(pasta))}: {len(runs)} rodada(s)")
    with Pool(max(1, min(processos, len(runs)))) as pool:
        saida = pool.map(resultado_da_rodada, [(r, refazer) for r in runs])
    resultados = [r for r, _ in saida]
    calc = sum(s == "calculada" for _, s in saida)
    print(f"    {calc} calculada(s), {len(runs) - calc} reaproveitada(s)")

    comb = {"versao": VERSAO,
            "device_reputation_weight": resultados[0]["device_reputation_weight"],
            "confianca": combinar(resultados, "confianca"),
            "infraestrutura": combinar(resultados, "infraestrutura"),
            "rodadas": [r["run"] for r in resultados]}
    with open(os.path.join(pasta, "metricas.json"), "w") as f:
        json.dump(comb, f, indent=2, ensure_ascii=False)

    print(f"Peso do Device: {comb['device_reputation_weight']}%   rodadas: {len(resultados)}")
    imprimir("Confiança", comb["confianca"])
    imprimir("Infraestrutura", comb["infraestrutura"])
    return resultados


def infraestrutura_conjunta(pastas, por_pasta):
    """Junta a infraestrutura de todas as rodadas das pastas e avisa se os pesos diferem."""
    todos = [r for rs in por_pasta for r in rs]
    conjunto = combinar(todos, "infraestrutura")
    nomes = [os.path.basename(os.path.normpath(p)) for p in pastas]
    separado = {n: combinar(rs, "infraestrutura") for n, rs in zip(nomes, por_pasta)}

    avisos = []
    prefixo = os.path.commonprefix(nomes)
    rotulos = [n[len(prefixo):] or n for n in nomes] if len(nomes) > 1 else nomes
    rotulos = [("peso" + r) if prefixo.endswith("peso") else r for r in rotulos]
    print(f"\n=== Infraestrutura conjunta ({len(todos)} rodadas)")
    print(f"  {'métrica':18s} " + " ".join(f"{r[-10:]:>10s}" for r in rotulos) + f" {'conjunto':>18s}  dif.")
    for k, v in conjunto.items():
        medias = [separado[n][k]["media"] for n in nomes]
        validas = [m for m in medias if m is not None]
        dif = (max(validas) - min(validas)) / v["media"] if len(validas) > 1 and v["media"] else 0
        desvios = [separado[n][k]["desvio"] or 0 for n in nomes]
        alerta = dif > TOL_PESOS and (max(validas) - min(validas)) > 2 * max(desvios)
        if alerta:
            avisos.append(f"{k}: diferença de {dif:.1%} entre as configurações")
        d = "" if v["desvio"] is None else f" ± {v['desvio']:.2f}"
        print(f"  {k:18s} " + " ".join(f"{fmt(m, 2):>10s}" for m in medias)
              + f" {fmt(v['media'], 2) + d:>18s}  {dif:5.1%}{'  [!]' if alerta else ''}")
    if avisos:
        print("\n[!] As configurações diferem mais que o esperado; confira antes de juntar:")
        for a in avisos:
            print(f"    {a}")
    else:
        print("\nAs configurações têm infraestrutura parecida: podem ser apresentadas juntas.")

    base = os.path.commonprefix(nomes)
    base = re.sub(r"_?peso\d*$", "", base) or "conjunto"
    arq = os.path.join(os.path.dirname(os.path.normpath(pastas[0])), f"{base}_infraestrutura.json")
    with open(arq, "w") as f:
        json.dump({"versao": VERSAO, "configuracoes": nomes, "rodadas": len(todos),
                   "conjunto": conjunto, "por_configuracao": separado, "avisos": avisos},
                  f, indent=2, ensure_ascii=False)
    print(f"Gravado em {arq}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("pastas", nargs="*", help="pastas de configuração (com run_*) ou de uma rodada")
    ap.add_argument("--cenario", help="atalho para os três pesos: c1 = relatorio_c1_peso{0,50,100}")
    ap.add_argument("--refazer", action="store_true", help="recalcula mesmo as rodadas já calculadas")
    ap.add_argument("--processos", type=int, default=3, help="rodadas analisadas ao mesmo tempo (padrão 3)")
    args = ap.parse_args()

    pastas = [os.path.normpath(p) for p in args.pastas]
    if args.cenario:
        pastas += [os.path.join(DIR_RESULTADOS, f"relatorio_{args.cenario}_peso{p}") for p in PESOS]
    if not pastas:
        ap.error("informe uma pasta ou --cenario")
    faltando = [p for p in pastas if not os.path.isdir(p)]
    if faltando:
        sys.exit("Pastas não encontradas:\n  " + "\n  ".join(faltando))

    # uma rodada sozinha
    if len(pastas) == 1 and os.path.exists(os.path.join(pastas[0], "meta.json")):
        r, _ = resultado_da_rodada((pastas[0], args.refazer))
        for bloco in ("confianca", "infraestrutura"):
            print(f"\n{bloco}")
            for k, v in r[bloco].items():
                if not k.startswith("_"):
                    print(f"  {k:22s} {fmt(v)}")
        print("\nContagens:", r["confianca"]["_contagens"])
        return

    por_pasta, validas = [], []
    for p in pastas:
        rs = analisar_configuracao(p, args.refazer, args.processos)
        if rs:
            por_pasta.append(rs)
            validas.append(p)
    if len(validas) > 1:
        infraestrutura_conjunta(validas, por_pasta)


if __name__ == "__main__":
    main()
