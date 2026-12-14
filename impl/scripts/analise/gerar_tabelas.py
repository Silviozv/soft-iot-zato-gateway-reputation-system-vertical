"""
Gera as tabelas da seção de Resultados em LaTeX, a partir dos metricas.json.

  Tabela de confiança de um cenário: uma coluna por peso do Device (0, 50 e 100%),
    lida de relatorio_<c>_peso<P>/metricas.json.
  Tabela de infraestrutura: uma coluna por cenário, com as rodadas dos três pesos juntas,
    lida de relatorio_<c>_infraestrutura.json.

Os valores são média ± desvio padrão das rodadas. Linhas sem valor em nenhum peso (por
exemplo, a TDM no C1, que não tem maliciosos) são omitidas; um valor que falta num peso
aparece como "---". A contagem de maliciosos detectados não aparece no T_det, pois já é dada
pela TDM.

Antes, rode o metricas.py (python3 metricas.py --cenario c2). Depois:
  python3 gerar_tabelas.py c1 c2           # tabelas de confiança do C1 e do C2 + infraestrutura
  python3 gerar_tabelas.py                 # todos os cenários que já têm metricas.json
Saída: resultados/distribuido/tabelas/tabela_<c>.tex e tabela_infraestrutura.tex,
para usar com \\input{} no LaTeX ou copiar.
"""

import argparse
import json
import os
import sys

DIR_AQUI = os.path.dirname(os.path.abspath(__file__))
DIR_RESULTADOS = os.path.join(os.path.dirname(DIR_AQUI), "resultados", "distribuido")
CENARIOS = ("c1", "c2", "c3", "c4")
PESOS = (0, 50, 100)

# (rótulo na tabela, chave no metricas.json, casas decimais); None separa grupos com \hline
LINHAS_CONFIANCA = [
    ("TDM \\textit{Gateway}", "TDM_gateway", 3),
    ("TDM \\textit{Device}", "TDM_device", 3),
    ("TFP \\textit{Gateway}", "TFP_gateway", 3),
    ("TFP \\textit{Device}", "TFP_device", 3),
    None,
    ("PR \\textit{Gateway}", "PR_gateway", 3),
    ("PR \\textit{Device}", "PR_device", 3),
    None,
    ("TC \\textit{Gateway}", "TC_gateway", 3),
    ("TC dupla", "TC_dupla", 3),
    ("TRM \\textit{Gateway}", "TRM_gateway", 3),
    ("TRM dupla", "TRM_dupla", 3),
    None,
    ("$T_{det}$ \\textit{Gateway} (min)", "Tdet_gateway_min", 1),
    ("$T_{det}$ \\textit{Device} (min)", "Tdet_device_min", 1),
    None,
    ("Jain", "Jain_gateway", 3),
]
# linha "dupla" que é juntada à linha "Gateway" anterior quando os valores são iguais
JUNTAR = {"TC_dupla": "TC \\textit{Gateway}", "TRM_dupla": "TRM \\textit{Gateway}"}
# no T_det, a contagem de detectados / maliciosos de cada camada
CONTAGEM_TDET = {"Tdet_gateway_min": ("Det_gateway", "Mal_gateway"),
                 "Tdet_device_min": ("Det_device", "Mal_device")}

LINHAS_INFRA = [
    ("Taxa de escrita (escritas/s)", "TR_escritas_s", 2),
    ("Tempo de escrita (ms)", "LOLE_escrita_ms", 2),
    ("Tempo de leitura (ms)", "LOLE_leitura_ms", 2),
    None,
    ("CPU \\textit{Gateway} (\\%)", "CPU_gateway_pct", 1),
    ("CPU nó Hornet (\\%)", "CPU_tangle_pct", 1),
    ("Memória \\textit{Gateway} (MB)", "Mem_gateway_MB", 0),
    ("Memória nó Hornet (MB)", "Mem_tangle_MB", 0),
]


def ler_json(caminho):
    try:
        return json.load(open(caminho))
    except (OSError, json.JSONDecodeError):
        return None


def numero(v, casas):
    return f"{v:.{casas}f}"


def media_desvio(m, casas):
    """'0.906 $\\pm$ 0.050' a partir de {'media', 'desvio'}; '---' se não houver valor."""
    if not m or m.get("media") is None:
        return "---"
    texto = numero(m["media"], casas)
    if m.get("desvio") is not None and m.get("n", 0) > 1:
        texto += f" $\\pm$ {numero(m['desvio'], casas)}"
    return texto


def contagem(det, mal):
    """'14.5/16': média de detectados (inteiro quando exato) / total de maliciosos."""
    if not det or not mal or det.get("media") is None or not mal.get("media"):
        return ""
    d, t = det["media"], mal["media"]
    fd = f"{d:.0f}" if abs(d - round(d)) < 1e-9 else f"{d:.1f}"
    ft = f"{t:.0f}" if abs(t - round(t)) < 1e-9 else f"{t:.1f}"
    return f"{fd}/{ft}"


def corpo_tabela(linhas, colunas, celula):
    """Linhas LaTeX; omite linhas sem valor em todas as colunas e \\hline repetidos."""
    saida, pendente_hline = [], False
    for linha in linhas:
        if linha is None:
            pendente_hline = bool(saida)
            continue
        rotulo, chave, casas = linha
        celulas = [celula(col, chave, casas) for col in colunas]
        if all(c == "---" for c in celulas):
            continue
        # "X Gateway" seguido de "X dupla" com os mesmos valores (sem Devices maliciosos): uma linha só, "X"
        if chave in JUNTAR:
            ultimo = saida[-1] if saida else ""
            rot_gw = JUNTAR[chave]
            if ultimo.startswith(rot_gw + " & ") and ultimo == f"{rot_gw} & " + " & ".join(celulas) + " \\\\":
                saida[-1] = f"{rotulo.split()[0]} & " + " & ".join(celulas) + " \\\\"
                continue
        if pendente_hline:
            saida.append("\\hline")
            pendente_hline = False
        saida.append(f"{rotulo} & " + " & ".join(celulas) + " \\\\")
    return saida


def tabela_confianca(cenario):
    dados = {p: ler_json(os.path.join(DIR_RESULTADOS, f"relatorio_{cenario}_peso{p}", "metricas.json"))
             for p in PESOS}
    faltando = [p for p, d in dados.items() if d is None]
    if len(faltando) == len(PESOS):
        return None, f"{cenario}: nenhum metricas.json (rode: python3 metricas.py --cenario {cenario})"
    aviso = f"{cenario}: falta o metricas.json do(s) peso(s) {faltando}" if faltando else None

    def celula(peso, chave, casas):
        conf = (dados[peso] or {}).get("confianca", {})
        if chave.endswith("#cont"):
            base = chave[:-len("#cont")]
            if media_desvio(conf.get(base), casas) == "---":
                return "---"
            det, mal = CONTAGEM_TDET[base]
            return contagem(conf.get(det), conf.get(mal)) or "---"
        return media_desvio(conf.get(chave), casas)

    n = {p: (d or {}).get("confianca", {}).get("TFP_gateway", {}).get("n") for p, d in dados.items()}
    c = cenario.upper()
    linhas = [
        "% Gerado por analise/gerar_tabelas.py a partir de relatorio_"
        f"{cenario}_peso*/metricas.json (rodadas por peso: {n})",
        "\\begin{table}[htbp]",
        "\\centering",
        f"\\caption{{Métricas de confiança do cenário {c} para cada peso da confiança direta do "
        "\\textit{Device} (média $\\pm$ desvio padrão das execuções).}",
        f"\\label{{tab:res_{cenario}}}",
        "\\footnotesize",
        "\\setlength{\\tabcolsep}{3pt}",
        "\\begin{tabular}{lccc}",
        "\\hline",
        "\\textbf{Métrica} & \\textbf{0\\%} & \\textbf{50\\%} & \\textbf{100\\%} \\\\",
        "\\hline",
        *corpo_tabela(LINHAS_CONFIANCA, PESOS, celula),
        "\\hline",
        "\\end{tabular}",
        "\\end{table}",
    ]
    return "\n".join(linhas) + "\n", aviso


def tabela_infraestrutura(cenarios):
    dados = {}
    for c in cenarios:
        d = ler_json(os.path.join(DIR_RESULTADOS, f"relatorio_{c}_infraestrutura.json"))
        if d:
            dados[c] = d
    if not dados:
        return None, "infraestrutura: nenhum relatorio_<c>_infraestrutura.json"
    cols = [c for c in cenarios if c in dados]
    aviso = None
    sem = [c for c in cenarios if c not in dados]
    if sem:
        aviso = f"infraestrutura: sem dados de {', '.join(sem)}"

    def celula(c, chave, casas):
        return media_desvio(dados[c]["conjunto"].get(chave), casas)

    rodadas = {c: dados[c].get("rodadas") for c in cols}
    linhas = [
        f"% Gerado por analise/gerar_tabelas.py (rodadas por cenário, juntando os três pesos: {rodadas})",
        "\\begin{table}[htbp]",
        "\\centering",
        "\\caption{Métricas de infraestrutura por cenário, com as execuções dos três pesos "
        "(média $\\pm$ desvio padrão). CPU em porcentagem de um núcleo.}",
        "\\label{tab:res_infra}",
        "\\footnotesize",
        "\\setlength{\\tabcolsep}{3pt}",
        "\\begin{tabular}{l" + "c" * len(cols) + "}",
        "\\hline",
        "\\textbf{Métrica} & " + " & ".join(f"\\textbf{{{c.upper()}}}" for c in cols) + " \\\\",
        "\\hline",
        *corpo_tabela(LINHAS_INFRA, cols, celula),
        "\\hline",
        "\\end{tabular}",
        "\\end{table}",
    ]
    return "\n".join(linhas) + "\n", aviso


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cenarios", nargs="*", help="c1 c2 c3 c4 (padrão: todos os que têm dados)")
    ap.add_argument("--saida", default=os.path.join(DIR_RESULTADOS, "tabelas"))
    args = ap.parse_args()

    cenarios = [c.lower() for c in args.cenarios] or list(CENARIOS)
    invalidos = [c for c in cenarios if c not in CENARIOS]
    if invalidos:
        sys.exit(f"Cenário inválido: {', '.join(invalidos)} (use {', '.join(CENARIOS)})")
    os.makedirs(args.saida, exist_ok=True)

    gerados, avisos = [], []
    for c in cenarios:
        tex, aviso = tabela_confianca(c)
        if aviso:
            avisos.append(aviso)
        if tex:
            caminho = os.path.join(args.saida, f"tabela_{c}.tex")
            open(caminho, "w", encoding="utf-8").write(tex)
            gerados.append((caminho, tex))
    tex, aviso = tabela_infraestrutura(cenarios)
    if aviso:
        avisos.append(aviso)
    if tex:
        caminho = os.path.join(args.saida, "tabela_infraestrutura.tex")
        open(caminho, "w", encoding="utf-8").write(tex)
        gerados.append((caminho, tex))

    for caminho, tex in gerados:
        print(f"===== {caminho}\n{tex}")
    for a in avisos:
        print(f"[!] {a}")
    if not gerados:
        sys.exit(1)


if __name__ == "__main__":
    main()
