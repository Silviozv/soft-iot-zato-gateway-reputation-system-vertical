"""
Relatório — Cenário C1 (0% de Gateways e 0% de Devices maliciosos), peso do Device 100%.
Parâmetros comuns em relatorio_base.py. Rodar os três pesos em sequência com:
    python3 rodar_relatorio.py c1
"""

from relatorio_base import *  # noqa: F401,F403
from relatorio_base import montar_gateways

NOME = "relatorio_c1_peso100"
DEVICE_REPUTATION_WEIGHT = 100    # % do Device na reputação conjunta (beta = 0.0)
SEMENTE = 2026                   # sem maliciosos neste cenário, o sorteio não muda nada
GATEWAYS = montar_gateways(fracao_gw=0.0, fracao_dev=0.0, semente=SEMENTE)
