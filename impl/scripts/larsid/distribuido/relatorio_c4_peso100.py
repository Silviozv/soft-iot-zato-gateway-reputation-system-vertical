"""
Relatório — Cenário C4 (30% de Gateways e 30% de Devices maliciosos), peso do Device 100%.
Parâmetros comuns em relatorio_base.py. Rodar os três pesos em sequência com:
    python3 rodar_relatorio.py c4

Os maliciosos são sorteados de novo a cada rodada (semente SEMENTE + k na k-ésima rodada
completa); a rodada k tem o mesmo sorteio nos três pesos.
"""

from relatorio_base import *  # noqa: F401,F403
from relatorio_base import montar_gateways, sorteio_por_rodada

NOME = "relatorio_c4_peso100"
DEVICE_REPUTATION_WEIGHT = 100    # % do Device na reputação conjunta (beta = 0.0)
SEMENTE = 2026
FRACAO_GW, FRACAO_DEV = 0.3, 0.3
GATEWAYS_DA_RODADA = sorteio_por_rodada(FRACAO_GW, FRACAO_DEV, SEMENTE)
GATEWAYS = GATEWAYS_DA_RODADA(1)     # usada na validação e no 'parar'; cada rodada troca pela sua
