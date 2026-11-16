"""
Teste curto antes das execuções do relatório: 2 rodadas de 5 minutos, peso 50%,
com 30% de Gateways e 30% de Devices maliciosos (para todas as métricas terem valor).

    python3 rodar_relatorio.py teste --pesos 50

Depois do teste, apague a pasta resultados/distribuido/relatorio_teste_peso50.
"""

from relatorio_base import *  # noqa: F401,F403
from relatorio_base import montar_gateways

NOME = "relatorio_teste_peso50"
RODADAS = 2
MINUTOS = 5
DEVICE_REPUTATION_WEIGHT = 50
SEMENTE = 2026
GATEWAYS = montar_gateways(fracao_gw=0.3, fracao_dev=0.3, semente=SEMENTE)
