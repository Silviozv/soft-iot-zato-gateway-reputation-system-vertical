"""
Teste de monopolização — configuração do Cenário C4 (30% de Gateways e 30% de Devices
maliciosos), peso do Device 50%, com a escolha DETERMINÍSTICA do fornecedor.

Única diferença para o relatorio_c4_peso50.py: SELECTION_MODE = 0 (sempre a dupla de maior
reputação conjunta, sem exploração) e 3 rodadas. Os maliciosos usam a mesma semente do C4,
então as rodadas 1, 2 e 3 têm o mesmo sorteio das rodadas 1, 2 e 3 do C4 com peso 50%
(comparação pareada com a roleta).

Rodar com:
    python3 rodar_relatorio.py monop --pesos 50
"""

from relatorio_base import *  # noqa: F401,F403
from relatorio_base import sorteio_por_rodada

NOME = "relatorio_monop_peso50"
RODADAS = 3
DEVICE_REPUTATION_WEIGHT = 50    # % do Device na reputação conjunta (beta = 0.5)

# Escolha determinística: sempre o primeiro do ranking (modo 0, sem exploração)
SELECTION_MODE = 0
EXPLORATION_RATE = 0
TRUST_THRESHOLD = 0

SEMENTE = 2026
FRACAO_GW, FRACAO_DEV = 0.3, 0.3
GATEWAYS_DA_RODADA = sorteio_por_rodada(FRACAO_GW, FRACAO_DEV, SEMENTE)
GATEWAYS = GATEWAYS_DA_RODADA(1)     # usada na validação e no 'parar'; cada rodada troca pela sua
