"""
Limite de maliciosos — 70% de Gateways e 0% de Devices maliciosos, peso do Device 0%.

Mesma configuração do Cenário C2 com peso 0% (relatorio_c2_peso0.py), mudando só a fração de
Gateways maliciosos. Com o peso 0%, a escolha do fornecedor usa só a reputação do Gateway, de
forma que o resultado mostra o limite do mecanismo de reputação e credibilidade.
O ponto de 30% vem do próprio C2 (10 rodadas); as frações novas usam 5 rodadas.

Rodar com:
    python3 rodar_relatorio.py lim70 --pesos 0
ou as três frações em sequência:
    python3 rodar_relatorio.py lim50 lim60 lim70 --pesos 0
"""

from relatorio_base import *  # noqa: F401,F403
from relatorio_base import sorteio_por_rodada

NOME = "relatorio_lim70_peso0"
RODADAS = 10
DEVICE_REPUTATION_WEIGHT = 0    # % do Device na reputação conjunta (beta = 1.0)
SEMENTE = 2026
FRACAO_GW, FRACAO_DEV = 0.7, 0.0
GATEWAYS_DA_RODADA = sorteio_por_rodada(FRACAO_GW, FRACAO_DEV, SEMENTE)
GATEWAYS = GATEWAYS_DA_RODADA(1)     # usada na validação e no 'parar'; cada rodada troca pela sua
