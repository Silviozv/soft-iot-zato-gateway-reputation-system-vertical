"""
Relatório — Cenário C5 (30% de Gateways perturbadores e 0% de Devices maliciosos), peso do Device 100%.
Parâmetros comuns em relatorio_base.py. Rodar os três pesos em sequência com:
    python3 rodar_relatorio.py c5

O perturbador age como honesto até a própria reputação passar de 0.8 e depois como malicioso
(honestidade de 20%), até a reputação ficar abaixo de 0.5, quando volta a agir como honesto.
O sorteio usa a mesma semente do C2: a rodada k tem os mesmos nós
sorteados que a rodada k do C2, só que perturbadores em vez de maliciosos.
"""

from relatorio_base import *  # noqa: F401,F403
from relatorio_base import montar_gateways, sorteio_por_rodada

NOME = "relatorio_c5_peso100"
DEVICE_REPUTATION_WEIGHT = 100    # % do Device na reputação conjunta (beta = 0.0)
RODADAS = 10
PERTURBADOR_LIMIAR_ALTO = 0.8     # passa a agir como malicioso acima deste valor
PERTURBADOR_LIMIAR_BAIXO = 0.5    # volta a agir como honesto abaixo deste valor
IMG_GATEWAY = "silviozv/soft-iot-gateway-zato-vertical:1.0.2"   # imagem com os dois limiares
SEMENTE = 2026
FRACAO_GW, FRACAO_DEV = 0.3, 0.0
GATEWAYS_DA_RODADA = sorteio_por_rodada(FRACAO_GW, FRACAO_DEV, SEMENTE, tipo_gw="perturbador")
GATEWAYS = GATEWAYS_DA_RODADA(1)     # usada na validação e no 'parar'; cada rodada troca pela sua
