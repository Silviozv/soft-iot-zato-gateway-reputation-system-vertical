"""
Relatório — Cenário C8 (Gateways mistos: 50% honestos, 20% maliciosos, 20% perturbadores e
10% egoístas; 30% de Devices maliciosos), peso do Device 100%.
Parâmetros comuns em relatorio_base.py. Rodar os três pesos em sequência com:
    python3 rodar_relatorio.py c8

Com 52 Gateways: 27 honestos, 10 maliciosos, 10 perturbadores e 5 egoístas.
A rodada k tem o mesmo sorteio nos três pesos (comparação pareada).
O perturbador age como honesto até a própria reputação passar de 0.8 e depois como malicioso
(honestidade de 20%), até a reputação ficar abaixo de 0.5, quando volta a agir como honesto.
"""

from relatorio_base import *  # noqa: F401,F403
from relatorio_base import montar_gateways_misto, sorteio_misto_por_rodada

NOME = "relatorio_c8_peso100"
DEVICE_REPUTATION_WEIGHT = 100    # % do Device na reputação conjunta
RODADAS = 10
PERTURBADOR_LIMIAR_ALTO = 0.8     # passa a agir como malicioso acima deste valor
PERTURBADOR_LIMIAR_BAIXO = 0.5    # volta a agir como honesto abaixo deste valor
IMG_GATEWAY = "silviozv/soft-iot-gateway-zato-vertical:1.0.2"   # imagem com os dois limiares
SEMENTE = 2026
FRACOES_GW = {"malicioso": 0.2, "perturbador": 0.2, "egoista": 0.1}
FRACAO_DEV = 0.3
GATEWAYS_DA_RODADA = sorteio_misto_por_rodada(FRACOES_GW, FRACAO_DEV, SEMENTE)
GATEWAYS = GATEWAYS_DA_RODADA(1)     # usada na validação e no 'parar'; cada rodada troca pela sua
