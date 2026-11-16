"""
Base comum dos cenários do relatório (Seção de Resultados).

Cada arquivo de cenário (relatorio_c<N>_peso<P>.py) importa daqui os parâmetros fixos e chama
montar_gateways() com a fração de maliciosos do cenário. Assim, os três pesos de um mesmo
cenário só diferem em DEVICE_REPUTATION_WEIGHT.

Cenários (Tabela de cenários do relatório):
  C1   0% Gateways maliciosos,  0% Devices maliciosos
  C2  30% Gateways maliciosos,  0% Devices maliciosos
  C3   0% Gateways maliciosos, 30% Devices maliciosos
  C4  30% Gateways maliciosos, 30% Devices maliciosos
Pesos do Device na reputação conjunta: 0, 50 e 100 (%).
"""

import random

# =====================================================================
# AMBIENTE
# =====================================================================
MAQUINAS = [f"larsid{i:02d}" for i in range(1, 14)]   # a primeira é a líder do Swarm
GATEWAYS_POR_MAQUINA = 4
DEVICES_POR_GATEWAY = 2
HONESTIDADE_MALICIOSO = 20       # % de ações honestas de Gateways e Devices maliciosos

# =====================================================================
# EXECUÇÃO
# =====================================================================
RODADAS = 10
MINUTOS = 40
INTERVALO_ENTRE_RODADAS = 30     # segundos

# =====================================================================
# SISTEMA (Tabela II da Metodologia)
# =====================================================================
REP_CREDIBILITY_MODE = 2         # credibilidade atual
EXPLORATION_RATE = 0             # sem sorteio separado para novatos
REP_PRIOR_WEIGHT = 1             # reputação inicial 0,5 conta como uma avaliação
SELECTION_MODE = 1               # roleta
TRUST_THRESHOLD = 0              # ninguém é excluído
MIN_EVALUATORS = 0
SELECTION_EXPONENT = 1           # chance proporcional à reputação conjunta

# =====================================================================
# IMAGENS E TANGLE
# =====================================================================
IMG_GATEWAY = "silviozv/soft-iot-gateway-zato-vertical:1.0.1"
IMG_DEVICE = "silviozv/python-iot-device:1.0.1"
COO_INTERVALO = "60s"


def montar_gateways(fracao_gw, fracao_dev, semente):
    """Lista GATEWAYS com os maliciosos sorteados de forma independente em cada camada.

    A mesma semente gera o mesmo sorteio; os três pesos de um cenário usam a mesma semente.
    """
    rng = random.Random(semente)
    n_gat = len(MAQUINAS) * GATEWAYS_POR_MAQUINA
    n_dev = n_gat * DEVICES_POR_GATEWAY
    gat_mal = set(rng.sample(range(n_gat), round(n_gat * fracao_gw)))
    dev_mal = set(rng.sample(range(n_dev), round(n_dev * fracao_dev)))

    gateways = []
    for i in range(n_gat):
        devices = [HONESTIDADE_MALICIOSO if i * DEVICES_POR_GATEWAY + z in dev_mal else 100
                   for z in range(DEVICES_POR_GATEWAY)]
        g = {"maquina": MAQUINAS[i // GATEWAYS_POR_MAQUINA], "devices": devices}
        if i in gat_mal:
            g.update(tipo="malicioso", honestidade=HONESTIDADE_MALICIOSO)
        else:
            g.update(tipo="honesto")
        gateways.append(g)
    return gateways
