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
  C5  30% Gateways perturbadores,  0% Devices maliciosos
  C6  30% Gateways perturbadores, 30% Devices maliciosos
  C7  Gateways mistos (50% honestos, 20% maliciosos, 20% perturbadores, 10% egoístas),  0% Devices maliciosos
  C8  Gateways mistos (50% honestos, 20% maliciosos, 20% perturbadores, 10% egoístas), 30% Devices maliciosos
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


def montar_gateways(fracao_gw, fracao_dev, semente, tipo_gw="malicioso"):
    """Lista GATEWAYS com os maliciosos sorteados de forma independente em cada camada.

    A mesma semente gera o mesmo sorteio; os três pesos de um cenário usam a mesma semente.
    tipo_gw é a conduta dos Gateways sorteados ("malicioso" ou "perturbador"). Como o sorteio
    não depende dele, a rodada k do C5/C6 tem os mesmos nós sorteados que a rodada k do C2/C4.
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
            g.update(tipo=tipo_gw, honestidade=HONESTIDADE_MALICIOSO)
        else:
            g.update(tipo="honesto")
        gateways.append(g)
    return gateways


def sorteio_por_rodada(fracao_gw, fracao_dev, semente, tipo_gw="malicioso"):
    """Função GATEWAYS_DA_RODADA para os cenários com maliciosos.

    A k-ésima rodada completa usa a semente (semente + k): os maliciosos mudam de posição a cada
    rodada, mas a rodada k é igual nos três pesos (comparação pareada). O experimento_distribuido.py
    chama esta função antes de subir cada rodada.
    """
    return lambda k: montar_gateways(fracao_gw, fracao_dev, semente + k, tipo_gw)


def montar_gateways_misto(fracoes, fracao_dev, semente):
    """Como montar_gateways, mas com vários tipos de Gateway no mesmo cenário.

    fracoes = {"malicioso": 0.2, "perturbador": 0.2, "egoista": 0.1}; o restante é honesto.
    Os Gateways de cada tipo são sorteados sem repetição; os Devices maliciosos, de forma
    independente (mesma regra de montar_gateways). O egoísta não responde nem avalia, então
    a honestidade dele não é usada.
    """
    rng = random.Random(semente)
    n_gat = len(MAQUINAS) * GATEWAYS_POR_MAQUINA
    n_dev = n_gat * DEVICES_POR_GATEWAY
    qtd = {t: round(n_gat * f) for t, f in fracoes.items()}
    sorteados = rng.sample(range(n_gat), sum(qtd.values()))
    tipo_de, ini = {}, 0
    for t, q in qtd.items():
        for i in sorteados[ini:ini + q]:
            tipo_de[i] = t
        ini += q
    dev_mal = set(rng.sample(range(n_dev), round(n_dev * fracao_dev)))

    gateways = []
    for i in range(n_gat):
        devices = [HONESTIDADE_MALICIOSO if i * DEVICES_POR_GATEWAY + z in dev_mal else 100
                   for z in range(DEVICES_POR_GATEWAY)]
        g = {"maquina": MAQUINAS[i // GATEWAYS_POR_MAQUINA], "devices": devices}
        t = tipo_de.get(i, "honesto")
        g["tipo"] = t
        if t in ("malicioso", "perturbador"):
            g["honestidade"] = HONESTIDADE_MALICIOSO
        gateways.append(g)
    return gateways


def sorteio_misto_por_rodada(fracoes, fracao_dev, semente):
    """GATEWAYS_DA_RODADA dos cenários mistos: rodada k usa a semente (semente + k)."""
    return lambda k: montar_gateways_misto(fracoes, fracao_dev, semente + k)
