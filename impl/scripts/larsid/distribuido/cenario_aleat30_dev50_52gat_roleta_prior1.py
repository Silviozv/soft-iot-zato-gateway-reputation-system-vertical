"""
Cenário com 30% de gateways maliciosos e 30% de devices maliciosos, distribuídos aleatoriamente.

52 gateways em 13 máquinas (4 por máquina), 2 devices por gateway (104 devices).
  - 16 gateways maliciosos (30% de 52, arredondado), com 20% de honestidade nas avaliações;
  - 31 devices maliciosos (30% de 104, arredondado), com 20% de honestidade nos dados.

As posições dos gateways maliciosos e dos devices maliciosos são sorteadas de forma independente:
não há duplas fixas (um device malicioso pode estar num gateway honesto ou malicioso, e um gateway
pode ter 0, 1 ou 2 devices maliciosos). A semente fixa (SEMENTE) torna o sorteio reproduzível;
a distribuição usada fica registrada no meta.json do resultado.

Parâmetros do sistema iguais aos do cenario_c3_dev0_52gat_roleta_prior1.py (roleta proporcional),
exceto o peso do device na reputação conjunta, que aqui é 50%: todos os candidatos num único
sorteio, com chance proporcional à reputação conjunta (metade gateway, metade device).

    python3 experimento_distribuido.py iniciar --config cenario_aleat30_dev50_52gat_roleta_prior1.py --senha
"""

import random

NOME = "cenario_aleat30_dev50_52gat_roleta_prior1"

# =====================================================================
# MÁQUINAS (a primeira é a líder do Swarm e roda o coordenador)
# =====================================================================
MAQUINAS = [f"larsid{i:02d}" for i in range(1, 14)]

# =====================================================================
# GATEWAYS E DEVICES (sorteio aleatório)
# =====================================================================
SEMENTE = 2026                  # troque para gerar outra distribuição aleatória
GATEWAYS_POR_MAQUINA = 4
DEVICES_POR_GATEWAY = 2
FRACAO_MALICIOSOS = 0.30        # mesma fração para gateways e devices
HONESTIDADE_GATEWAY_MALICIOSO = 20   # % de avaliações honestas
HONESTIDADE_DEVICE_MALICIOSO = 20    # % de dados válidos

_rng = random.Random(SEMENTE)
_n_gat = len(MAQUINAS) * GATEWAYS_POR_MAQUINA
_n_dev = _n_gat * DEVICES_POR_GATEWAY

# Sorteio independente das posições maliciosas
_gat_mal = set(_rng.sample(range(_n_gat), round(_n_gat * FRACAO_MALICIOSOS)))
_dev_mal = set(_rng.sample(range(_n_dev), round(_n_dev * FRACAO_MALICIOSOS)))

GATEWAYS = []
for _i in range(_n_gat):
    _devices = [HONESTIDADE_DEVICE_MALICIOSO if _i * DEVICES_POR_GATEWAY + _z in _dev_mal else 100
                for _z in range(DEVICES_POR_GATEWAY)]
    _g = {"maquina": MAQUINAS[_i // GATEWAYS_POR_MAQUINA], "devices": _devices}
    if _i in _gat_mal:
        _g.update(tipo="malicioso", honestidade=HONESTIDADE_GATEWAY_MALICIOSO)
    else:
        _g.update(tipo="honesto")
    GATEWAYS.append(_g)

# =====================================================================
# EXECUÇÃO
# =====================================================================
RODADAS = 1
MINUTOS = 40
INTERVALO_ENTRE_RODADAS = 30

# =====================================================================
# SISTEMA (igual ao cenario_c3_dev0_52gat_roleta_prior1.py, exceto DEVICE_REPUTATION_WEIGHT)
# =====================================================================
REP_CREDIBILITY_MODE = 2        # 0 sem credibilidade | 1 no momento da avaliação | 2 atual
DEVICE_REPUTATION_WEIGHT = 50   # % do device na reputação conjunta (50 = metade gateway, metade device)
EXPLORATION_RATE = 0            # sem sorteio separado para novatos
REP_PRIOR_WEIGHT = 1            # peso da reputação inicial 0,5 (Beta Reputation System)

# Escolha do provedor: roleta (chance proporcional à reputação conjunta)
SELECTION_MODE = 1              # sorteio
TRUST_THRESHOLD = 0             # ninguém é excluído
MIN_EVALUATORS = 0              # ninguém é novato
SELECTION_EXPONENT = 1          # chance proporcional à reputação conjunta

# =====================================================================
# IMAGENS E TANGLE
# =====================================================================
IMG_GATEWAY = "silviozv/soft-iot-gateway-zato-vertical:1.0.1"
IMG_DEVICE = "silviozv/python-iot-device:1.0.1"
COO_INTERVALO = "60s"
