"""
Configuração de um experimento distribuído (lida por experimento_distribuido.py).

Para criar um cenário novo, copie este arquivo (ex.: cenario_c4.py), edite e rode:
    python3 experimento_distribuido.py iniciar --config cenario_c4.py --senha
"""

# Nome do experimento: vira a pasta dos resultados (resultados/distribuido/<NOME>/run_N)
NOME = "exemplo_2maquinas"

# =====================================================================
# MÁQUINAS
# =====================================================================
# A PRIMEIRA é a líder do Swarm e também roda o coordenador da Tangle.
# Cada máquina roda 1 nó Hornet; os gateways de uma máquina usam o nó dela.
MAQUINAS = ["larsid01", "larsid02"]

# =====================================================================
# GATEWAYS E DEVICES
# =====================================================================
# Um item por gateway (os nomes gat0, gat1, ... seguem a ordem da lista).
#   maquina      : onde o gateway roda (precisa estar em MAQUINAS)
#   tipo         : "honesto" | "malicioso" | "egoista" | "perturbador"
#   honestidade  : % de avaliações honestas (só para malicioso e perturbador)
#   devices      : uma taxa de honestidade (%) por device do gateway
#                  (100 = device honesto; abaixo de 100 = envia dados inválidos)
GATEWAYS = [
    {"maquina": "larsid01", "tipo": "honesto",                     "devices": [100, 100]},
    {"maquina": "larsid01", "tipo": "honesto",                     "devices": [100, 100]},
    {"maquina": "larsid02", "tipo": "honesto",                     "devices": [100, 100]},
    {"maquina": "larsid02", "tipo": "malicioso", "honestidade": 30, "devices": [100, 100]},
]

# Exemplo de geração automática (4 gateways honestos por máquina, 2 devices cada):
# GATEWAYS = [{"maquina": m, "tipo": "honesto", "devices": [100, 100]}
#             for m in MAQUINAS for _ in range(4)]

# =====================================================================
# EXECUÇÃO
# =====================================================================
RODADAS = 1
MINUTOS = 10                    # duração de cada rodada (após tudo subir)
INTERVALO_ENTRE_RODADAS = 30    # segundos de pausa entre rodadas

# =====================================================================
# SISTEMA (variáveis passadas aos gateways)
# =====================================================================
REP_CREDIBILITY_MODE = 2        # 0 sem credibilidade | 1 no momento da avaliação | 2 atual
DEVICE_REPUTATION_WEIGHT = 50   # % do device na reputação conjunta (gateway fica com o resto)
EXPLORATION_RATE = 0           # % das requisições com provedor sorteado (EigenTrust); 0 = desligado
REP_PRIOR_WEIGHT = 5           # peso da reputação inicial 0,5 (padrão do código: 5)

# Escolha do provedor
SELECTION_MODE = 0             # 0 = melhor do ranking | 1 = probabilística (confiáveis/novatos)
TRUST_THRESHOLD = 0.5          # reputação conjunta mínima para ser elegível (modos 0 e 1)
MIN_EVALUATORS = 5             # modo 1: avaliadores diferentes para deixar de ser novato
SELECTION_EXPONENT = 1         # modo 1: chance proporcional a conjunta ^ expoente (1 = proporcional)

# =====================================================================
# IMAGENS E TANGLE
# =====================================================================
IMG_GATEWAY = "silviozv/soft-iot-gateway-zato-vertical:1.0.0"
IMG_DEVICE = "silviozv/python-iot-device:1.0.1"
COO_INTERVALO = "60s"           # intervalo entre milestones do coordenador
