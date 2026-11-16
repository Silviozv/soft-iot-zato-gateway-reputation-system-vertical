"""
Cenário 3 em 13 máquinas com a escolha por roleta (chance proporcional à reputação conjunta).

Mesmos gateways e maliciosos do cenario_c3_dev0_52gat_exp10_prior0.py, com peso do device 0.
Muda a escolha do provedor: todos os candidatos entram num único sorteio, e a chance de cada
dupla é a sua reputação conjunta dividida pela soma das reputações de todas
(seleção probabilística do EigenTrust, Kamvar et al., 2003).

Não há limiar, novatos nem exploração separada. O peso inicial 2 (Beta Reputation System,
Jøsang e Ismail, 2002) impede que alguém chegue a reputação 0, então todos mantêm alguma chance.

    python3 experimento_distribuido.py iniciar --config cenario_c3_dev0_52gat_roleta_prior1.py --senha
"""

NOME = "cenario_c3_dev0_52gat_roleta_prior1"

# =====================================================================
# MÁQUINAS (a primeira é a líder do Swarm e roda o coordenador)
# =====================================================================
MAQUINAS = [f"larsid{i:02d}" for i in range(1, 14)]

# =====================================================================
# GATEWAYS E DEVICES
# =====================================================================
H = {"tipo": "honesto", "devices": [100, 100]}
M = {"tipo": "malicioso", "honestidade": 20, "devices": [100, 100]}

# Distribuição por máquina (4 gateways em cada; 16 maliciosos no total)
DISTRIBUICAO = {
    "larsid01": [H, M, H, M],
    "larsid02": [H, H, M, H],
    "larsid03": [M, H, H, H],
    "larsid04": [H, H, H, M],
    "larsid05": [H, M, H, H],
    "larsid06": [M, H, H, M],
    "larsid07": [H, H, M, H],
    "larsid08": [H, M, H, H],
    "larsid09": [H, H, H, M],
    "larsid10": [M, H, H, H],
    "larsid11": [H, M, H, M],
    "larsid12": [H, H, M, H],
    "larsid13": [H, H, H, M],
}

GATEWAYS = [dict(g, maquina=m, devices=list(g["devices"])) for m in MAQUINAS for g in DISTRIBUICAO[m]]

# =====================================================================
# EXECUÇÃO
# =====================================================================
RODADAS = 1
MINUTOS = 40
INTERVALO_ENTRE_RODADAS = 30

# =====================================================================
# SISTEMA
# =====================================================================
REP_CREDIBILITY_MODE = 2        # 0 sem credibilidade | 1 no momento da avaliação | 2 atual
DEVICE_REPUTATION_WEIGHT = 0    # % do device na reputação conjunta (0 = só a reputação do gateway)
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
