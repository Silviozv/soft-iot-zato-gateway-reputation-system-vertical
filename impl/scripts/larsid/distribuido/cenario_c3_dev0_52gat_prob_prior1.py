"""
Cenário 3 em 13 máquinas com a seleção probabilística (SELECTION_MODE = 1).

Igual ao cenario_c3_dev0_52gat_exp10_prior0.py (mesmos gateways, maliciosos, peso do device 0
e peso do prior 0), mudando só a escolha do provedor, para comparar com as rodadas anteriores:
  - novato: gateway avaliado por menos de 5 avaliadores diferentes -> sorteado em 10% das escolhas;
  - confiável: 5 ou mais avaliadores e conjunta >= 0,5 -> sorteado nos outros 90%,
    com chance proporcional à reputação conjunta;
  - excluído: 5 ou mais avaliadores e conjunta < 0,5.

    python3 experimento_distribuido.py iniciar --config cenario_c3_dev0_52gat_prob_prior1.py --senha
"""

NOME = "cenario_c3_dev0_52gat_prob_prior1"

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
EXPLORATION_RATE = 10           # modo 1: % das escolhas feitas entre os novatos
REP_PRIOR_WEIGHT = 1            # peso da reputação inicial 0,5 (padrão do código: 5)

# Escolha do provedor
SELECTION_MODE = 1              # 0 = melhor do ranking | 1 = probabilística (confiáveis/novatos)
TRUST_THRESHOLD = 0.5           # conjunta mínima para ser confiável
MIN_EVALUATORS = 5              # avaliadores diferentes para deixar de ser novato
SELECTION_EXPONENT = 1          # chance proporcional a conjunta ^ expoente

# =====================================================================
# IMAGENS E TANGLE
# =====================================================================
IMG_GATEWAY = "silviozv/soft-iot-gateway-zato-vertical:1.0.1"
IMG_DEVICE = "silviozv/python-iot-device:1.0.1"
COO_INTERVALO = "60s"
