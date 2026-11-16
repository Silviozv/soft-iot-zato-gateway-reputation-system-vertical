"""
Cenário 3 em 13 máquinas, só com a reputação do gateway (peso do device = 0) e sem exploração.

52 gateways em 13 máquinas (larsid01 a larsid13, 4 por máquina), 2 devices por gateway (104 devices).
30% dos gateways (16 de 52) são maliciosos com 20% de honestidade; os outros 36 são honestos.
Todos os devices são honestos (100%).

Os maliciosos ficam espalhados: 2 em larsid01, larsid06 e larsid11 e 1 em cada uma das outras,
em posições diferentes dentro de cada máquina.

    python3 experimento_distribuido.py iniciar --config cenario_c3_dev0_52gat_exp10_prior0.py --senha
"""

NOME = "cenario_c3_dev0_52gat_exp10_prior0"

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
EXPLORATION_RATE = 10            # % das requisições com provedor sorteado (EigenTrust); 0 = desligado
REP_PRIOR_WEIGHT = 0            # peso da reputação inicial 0,5 (padrão do código: 5)

# =====================================================================
# IMAGENS E TANGLE
# =====================================================================
IMG_GATEWAY = "silviozv/soft-iot-gateway-zato-vertical:1.0.0"
IMG_DEVICE = "silviozv/python-iot-device:1.0.1"
COO_INTERVALO = "60s"
