"""
Cenário 3 com exploração e peso 1 na reputação inicial: igual ao cenario_c3_exploracao.py,
mas com REP_PRIOR_WEIGHT = 1 (só o 0,5 inicial conta como uma avaliação).
Serve para comparar com o cenario_c3_exploracao (peso 5, padrão do código).

Cenário 3: gateways maliciosos, devices honestos.

20 gateways em 5 máquinas (4 por máquina), 2 devices por gateway.
30% dos gateways (6) são maliciosos com 20% de honestidade; os outros 14 são honestos.
Todos os 40 devices são honestos (100%).

Os maliciosos ficam espalhados entre as máquinas (2 na primeira e 1 em cada uma das outras),
para que nenhuma máquina concentre o ataque.

    python3 experimento_distribuido.py iniciar --config cenario_c3_prior1.py --senha
"""

NOME = "cenario_c3_prior1"

# =====================================================================
# MÁQUINAS (a primeira é a líder do Swarm e roda o coordenador)
# =====================================================================
MAQUINAS = ["larsid01", "larsid02", "larsid03", "larsid04", "larsid05"]

# =====================================================================
# GATEWAYS E DEVICES
# =====================================================================
H = {"tipo": "honesto", "devices": [100, 100]}
M = {"tipo": "malicioso", "honestidade": 20, "devices": [100, 100]}

# Distribuição por máquina (4 gateways em cada)
DISTRIBUICAO = {
    "larsid01": [H, M, H, M],
    "larsid02": [H, H, M, H],
    "larsid03": [M, H, H, H],
    "larsid04": [H, H, H, M],
    "larsid05": [H, M, H, H],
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
DEVICE_REPUTATION_WEIGHT = 50   # % do device na reputação conjunta
EXPLORATION_RATE = 10          # % das requisições com provedor sorteado (EigenTrust); 0 = desligado
REP_PRIOR_WEIGHT = 1           # peso da reputação inicial 0,5 (padrão do código: 5)

# =====================================================================
# IMAGENS E TANGLE
# =====================================================================
IMG_GATEWAY = "silviozv/soft-iot-gateway-zato-vertical:1.0.0"
IMG_DEVICE = "silviozv/python-iot-device:1.0.1"
COO_INTERVALO = "60s"
