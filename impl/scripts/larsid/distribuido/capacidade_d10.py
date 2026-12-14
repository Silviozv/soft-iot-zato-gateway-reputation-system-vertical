"""
Teste de capacidade D10: 10 gateways por máquina, em 2 máquinas (20 gateways no total).

Mede o limite de uma máquina: o total de gateways fica perto de 20 em todos os testes
(D4, D7, D10) e só muda quantos ficam em cada máquina. Compare com o D4 (referência) usando
    python3 ../../analise/comparar_capacidade.py ../../resultados/distribuido/capacidade_d4/run_1 ...

Todos honestos, com exploração ligada para todos os gateways trabalharem.

    python3 experimento_distribuido.py iniciar --config capacidade_d10.py --senha
"""

NOME = "capacidade_d10"

MAQUINAS = [f"larsid{i:02d}" for i in range(1, 3)]

GATEWAYS = [{"maquina": m, "tipo": "honesto", "devices": [100, 100]}
            for m in MAQUINAS for _ in range(10)]

RODADAS = 1
MINUTOS = 20
INTERVALO_ENTRE_RODADAS = 30

REP_CREDIBILITY_MODE = 2        # 0 sem credibilidade | 1 no momento da avaliação | 2 atual
DEVICE_REPUTATION_WEIGHT = 50   # % do device na reputação conjunta
EXPLORATION_RATE = 10           # % das requisições com provedor sorteado (EigenTrust); 0 = desligado
REP_PRIOR_WEIGHT = 5            # peso da reputação inicial 0,5 (padrão do código: 5)

IMG_GATEWAY = "silviozv/soft-iot-gateway-zato-vertical:1.0.0"
IMG_DEVICE = "silviozv/python-iot-device:1.0.1"
COO_INTERVALO = "60s"
