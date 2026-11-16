# Experimento distribuído (laboratório LARSID)

Roda o sistema em várias máquinas do laboratório, controlado do seu computador por SSH, sem `sudo` e sem mudar o código do sistema.

## Como funciona

- **Rede:** as máquinas formam um Docker Swarm e compartilham a rede overlay `tcc-net` (`10.20.0.0/16`). Cada container tem um IP que todas as máquinas alcançam, então os gateways se comunicam como se estivessem na mesma máquina.
- **Tangle:** 1 nó Hornet por máquina, todos ligados entre si, e o coordenador na primeira máquina. Os gateways de cada máquina usam o nó dela.
- **Gateways e devices:** cada device roda na mesma máquina do seu gateway.
- **Coleta:** feita pela rede overlay no fim de cada rodada. Os resultados ficam em `impl/scripts/resultados/distribuido/<NOME>/run_N/`, no mesmo formato da execução local (`resultados/local`), e o `meta.json` informa a máquina de cada gateway.
- **Recursos:** durante a rodada, o `docker stats` dos containers do experimento é lido a cada 30 s e salvo em `recursos.csv` (CPU, memória, rede e disco por container, com o papel: gateway, device, tangle ou coordenador). `t_s` são os segundos desde o início da rodada; o `meta.json` traz os núcleos de cada máquina (`nucleos_cpu`), pois a CPU do Docker é relativa a um núcleo.
- **Tempo na Tangle:** cada leitura e escrita na Tangle gera uma linha `LEDGER_TEMPO <leitura|escrita> <ms> ms <índice> <código HTTP>` no `gatX.log`.

## Criar um cenário

Copie `config_exemplo.py` (ex.: `cenario_c4.py`) e edite:

| Item | O que define |
|---|---|
| `MAQUINAS` | Máquinas usadas. A primeira é a líder do Swarm e roda o coordenador. |
| `GATEWAYS` | Um item por gateway: `maquina`, `tipo` (`honesto`, `malicioso`, `egoista`, `perturbador`), `honestidade` (%) e `devices` (uma taxa de honestidade em % por device). |
| `RODADAS`, `MINUTOS` | Quantidade e duração das rodadas. |
| `REP_CREDIBILITY_MODE`, `DEVICE_REPUTATION_WEIGHT` | Variáveis do sistema passadas aos gateways. |
| `EXPLORATION_RATE` | No modo 0: % das requisições em que o provedor é sorteado entre os demais candidatos com reputação conjunta ≥ `TRUST_THRESHOLD`. No modo 1: % das escolhas feitas entre os novatos. Se faltar no arquivo, vale 0. |
| `SELECTION_MODE` | Escolha do provedor. `0`: sempre o melhor do ranking (mais a exploração acima). `1`: probabilística, adaptação do EigenTrust: em `EXPLORATION_RATE` % das vezes sorteia entre os novatos (chance igual); nas demais, entre os confiáveis, com chance proporcional à reputação conjunta. Se faltar, vale 0. |
| `TRUST_THRESHOLD` | Reputação conjunta mínima para ser elegível. No modo 1, quem não é novato e está abaixo dele é excluído. Padrão 0,5. |
| `MIN_EVALUATORS` | Modo 1: número de avaliadores diferentes para o gateway deixar de ser novato. Precisa ser no máximo o número de gateways − 1. Padrão 5. |
| `SELECTION_EXPONENT` | Modo 1: a chance de cada confiável é proporcional a conjunta^expoente. 1 = proporcional; valores maiores favorecem quem tem reputação mais alta. Padrão 1. |
| `REP_PRIOR_WEIGHT` | Peso da reputação inicial 0,5 no cálculo da reputação do gateway, em número de avaliações: R = (soma das notas + peso × 0,5) / (avaliações + peso). Se faltar no arquivo, vale 5 (padrão do código). |

## Comandos

Rode de dentro desta pasta. Para execuções longas, use `tmux` no seu computador.

```bash
python3 experimento_distribuido.py iniciar --config cenario_c4.py --senha
python3 experimento_distribuido.py status  --config cenario_c4.py --senha
python3 experimento_distribuido.py coletar --config cenario_c4.py --senha   # coleta agora (gateways no ar)
python3 experimento_distribuido.py parar   --config cenario_c4.py --senha   # remove tudo e desfaz o Swarm
```

- `iniciar --manter` deixa a Tangle e o Swarm no ar no fim.
- Se o `iniciar` falhar ou for interrompido, o que já subiu continua nas máquinas: rode `coletar` (se os gateways estiverem no ar) e depois `parar`.

## Cuidados

- As máquinas são compartilhadas: rode antes `../verificar_maquinas.py --senha` e confira se estão livres.
- O `parar` só remove containers com o rótulo `tcc.distribuido=1`, ou seja, os criados por este script.
- Os relógios das máquinas não estão sincronizados. A diferença de cada uma é gravada no `meta.json` (`diferenca_relogios_s`); analise os tempos de forma relativa.
