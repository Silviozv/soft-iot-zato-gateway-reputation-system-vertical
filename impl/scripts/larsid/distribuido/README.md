# Execução distribuída

Esta pasta executa o sistema em várias máquinas de um laboratório. Tudo é controlado do seu computador por SSH, sem `sudo` e sem mudar o código do Gateway.

O passo a passo completo está no [README principal](../../../../README.md#executar-no-laboratório). Este arquivo resume os comandos e traz os detalhes de funcionamento dos scripts desta pasta.

## Arquivos

| Arquivo | O que faz |
|---|---|
| `rodar_relatorio.py` | Executa os três valores de β de um ou mais cenários, um depois do outro. Retoma as rodadas que faltam se for interrompido. |
| `experimento_distribuido.py` | Executa um arquivo de configuração por vez. Tem as ações `iniciar`, `status`, `coletar` e `parar`. |
| `relatorio_base.py` | Parâmetros comuns a todos os cenários `relatorio_*`, como máquinas, imagens, rodadas e regras do sorteio dos maliciosos. |
| `relatorio_c<N>_peso<P>.py` | Cenários C1 a C8. O `P` é o peso do Device em %, com peso0 para β = 1, peso50 para β = 0.5 e peso100 para β = 0. |
| `relatorio_lim<F>_peso0.py` | Mesma configuração do C2 com peso0, com F% de Gateways maliciosos. |
| `relatorio_monop_peso50.py` | Mesma configuração do C4 com peso50, com a escolha sempre do melhor do ranking. |
| `capacidade_d<N>.py` | Testes de capacidade, com N Gateways por máquina e cerca de 20 Gateways no total. |
| `config_exemplo.py` | Modelo de configuração montada à mão, com cada Gateway definido um a um. |

## Comandos

Execute de dentro desta pasta. Para execuções longas, use o `tmux`.

```bash
python3 ../verificar_maquinas.py --senha                 # confere se as máquinas estão livres

python3 rodar_relatorio.py c4                            # β = 1, 0.5 e 0 do cenário 4
python3 rodar_relatorio.py c4 --pesos 50                 # só β = 0.5
python3 rodar_relatorio.py lim50 lim60 lim70 --pesos 0   # vários cenários em sequência

python3 experimento_distribuido.py iniciar --config relatorio_c4_peso50.py --senha
python3 experimento_distribuido.py status  --config relatorio_c4_peso50.py --senha
python3 experimento_distribuido.py coletar --config relatorio_c4_peso50.py --senha
python3 experimento_distribuido.py parar   --config relatorio_c4_peso50.py --senha
```

- `iniciar --manter` deixa a Tangle e o Swarm no ar no fim.
- Se o `iniciar` falhar ou for interrompido, o que já subiu continua nas máquinas. Nesse caso, rode `coletar` se os Gateways estiverem no ar e depois `parar`.
- O `rodar_relatorio.py` pede a senha uma vez. Se um valor de β falhar, ele chama o `parar` e segue para o próximo.

## Como funciona

1. O `iniciar` verifica as máquinas por SSH e baixa as imagens em todas.
2. As máquinas formam um Docker Swarm e compartilham a rede overlay `tcc-net` (`10.20.0.0/16`). Cada container recebe um IP que todas as máquinas alcançam. Assim, os Gateways se comunicam como se estivessem na mesma máquina.
3. Cada máquina roda um nó Hornet, e a primeira também roda o coordenador da Tangle. Os Gateways de cada máquina usam o nó dela, e cada Device fica na mesma máquina do seu Gateway.
4. Em cada rodada, o script sobe os Gateways e Devices, espera o tempo definido em `MINUTOS`, coleta os resultados e remove os containers.
5. No fim, derruba a Tangle e desfaz o Swarm.

O script do seu computador conta o tempo e faz a coleta. Por isso ele precisa continuar em execução, e o `tmux` evita que uma queda de conexão o interrompa. Quedas curtas de SSH são toleradas, já que cada comando é repetido.

## Resultados

Cada configuração gera a pasta `impl/scripts/resultados/distribuido/<NOME>/`, com uma subpasta `run_N` por rodada. Os arquivos estão descritos no [README principal](../../../../README.md#onde-ficam-os-resultados). Alguns detalhes ficam só aqui.

- O `recursos.csv` vem do `docker stats`, lido a cada 30 s. A coluna `t_s` conta os segundos desde o início da rodada, e cada linha traz o papel do container (gateway, device, tangle ou coordenador). A CPU do Docker é relativa a um núcleo. Assim, para comparar máquinas, use o número de núcleos salvo em `nucleos_cpu` no `meta.json`.
- Cada leitura e escrita na Tangle gera no `gatN.log` uma linha no formato `LEDGER_TEMPO <leitura|escrita> <ms> ms <índice> <código HTTP>`.
- Os relógios das máquinas não estão sincronizados. A diferença de cada uma fica em `diferenca_relogios_s`, no `meta.json`.

## Criar uma configuração

Para um cenário parecido com os existentes, copie um arquivo `relatorio_*` e siga o [README principal](../../../../README.md#criar-um-cenário-novo).

Para montar à mão, copie o `config_exemplo.py` e edite os itens abaixo. Os parâmetros do sistema seguem a [tabela de variáveis](../../../../README.md#variáveis-de-ambiente) do README principal, sem o prefixo `Zato_`.

| Item | O que define |
|---|---|
| `NOME` | Nome da pasta de resultados. |
| `MAQUINAS` | Máquinas usadas. A primeira é a líder do Swarm e roda o coordenador. |
| `GATEWAYS` | Um item por Gateway, com `maquina`, `tipo` (`honesto`, `malicioso`, `egoista` ou `perturbador`), `honestidade` em % e `devices`, uma lista com a taxa de honestidade em % de cada Device. |
| `RODADAS`, `MINUTOS` | Quantidade e duração das rodadas. |
| `IMG_GATEWAY`, `IMG_DEVICE` | Imagens usadas. Precisam estar publicadas no Docker Hub, já que cada máquina baixa a sua cópia. |

## Cuidados

- As máquinas são compartilhadas. Antes de começar, rode o `verificar_maquinas.py` e confira se estão livres.
- O `parar` remove só os containers com o rótulo `tcc.distribuido=1`, que são os criados por estes scripts.
- Não renomeie os arquivos `relatorio_*` e `capacidade_*`. O nome do arquivo define a pasta dos resultados, e os scripts de análise procuram as pastas pelo padrão `relatorio_<cenário>_peso<P>`.
