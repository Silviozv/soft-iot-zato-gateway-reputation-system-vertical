# Sistema de confiança vertical para IoT com Fog Computing e Tangle

Este projeto implementa um Gateway IoT que escolhe de quem consumir dados com base em confiança. A confiança considera duas camadas ao mesmo tempo. Uma é a camada de névoa, formada pelos Gateways. A outra é a camada de percepção, formada pelos Devices ligados a cada Gateway. As avaliações ficam registradas na IOTA Tangle, uma tecnologia de registro distribuído (DLT).

O projeto faz parte do Trabalho de Conclusão de Curso em Engenharia de Computação da Universidade Estadual de Feira de Santana (UEFS). Ele continua o trabalho de Santos (2024), que considerava somente a confiança dos Gateways.

Este guia explica como o sistema funciona, como executar e onde mexer para modificar algo.

---

## Sumário

1. [Como o sistema funciona](#como-o-sistema-funciona)
2. [Organização das pastas](#organização-das-pastas)
3. [Pré-requisitos](#pré-requisitos)
4. [Construir a imagem do Gateway](#construir-a-imagem-do-gateway)
5. [Executar em uma máquina](#executar-em-uma-máquina)
6. [Executar no laboratório](#executar-no-laboratório)
7. [Analisar os resultados](#analisar-os-resultados)
8. [Como modificar](#como-modificar)
9. [Logs do Gateway](#logs-do-gateway)
10. [Referência](#referência)
11. [Limitações conhecidas](#limitações-conhecidas)
12. [Referências](#referências)

---

## Como o sistema funciona

### As três partes


- **Device.** É um sensor virtual em Python, que vem do repositório [virtual-iot-device](https://github.com/Silviozv/virtual-iot-device). Ele se conecta ao broker MQTT do seu Gateway e envia leituras de 0 a 100. Um Device malicioso envia o valor `-1.0`, que é inválido.
- **Gateway.** É um container com o Zato, um barramento de serviços (ESB). Ele guarda os dados dos seus Devices, procura serviços em outros Gateways, escolhe um fornecedor e avalia o dado recebido. A API que fala com a Tangle roda dentro do mesmo container.
- **Tangle.** É a rede IOTA (versão Chrysalis, com nós Hornet 1.2). Ela guarda os pedidos de serviço, as respostas, as avaliações e a credibilidade de cada Gateway. Todos os Gateways leem o mesmo histórico.

### O ciclo de uma requisição

A cada 20 segundos, cada Gateway repete este ciclo.

1. Publica na Tangle um pedido de serviço.
2. Os Gateways que têm esse serviço respondem pela Tangle.
3. O requisitor recebe as respostas pelo MQTT do nó Hornet.
4. Para cada Gateway que respondeu, calcula a reputação conjunta de cada dupla Gateway e Device.
5. Sorteia o fornecedor por roleta. A chance de cada dupla é proporcional à sua reputação conjunta.
6. Pede o dado direto ao Gateway escolhido, por HTTP.
7. Avalia o dado, com nota 1 para válido e 0 para inválido, e grava a avaliação na Tangle.
8. Atualiza a própria credibilidade como avaliador.

Além disso, cada Gateway avalia as leituras dos seus próprios Devices e grava essas notas na Tangle.

### Os cálculos de confiança

Todos os valores ficam entre 0 e 1 e começam em 0.5.

| Valor | De quem | Como é calculado |
|---|---|---|
| Confiança direta (Cd) | Device | Média das notas que o Gateway dono deu ao Device, com o 0.5 inicial contado como uma nota. |
| Reputação (R) | Gateway | Média das notas recebidas, ponderadas pela credibilidade de quem avaliou. Só entram os avaliadores do grupo mais credível, separado por K-Means. |
| Credibilidade | Gateway como avaliador | Sobe quando a nota dada concorda com a opinião geral e com a nota anterior do mesmo avaliador. Cai quando discorda. |
| Reputação conjunta | Dupla Gateway e Device | `β · R + (1 − β) · Cd` |

O β define quanto cada camada pesa na escolha. Com β = 1, a escolha considera só o Gateway. Com β = 0, considera só o Device.

No código e nos arquivos de configuração, o β aparece como o peso do Device, em porcentagem, na variável `DEVICE_REPUTATION_WEIGHT`. Por isso a relação é invertida.

| Nome do arquivo | `DEVICE_REPUTATION_WEIGHT` | β |
|---|---|---|
| `..._peso0` | 0 | 1 |
| `..._peso50` | 50 | 0.5 |
| `..._peso100` | 100 | 0 |

### Os tipos de nó

Os nós maliciosos agem de forma honesta em parte das ações. Essa parte é a taxa de honestidade, que nos experimentos é de 20%.

| Tipo | Como fornecedor | Como avaliador |
|---|---|---|
| Device honesto | Envia só dados válidos. | Não avalia. |
| Device malicioso | Envia dados inválidos. | Não avalia. |
| Gateway honesto | Entrega o dado real. | Dá a nota correta. |
| Gateway malicioso | Entrega dados inválidos. | Inverte a nota correta. |
| Gateway egoísta | Não responde aos pedidos. | Não avalia. |
| Gateway perturbador | Age como honesto até a reputação passar do limiar alto. Depois age como malicioso até cair abaixo do limiar baixo, e volta a agir como honesto. | Segue a mesma fase. |

Nos cenários executados, o limiar alto do perturbador é 0.8 e o baixo é 0.5.

---

## Organização das pastas

```text
.
├── Dockerfile                    # Monta a imagem do Gateway (API da Tangle + Zato)
├── config/
│   ├── enmasse/enmasse.yaml      # Rotas REST e tarefas periódicas do Zato
│   ├── auto-generated/env.ini    # Senhas e caminho do projeto Zato
│   └── python-reqs/requirements.txt
└── impl/
    ├── src/
    │   ├── services/             # Código do Gateway (serviços Zato)
    │   └── archives/devices.json # Mapeamento dos Devices
    └── scripts/
        ├── local/                # Execução em uma máquina
        ├── larsid/               # Execução nas máquinas do laboratório
        │   └── distribuido/      # Experimentos distribuídos e cenários
        ├── analise/              # Métricas, tabelas e figuras
        └── resultados/           # Saída dos experimentos (fora do Git)
```

### Código do Gateway (`impl/src/services/`)

| Arquivo | O que faz |
|---|---|
| `soft_iot_service_handler.py` | Ciclo da requisição, escolha do fornecedor e cálculo da reputação conjunta. |
| `soft_iot_trust.py` | Reputação do Gateway, credibilidade e K-Means. |
| `soft_iot_device_trust.py` | Registro dos Devices na Tangle, avaliação dos Devices e confiança direta. |
| `soft_iot_node_type.py` | Comportamento de cada tipo de nó e troca de fase do perturbador. |
| `soft_iot_dlt_client.py` | Leitura e escrita na Tangle. |
| `soft_iot_dlt_mqtt.py` | Recebe as mensagens da Tangle em tempo real e responde aos pedidos de serviço. |
| `soft_iot_storage.py` | Broker MQTT interno, banco local das leituras, agregação e limpeza. |
| `soft_iot_data_exposure.py` | Rotas REST que entregam os dados, inclusive para outros Gateways. |
| `soft_iot_mapping_devices.py` | Comandos TATU enviados aos Devices. |
| `soft_iot_gateway_state.py` | Estado local do Gateway e tabela de requisições, em SQLite. |
| `soft_iot_id_manager.py` | Identificador, IP e grupo do Gateway. |
| `soft_iot_zmq_server.py` | Integração antiga por ZMQ. Está desativada. |

### Scripts

| Pasta | Arquivo | O que faz |
|---|---|---|
| `local/` | `tangle_local.py` | Sobe uma Tangle local com Fogbed. |
| `local/` | `executar_local_continuo.py` | Sobe Gateways e Devices, roda as rodadas e coleta os resultados. |
| `local/` | `executar_local_antigo.py` | Versão da arquitetura anterior. |
| `larsid/` | `verificar_maquinas.py` | Mostra se as máquinas do laboratório estão livres. |
| `larsid/` | `teste_uma_maquina.py` | Roda um teste completo em uma máquina do laboratório. |
| `larsid/` | `subir_tangle.sh` | Sobe uma Tangle só com Docker, sem Fogbed. |
| `larsid/` | `teste_swarm.sh` | Testa se as máquinas conseguem formar um Docker Swarm. |
| `larsid/` | `remover_containers.py`, `remover_imagens.py` | Limpam as máquinas. |
| `larsid/` | `extrair_hardware.py` | Coleta o hardware das máquinas. |
| `larsid/` | `executar_fogbed.py` | Execução distribuída com Fogbed, da arquitetura anterior. |
| `larsid/distribuido/` | `experimento_distribuido.py` | Executa um arquivo de cenário em várias máquinas. |
| `larsid/distribuido/` | `rodar_relatorio.py` | Executa os três valores de β de um ou mais cenários em sequência. |
| `larsid/distribuido/` | `relatorio_base.py` | Parâmetros comuns a todos os cenários do TCC. |
| `larsid/distribuido/` | `relatorio_cN_pesoP.py` | Um arquivo para cada cenário e valor de β. |
| `larsid/distribuido/` | `relatorio_limX_peso0.py` | Testes com 50%, 60% e 70% de Gateways maliciosos. |
| `larsid/distribuido/` | `relatorio_monop_peso50.py` | Cenário 4 com escolha sempre do melhor fornecedor, sem roleta. |
| `larsid/distribuido/` | `capacidade_dN.py` | Testes com N Gateways por máquina, que definiram o limite de 4. |
| `larsid/distribuido/` | `config_exemplo.py` | Modelo para criar um cenário novo. |
| `analise/` | ver [Analisar os resultados](#analisar-os-resultados) | |

---

## Pré-requisitos

- Linux com Docker.
- Python 3 com `matplotlib` para os scripts de análise.
- Para a execução local, o [Fogbed](https://larsid.github.io/fogbed/) e o pacote `fogledgerIota`.
- Para a execução no laboratório, acesso SSH às máquinas `larsid01` a `larsid13`. O Fogbed não é usado nesse caso.
- As imagens Docker do Gateway, do Device (`silviozv/python-iot-device:1.0.1`) e do Hornet.

---

## Construir a imagem do Gateway

O container usa uma cópia do código feita no momento do build. Por isso a imagem precisa ser reconstruída sempre que algo em `impl/src/services/` mudar.

```bash
docker build -t silviozv/soft-iot-gateway-zato-vertical:1.0.1 .
```

O build tem duas etapas. A primeira compila a [Tangle Hornet API](https://github.com/larsid/tangle-hornet-api), na versão `v1.0.1`. A segunda copia o projeto para a imagem base do Zato (`rhianpablo11/esb-zato-soft-iot:v12`).

As máquinas do laboratório baixam a imagem pelo nome com `docker pull`. Assim, para usar uma versão nova no laboratório, publique a imagem com `docker push` e atualize `IMG_GATEWAY` no arquivo de cenário ou no `relatorio_base.py`.

Para conferir se a imagem tem o código novo, procure um trecho do código dentro dela.

```bash
docker run --rm --entrypoint grep silviozv/soft-iot-gateway-zato-vertical:1.0.1 -n "<trecho>" /opt/hot-deploy/myproject/impl/src/services/<arquivo>.py
```

---

## Executar em uma máquina

Esse modo serve para testar mudanças com poucos Gateways. São dois terminais.

**Terminal 1.** Sobe a Tangle.

```bash
python3 impl/scripts/local/tangle_local.py
```

No fim, o script mostra o IP do nó Hornet. Para encerrar a Tangle, digite `p`.

**Terminal 2.** Sobe os Gateways e os Devices e executa as rodadas.

1. Abra `impl/scripts/local/executar_local_continuo.py`.
2. Coloque o IP do nó Hornet em `HORNET_IP`.
3. Ajuste a lista `GATEWAYS`, com o tipo e a honestidade de cada um, e `DEVICES_PER_GATEWAY`.
4. Confira as imagens em `IMG_GATEWAY` e `IMG_DEVICE`.
5. Execute o script.

```bash
python3 impl/scripts/local/executar_local_continuo.py --runs 5 --minutes 10
```

Os resultados ficam em `impl/scripts/resultados/local/run_N/`.

Para acompanhar um Gateway durante a execução, use `docker logs -f gat0`.

---

## Executar no laboratório

Os experimentos rodaram em 13 máquinas de um laboratório (LARSID), com 4 Gateways e 8 Devices por máquina. As máquinas formam um Docker Swarm e compartilham uma rede virtual. Cada máquina roda um nó Hornet, e a primeira também roda o coordenador da Tangle. Tudo é controlado do seu computador por SSH.

Os comandos abaixo são executados dentro de `impl/scripts/larsid/distribuido/`.

### 1. Verificar as máquinas

As máquinas são compartilhadas. Antes de começar, confira se estão livres.

```bash
python3 ../verificar_maquinas.py --senha
```

### 2. Rodar os cenários

O `rodar_relatorio.py` executa os três valores de β de um cenário, um depois do outro. Ele pede a senha do SSH uma vez. Se for interrompido, retoma a partir das rodadas que ainda faltam.

```bash
python3 rodar_relatorio.py c4                # β = 1, 0.5 e 0 do cenário 4
python3 rodar_relatorio.py c4 --pesos 50     # só β = 0.5
python3 rodar_relatorio.py c5 c6             # vários cenários em sequência
```

Cada cenário tem 10 rodadas de 40 minutos para cada valor de β. Por isso as execuções são longas. Rode dentro do `tmux`, para que a execução continue se a conexão cair.

```bash
tmux new -s relatorio
python3 rodar_relatorio.py c4
# Ctrl+B e depois D para sair. Para voltar, tmux attach -t relatorio
```

Os cenários executados foram estes.

| Cenário | Gateways | Devices maliciosos |
|---|---|---|
| C1 | 100% honestos | 0% |
| C2 | 30% maliciosos | 0% |
| C3 | 100% honestos | 30% |
| C4 | 30% maliciosos | 30% |
| C5 | 30% perturbadores | 0% |
| C6 | 30% perturbadores | 30% |
| C7 | 20% maliciosos, 20% perturbadores e 10% egoístas | 0% |
| C8 | 20% maliciosos, 20% perturbadores e 10% egoístas | 30% |

Os nós maliciosos são sorteados de novo a cada rodada. A rodada k tem o mesmo sorteio nos três valores de β, para que a comparação entre eles seja justa.

### 3. Rodar um único arquivo de cenário

O `experimento_distribuido.py` executa um arquivo de configuração por vez. Ele tem quatro ações.

```bash
python3 experimento_distribuido.py iniciar --config relatorio_c4_peso50.py --senha
python3 experimento_distribuido.py status  --config relatorio_c4_peso50.py --senha
python3 experimento_distribuido.py coletar --config relatorio_c4_peso50.py --senha
python3 experimento_distribuido.py parar   --config relatorio_c4_peso50.py --senha
```

- `iniciar` sobe tudo, executa as rodadas e coleta os resultados.
- `status` mostra o que está em execução nas máquinas.
- `coletar` traz os resultados na hora, com os Gateways ainda no ar.
- `parar` remove os containers criados pelo experimento e desfaz o Swarm.

Se o `iniciar` falhar no meio, o que já subiu continua nas máquinas. Nesse caso, rode `coletar` e depois `parar`.

### Onde ficam os resultados

Cada configuração gera a pasta `impl/scripts/resultados/distribuido/<nome do arquivo>/`, com uma subpasta `run_N` por rodada.

| Arquivo | Conteúdo |
|---|---|
| `meta.json` | Parâmetros da rodada, máquina de cada Gateway e status da rodada. |
| `gatN.log` | Log do Gateway N. |
| `gatN_requests.csv` | Todas as requisições feitas pelo Gateway N. |
| `dados_consolidados.json` | Estado final de todos os Gateways. |
| `recursos.csv` | CPU, memória, rede e disco de cada container a cada 30 s. |

Os relógios das máquinas não estão sincronizados. A diferença de cada uma fica em `meta.json`, e os scripts de análise já fazem essa correção.

Mais detalhes sobre a execução distribuída estão no [README da pasta distribuido](impl/scripts/larsid/distribuido/README.md).

---

## Analisar os resultados

Os comandos abaixo são executados dentro de `impl/scripts/analise/`. Eles leem as pastas de `resultados/distribuido/` e consideram só as rodadas com status "completo".

### Ordem de uso

**1. Compactar os logs (opcional).** Os logs ocupam muito espaço. Este script compacta os logs das rodadas completas com gzip e confere se o arquivo compactado é idêntico ao original antes de apagá-lo. Os outros scripts leem os arquivos `.gz` direto.

```bash
python3 compactar_resultados.py ../resultados/distribuido/relatorio_c4_peso50
```

**2. Calcular as métricas.** Calcula as métricas de cada rodada e a média entre as rodadas. O resultado fica em `metricas.json`, dentro da pasta de cada configuração.

```bash
python3 metricas.py --cenario c4        # os três valores de β do C4
```

| Métrica | O que mede |
|---|---|
| TDM | Fração dos nós maliciosos que terminaram abaixo de 0.5. |
| TFP | Fração dos nós honestos que terminaram abaixo de 0.5. |
| Tdet | Tempo até um nó malicioso cair abaixo de 0.5 e não voltar. |
| TC | Fração das requisições atendidas por fornecedores honestos. |
| TRM | Quanto as interações com nós maliciosos caíram em relação a uma escolha aleatória. |
| Índice de Jain | Se as requisições ficaram bem distribuídas entre os Gateways honestos. |

O script também calcula o tempo de leitura e escrita na Tangle e o uso de CPU e memória.

**3. Gerar as tabelas.** Gera as tabelas em LaTeX a partir dos `metricas.json`. A saída fica em `resultados/distribuido/tabelas/`.

```bash
python3 gerar_tabelas.py c1 c2 c3 c4
python3 gerar_tabelas.py                # todos os cenários que já têm métricas
```

**4. Gerar as figuras.** A saída fica em `resultados/distribuido/figuras/`, em PDF e PNG.

| Script | Figura |
|---|---|
| `figura_cenario.py c2` | Evolução da confiança de honestos e maliciosos, com um painel por β. |
| `figura_reputacao_gateways.py c3` | Reputação dos Gateways honestos conforme a quantidade de Devices maliciosos. Com `--com-maliciosos`, inclui os Gateways maliciosos. |
| `figura_confianca_devices.py c4` | Confiança direta dos Devices conforme o tipo do Device e do Gateway dono. Com `--por-peso`, gera um painel por β. |

### Scripts de apoio

| Script | Uso |
|---|---|
| `grafico_rodada.py <pasta da rodada>` | Gráficos de uma única rodada, para conferir se ela saiu certa. |
| `comparar_capacidade.py <rodadas>` | Compara os testes de capacidade. A primeira rodada informada é a referência. |
| `abrir_gz.py` | Funções usadas pelos outros scripts para ler arquivos `.gz`. Não é executado direto. |

---

## Como modificar

### Criar um cenário novo

1. Em `impl/scripts/larsid/distribuido/`, copie um arquivo parecido com o que você quer, como `relatorio_c4_peso50.py`.
2. Dê um nome novo ao arquivo e mude a variável `NOME` para o mesmo nome. Ela define a pasta dos resultados.
3. Ajuste a fração de Gateways e Devices maliciosos (`FRACAO_GW` e `FRACAO_DEV`) e o `DEVICE_REPUTATION_WEIGHT`.
4. Para mudar o número de rodadas ou a duração, defina `RODADAS` e `MINUTOS` no próprio arquivo. Eles substituem os valores do `relatorio_base.py`.
5. Execute com o `experimento_distribuido.py`. Se o arquivo seguir o padrão `relatorio_<nome>_peso<P>.py`, o `rodar_relatorio.py <nome>` também funciona.

Para um cenário montado à mão, com cada Gateway definido um a um, use o `config_exemplo.py` como modelo.

### Mudar parâmetros do sistema

Os parâmetros do sistema chegam ao Gateway por variáveis de ambiente. Nos arquivos de cenário, eles têm o mesmo nome sem o prefixo `Zato_`. Por exemplo, `REP_PRIOR_WEIGHT` no cenário vira `Zato_REP_PRIOR_WEIGHT` no Gateway. A lista completa está em [Variáveis de ambiente](#variáveis-de-ambiente).

Esses valores não exigem reconstruir a imagem.

### Mudar o código do Gateway

| Para mudar | Arquivo | Onde |
|---|---|---|
| A fórmula da reputação conjunta ou a escolha do fornecedor | `soft_iot_service_handler.py` | Tarefa `select_best_node` e função `choose_probabilistic`. |
| O cálculo da reputação do Gateway ou da credibilidade | `soft_iot_trust.py` | Serviços `soft-iot.reputation.orchestrator` e `soft-iot.reputation.credibility.manager`. |
| O cálculo da confiança direta do Device | `soft_iot_device_trust.py` | Serviço `soft-iot.reputation.device`. |
| O comportamento de um tipo de nó | `soft_iot_node_type.py` | Classe `NodeTypeManager`. |
| A frequência das tarefas | `config/enmasse/enmasse.yaml` | Seção do `external_scheduler`. |

Depois de mudar o código, reconstrua a imagem, conforme [Construir a imagem do Gateway](#construir-a-imagem-do-gateway).

### Adicionar um tipo de nó

1. Em `soft_iot_node_type.py`, crie o comportamento do novo tipo como fornecedor e como avaliador, com um número novo para `Zato_NODE_TYPE`.
2. Em `soft_iot_dlt_mqtt.py`, confira se o novo tipo deve responder aos pedidos de serviço.
3. Em `experimento_distribuido.py`, adicione o nome do tipo ao dicionário `TIPOS`.
4. Reconstrua a imagem.

### Cuidados com o Zato

- O Zato carrega os módulos em ordem alfabética. Se um arquivo `soft_iot_*` importar outro no topo, o import pode falhar. Por isso os imports entre esses módulos ficam dentro das funções.
- O Zato pode carregar mais de uma cópia do mesmo módulo. Um valor que precisa ser único no container, como o identificador do Gateway, deve ficar em arquivo ou banco, e não numa variável do módulo.
- Fora de um serviço, como numa thread do MQTT, use `server.invoke_async(nome, payload, None)` para chamar outro serviço.

---

## Logs do Gateway

O log de cada Gateway registra os eventos usados nas métricas. Para ver ao vivo, use `docker logs -f gat0`.

| Evento | Quando aparece |
|---|---|
| `[CONFIG]` | Uma vez, no início, com os parâmetros do Gateway. |
| `[REQ]` | Quando a requisição é publicada e quando termina a espera pelas respostas. |
| `RANKING:` | A cada escolha, com a reputação de cada Gateway, de cada Device e da dupla. |
| `ESCOLHA:` | Fornecedor escolhido e sua posição no ranking. |
| `[AVALIACAO]` | Avaliação do fornecedor, com a nota e a credibilidade antes e depois. |
| `[AVALIACAO DEVICE]` | Avaliação dos próprios Devices. |
| `[PROVEDOR]` | Quando este Gateway entrega um dado a outro. |
| `[CONDUTA]` | Troca de fase do perturbador. |
| `[FIM]` | Status final da requisição. |
| `LEDGER_TEMPO` | Tempo de cada leitura e escrita na Tangle, em ms. |

O status final de uma requisição pode ser `FINISHED` (dado válido), `FINISHED_INVALID_DATA` (dado inválido), `FAILED_DATA_CONSUMPTION` (falha no HTTP), `FAILED` (sem respostas), `FAILED_NO_SERVICES` (nenhuma dupla encontrada) ou `TIMEOUT`.

---

## Referência

### Variáveis de ambiente

#### Gateway

| Variável | O que define | Padrão |
|---|---|---|
| `Zato_NODE_TYPE` | Tipo do Gateway. 1 honesto, 2 malicioso, 3 egoísta e 4 perturbador. | 1 |
| `Zato_HONESTY_RATE` | Porcentagem das ações em que o nó age de forma honesta. | 100 |
| `Zato_DEVICE_REPUTATION_WEIGHT` | Peso do Device na reputação conjunta, em %. Corresponde a (1 − β) · 100. | 50 |
| `Zato_SELECTION_MODE` | Escolha do fornecedor. 0 escolhe o melhor do ranking e 1 sorteia por roleta. | 0 |
| `Zato_TRUST_THRESHOLD` | Reputação conjunta mínima para participar da escolha. | 0.5 |
| `Zato_EXPLORATION_RATE` | Porcentagem das escolhas feitas entre candidatos novos ou fora do topo. | 0 |
| `Zato_MIN_EVALUATORS` | No modo 1, avaliadores necessários para um Gateway deixar de ser novo. | 5 |
| `Zato_SELECTION_EXPONENT` | No modo 1, expoente aplicado à reputação conjunta na roleta. | 1 |
| `Zato_REP_CREDIBILITY_MODE` | Uso da credibilidade. 0 não usa, 1 usa a do momento da avaliação e 2 usa a atual. | 2 |
| `Zato_REP_PRIOR_WEIGHT` | Quantas avaliações o 0.5 inicial representa na reputação do Gateway. | 5 |
| `Zato_RELIABILITY_THRESHOLD` | Limiar da confiabilidade na credibilidade. | 0.5 |
| `Zato_CONSISTENCY_THRESHOLD` | Limiar da consistência na credibilidade. | 0.5 |
| `Zato_DISTURBING_HIGH_THRESHOLD` | Reputação a partir da qual o perturbador passa a atacar. | 0.9 |
| `Zato_DISTURBING_LOW_THRESHOLD` | Reputação abaixo da qual o perturbador volta a agir como honesto. Vazio desativa a volta. | vazio |
| `Zato_DEVICE_EVAL_FLUSH_SECONDS` | Intervalo de envio das avaliações dos Devices para a Tangle, em segundos. | 20 |
| `TANGLE_NODE_URL`, `TANGLE_NODE_PORT` | Nó Hornet usado pela API da Tangle. | |
| `Zato_DLT_MQTT_IP`, `Zato_DLT_MQTT_PORT` | Broker MQTT do nó Hornet. | 127.0.0.1 e 1883 |
| `Zato_GATEWAY_REAL_IP` | IP anunciado aos outros Gateways. Sem ele, o Gateway descobre o próprio IP. | |

#### Device

| Variável | O que define | Padrão |
|---|---|---|
| `BROKER_IP`, `BROKER_PORT` | Broker MQTT do Gateway dono. | 127.0.0.1 e 1883 |
| `SUCCESS_RATE` | Porcentagem das leituras válidas. Abaixo de 100, o Device é malicioso. | 100 |

### Mensagens na Tangle

Cada mensagem tem um índice, que funciona como um canal, e um campo `type`, que diz o que ela registra.

| Índice | Tipo | Conteúdo |
|---|---|---|
| `SVC_DISCOVERY` | `SVC_REQUEST` | Pedido de serviço. |
| `SVC_DISCOVERY` | `SVC_RESPONSE` | Resposta de um Gateway que tem o serviço. |
| `GW_EVAL_<gateway>` | `GW_EVALUATION` | Avaliação recebida por um Gateway. |
| `GW_CRED_<avaliador>` | `GW_CREDIBILITY` | Credibilidade atual de um avaliador. |
| `GW_DEVS_<gateway>` | `DEV_REGISTRATION` | Devices registrados por um Gateway. |
| `DEV_EVAL_<device>` | `DEV_EVALUATION` | Notas dadas por um Gateway aos seus Devices. |

Só o índice `SVC_DISCOVERY` chega pelo MQTT, em tempo real. Os demais são lidos sob demanda pela API REST.

### Portas

| Porta | Uso |
|---|---|
| 11223 | REST do Zato, no Gateway. |
| 3000 | API da Tangle, dentro do container do Gateway. |
| 14265 | REST do nó Hornet. |
| 1883 | MQTT do nó Hornet e MQTT interno de cada Gateway. |

---

## Limitações conhecidas

- O estado do Gateway fica em `/tmp`, dentro do container. Ele se perde se o container reiniciar.
- As senhas do Zato são fixas e servem só para experimentos.
- Um Gateway fora do ar perde os pedidos de serviço publicados nesse período, já que o MQTT do Hornet não guarda mensagens.
- A leitura na Tangle fica mais lenta com o tempo, porque cada Gateway lê o histórico completo de avaliações.
- A ordem de subida dos containers depende de esperas fixas. Em máquinas lentas, pode ser preciso aumentá-las.
- O `executar_fogbed.py` e o `executar_local_antigo.py` ainda usam a arquitetura anterior, com a ponte ZMQ.

---

## Referências

- D. Arthur e S. Vassilvitskii. "k-means++: The advantages of careful seeding". SODA, 2007.
- M. Debe et al. "IoT public fog nodes reputation system: A decentralized solution using Ethereum blockchain". IEEE Access, 2019.
- S. D. Kamvar, M. T. Schlosser e H. Garcia-Molina. "The EigenTrust algorithm for reputation management in P2P networks". WWW, ACM, 2003.
- S. Popov. "The Tangle". IOTA Foundation, 2018.
- A. C. d. S. Santos e A. A. T. R. Coutinho. "Sistema de reputação distribuído com blockchain para ecossistemas IoT". Trabalho de Conclusão de Curso, UEFS, 2024.
- IOTA Foundation. IOTA Documentation. <https://docs.iota.org/>
- LARSID. Fogbed. <https://larsid.github.io/fogbed/>
- Zato. <https://github.com/zatosource/zato>
