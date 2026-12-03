# Middleware Publish/Subscribe para sensores remotos

Clara Almeida e Mariana Sarinho — Programação Distribuída

## Cenário e objetivo

Sensores remotos produzem leituras de temperatura da água e podem perder
temporariamente a conexão. O sistema distribui essas leituras aos aplicativos
inscritos nos tópicos correspondentes. O objetivo é preservar as publicações
aceitas pelo broker e retomar entregas ainda não confirmadas após reconexões.

Clara implementou o protocolo binário, a biblioteca cliente, os exemplos e o
avaliador de carga. Mariana implementou o broker TCP, o armazenamento SQLite,
o controle de capacidade e as verificações de persistência e recuperação.

## Arquitetura e fluxo

O projeto usa Python e somente sua biblioteca padrão. Há um único broker.
Os sensores usam `Publicador`; os aplicativos usam `Assinante`. Essas classes
escondem a codificação dos quadros, a conexão TCP e as confirmações.

O tópico precisa existir antes das inscrições e publicações. Cada cliente
informa um `cliente_id`, que não pode estar em duas conexões simultâneas.
As inscrições são persistentes e continuam cadastradas durante desconexões.
Um novo inscrito não recebe publicações anteriores à sua inscrição.

Ao produzir uma leitura, a biblioteca gera um UUID e a coloca na fila RAM do
sensor, limitada a 1.000 leituras. A biblioteca sinaliza `FilaCheia` se a
aplicação tentar inserir acima do limite. O sensor de exemplo aguarda uma
vaga antes de gerar outra leitura. A coleta e o envio usam threads
separadas e compartilham a fila protegida por uma trava, liberada antes
das operações de rede. O UUID permanece igual nos reenvios. IDs de
solicitação correlacionam cada tentativa à resposta correspondente.

O broker verifica se o UUID já é conhecido. Para uma publicação nova, consulta
o tópico e os inscritos. Sem inscritos, guarda o UUID e o resultado
`DESCARTADA_SEM_INSCRITOS`, sem guardar o conteúdo. Com inscritos e espaço,
grava a leitura e seus destinatários na mesma transação SQLite. Somente após
o commit envia `ACK_PUBLICACAO`. O sensor remove a leitura da fila após `OK`
ou descarte definitivo. Outros resultados preservam a leitura.

O broker encaminha a mensagem aos destinatários registrados. Cada biblioteca
assinante a coloca na fila RAM e envia `ACK_ENTREGA`. O broker registra cada
confirmação separadamente. Sem ACK, reenvia após cinco segundos. Um conjunto
de UUIDs no assinante evita nova entrada na fila durante a mesma execução.

Após a última confirmação, o broker remove conteúdo e entregas, mantendo UUID
e resultado. Se um ACK de publicação se perder, o publicador repete após cinco
segundos. O broker devolve o resultado anterior, sem recriar a publicação.

## Comunicação TCP e protocolo binário

TCP fornece um fluxo ordenado de bytes e trata retransmissões do transporte.
Usá-lo evita implementar controle de perdas, remontagem e ordenação sobre
datagramas. A biblioteca reaproveita a conexão, reduzindo a necessidade de
abrir uma conexão para cada leitura. O protocolo binário com `struct` usa
campos de tamanho definido e texto UTF-8 com comprimento explícito.

O custo dessa escolha inclui estabelecimento e manutenção de conexões,
cabeçalhos de rede, buffers e espera por retransmissões. A entrega ordenada
pode atrasar dados posteriores enquanto uma perda é recuperada. Para este
projeto, a simplicidade de implementação e a confiabilidade do transporte
justificam esse custo. Conexões persistentes e a codificação binária ajudam
a reduzir o custo por leitura, sem afirmar que TCP é o transporte mais leve.

Cada quadro começa com quatro bytes de tamanho, seguidos pela operação,
ID de solicitação e campos daquela operação. Isso permite reconstruir quadros
quando o TCP entrega bytes fragmentados ou várias mensagens juntas. UUIDs
ocupam 16 bytes e a temperatura é um número binário de quatro bytes.
O formato reduz a representação textual, com o custo de exigir um contrato
preciso entre codificador e decodificador. Não há JSON na comunicação de rede.

O ACK do TCP não substitui os ACKs da aplicação: receber bytes não comprova
que o broker fez commit ou que a biblioteca assinante aceitou uma leitura.

## Persistência, concorrência e capacidade

O SQLite guarda clientes, tópicos, inscrições, mensagens, entregas por cliente
e UUIDs concluídos. Cada operação abre sua própria conexão; transações de
escrita usam `BEGIN IMMEDIATE` nos fluxos que exigem verificação e alteração
atômicas. WAL permite leitura durante escrita, mas o SQLite continua com um
escritor por vez. Essa escolha simplifica a persistência, com possível limite
de vazão sob muitas escritas concorrentes.

O servidor possui uma rotina de recepção e uma rotina de envio por conexão
identificada. Há um lock para coordenar quadros escritos no mesmo socket.
O lock global de clientes protege somente os cadastros de conexões e não
permanece adquirido durante espera pela rede. Cancelar uma inscrição ou
excluir um tópico com entregas pendentes é recusado.

O limite padrão é de 10.000 leituras ainda pendentes. Uma leitura para vários
inscritos ocupa uma vaga. A contagem e a inclusão ocorrem na mesma transação,
evitando ultrapassar o limite por publicações concorrentes. UUIDs conhecidos
e descartes sem inscritos não precisam esperar por capacidade.

Quando o broker está cheio, mantém um pedido em espera por conexão, sem ACK
de sucesso. O cliente continua responsável pela cópia local. Reenvios do mesmo
UUID atualizam a tentativa aguardando resposta. Como o publicador da biblioteca
espera o ACK antes da próxima leitura, não é necessária uma fila ilimitada de
pedidos dentro de cada conexão do broker. A recepção continua aceitando ACKs
enquanto esse pedido aguarda.

O último destinatário que confirma uma leitura libera sua vaga. Um aviso
acorda as rotinas de envio, que tentam aceitar as publicações em espera.
A transação que finalmente aceita a leitura define seus destinatários.
Reiniciar o broker preserva a contagem porque ela vem do banco. Inscritos que
ficam offline por muito tempo podem ocupar toda a capacidade; nesse caso,
novas publicações aguardam. O limite controla o acúmulo de leituras, sem
estabelecer cotas individuais ou expiração de inscrições.

## Verificação e resultados disponíveis

Os comandos reproduzíveis estão em [validação do broker](validacao_broker.md)
e [avaliação da Clara](avaliacao.md). A validação de 21/11 executou 77 testes.
Ela cobre os fluxos normais, deduplicação, falhas de gravação, ACKs individuais,
reconexão, concorrência, limite de capacidade e limpeza de conexões.
Um teste termina à força um processo separado após confirmar uma publicação
e recupera a entrega usando o mesmo arquivo de banco.

Os ensaios iniciais da Clara, executados em 20/11 no broker `1a4d74e`, estão
preservados em `resultados/`. Foram seis cenários, uma execução de cada:

| Cenário | Publicações aceitas | Chegadas únicas | Mediana do ACK (ms) |
| --- | ---: | ---: | ---: |
| Básico | 20 | 20 | 6,71 |
| Produtores | 60 | 60 | 31,71 |
| Dois assinantes | 20 | 40 | 18,95 |
| Consumidor lento | 20 | 40 | 13,81 |
| Desconectado | 20 | 40 | 6,52 |
| Rajadas | 60 | 60 | 25,57 |

As 40 chegadas de uma publicação para dois inscritos representam entregas
distintas, sem indicar duplicação indevida. Todas as entregas esperadas foram
observadas nesses ensaios. O cenário lento atrasa o consumo na aplicação,
enquanto a biblioteca continua confirmando a recepção em RAM.

A validação complementar do broker utiliza os mesmos seis cenários e acrescenta
supressão do primeiro ACK, preenchimento de 10.000 vagas pela rede e reinício
com banco cheio. Seus registros ficam separados em `resultados/broker/`, com
um manifesto das fontes executadas. Esses ensaios verificam o comportamento;
não constituem uma comparação estatística de desempenho. A rodada inicial
da validação foi executada em paralelo com a suíte de testes, sem controle
exclusivo da máquina.

Na execução complementar de 21/11, os seis cenários terminaram sem erros:
20/20 chegadas no básico, 60/60 com produtores, 20/40 com dois assinantes,
20/40 com consumidor lento, 20/40 com desconexão e 60/60 em rajadas. A notação
é publicações aceitas/chegadas somadas dos destinatários. A perda do primeiro
ACK gerou duas tentativas para uma publicação e uma única chegada.
A saturação aceitou 10.000 leituras por TCP; a seguinte só recebeu ACK após
uma confirmação liberar espaço. O reinício preservou 10.000 pendências.
Os arquivos estão em
[`validacao-a23a3486314543788dbccde792daff5d`](../resultados/broker/validacao-a23a3486314543788dbccde792daff5d/).

Em 27/11, o commit `79ee016` acrescentou dois
[testes do sensor](../testes/test_sensor_agua.py). Um verifica coleta
durante a espera de ACK, fila cheia, liberação de vaga e encerramento.
O outro acumula leituras com o broker desligado e confirma, após o retorno
do broker real, que os UUIDs chegam na ordem original. A suíte desse
ajuste terminou com 79 testes aprovados. Em 02/12, o commit `ca70a66`
adicionou ainda o teste ponta a ponta em
[testes/test_fluxo_sensor_e2e.py](../testes/test_fluxo_sensor_e2e.py) (`pytest`),
validando o ciclo completo até a consulta de estado em `broker/estado.py`.

### Campanha consolidada de desempenho (02/12/2026)

Em 02/12 (`d6d61bd`), foi executada a campanha de avaliação com **três
repetições por configuração** em processo separado para o broker e SQLite
isolado por repetição, registrada em
[`resultados/campanha-20261202-203857`](../resultados/campanha-20261202-203857/)
(com os gráficos em
[`graficos`](../resultados/campanha-20261202-203857/graficos/)).

1. **Cenário 1 — Sensores concorrentes** (`1`, `50`, `100`, `250`, `500` sensores × `1` assinante, `1 leitura/s`, janela `10 s`):

| Sensores | Aceitas (faixa) | Mediana vazão (pub/s) | Mediana ACK (ms) | Mediana p95 ACK (ms) | Retransmissões (soma 3 rep.) | Erros comunicação (soma 3 rep.) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 10 | 1,00 | 5,95 | 11,02 | 0 | 0 |
| 50 | 477–497 | 47,50 | 136,99 | 2.666,49 | 1 | 1 |
| 100 | 787–815 | 76,59 | 163,99 | 3.194,83 | 59 | 36 |
| 250 | 752–989 | 85,59 | 250,68 | 4.038,21 | 475 | 408 |
| 500 | 1.009–1.096 | 96,98 | 411,24 | 4.397,54 | 1.160 | 1.005 |

O broker manteve zero erros de execução e zero entregas pendentes ao final, mas
atingiu **platô de vazão próximo a ~97 publicações/s** em 500 sensores, com
forte crescimento da latência de cauda (p95 próximo ao timeout de 5 s) e aumento
de retransmissões por contenção na escrita única do SQLite e grande número de
conexões/threads simultâneas.

2. **Cenário 2 — Destinatários (*fan-out*) e capacidade com assinante offline**:
   - **Parte A (`10` sensores × `1`, `10`, `25`, `50` assinantes ativos, `10 s`):** com `1`, `10` e `25` assinantes, todas as repetições concluíram sem erros (`erros_execucao = 0`) e sem pendências finais; a mediana do ACK subiu de `49,85 ms` (`1` assinante) para `159,84 ms` (`25` assinantes), e a mediana de entrega de `110,61 ms` para `241,54 ms`. Com **`50` assinantes**, a mediana da vazão caiu para `7,90 pub/s` (p95 do ACK `2.536,97 ms`) e a repetição 2 atingiu *timeout* de drenagem (`1.954` entregas pendentes ao final), evidenciando o custo multiplicativo do *fan-out* nas gravações em `entregas` e envios simultâneos.
   - **Parte B (`capacidade` `100`, `500`, `1.000` com `1` assinante offline):** em todas as configurações a leitura extra aguardou a janela de observação (`1,05–1,06 s` de espera mediana, sem ACK antecipado) e foi aceita após o retorno do painel; o tempo de confirmação de todas as pendências escalou linearmente (`2,56 s` para `100`, `15,71 s` para `500` e `31,86 s` para `1.000` leituras).

3. **Cenário 3 — Rajada e queda do broker** (`10/s por 5 s`, `25/s por 15 s`, `50/s por 30 s`):
   - Em `10/s` por `5 s`, acumularam-se `49` leituras na volta (mediana) com recuperação da coorte em `1,68 s`.
   - Em `25/s` por `15 s`, acumularam-se `327` leituras com recuperação em `13,49 s`.
   - Em `50/s` por `30 s`, a fila RAM do sensor atingiu o teto de `1.000` leituras (`fila_cheia` registrado em `2`, `24` e `8` eventos nas três repetições), acumulando `977` leituras pendentes na volta e drenando todas em `31,34 s` (mediana), com zero pendências finais e zero duplicatas na aplicação.

## Garantias e limitações

A persistência e a deduplicação protegem as publicações aceitas pelo broker.
Falhas na comunicação podem gerar reenvios. O projeto não oferece processamento
exatamente uma vez de ponta a ponta: o ACK do assinante significa entrada na
fila RAM, e uma falha posterior pode perder essa leitura antes do processamento.
A deduplicação local também se perde com o reinício do processo assinante.

As filas do sensor são voláteis. Durante uma queda, o exemplo continua
coletando até preencher a fila RAM. O emissor aguarda cinco segundos
após uma falha de comunicação, tenta reconectar e retoma o envio na
ordem original quando o broker volta. Com a fila cheia, a coleta fica
suspensa até liberar espaço. Encerrar o processo antes da confirmação
pode perder as leituras que só estavam na memória. O assinante reconecta
automaticamente após perda de uma conexão estabelecida, reutilizando
seu identificador.

O limite de 10.000 restringe leituras pendentes no broker. Ele não limita o
histórico de UUIDs concluídos, o número de inscrições ou conexões, nem a fila
RAM e o conjunto de UUIDs do assinante. Não equivale a um limite total de disco
ou memória. O protocolo identifica clientes, mas não oferece autenticação
ou criptografia. A avaliação considera uma rede local de testes.

Há um único broker, sem replicação. O serviço fica indisponível durante sua
queda e retoma pendências ao voltar com o mesmo banco. Os testes não simulam
falha física do disco ou queda de energia. O projeto prioriza uma implementação
simples e verificável, mantendo explícitas essas limitações.

## Conclusão técnica e preparação da entrega

A solução conecta sensores e inscritos por TCP, persiste publicações antes
de confirmar e recupera entregas pendentes. Os identificadores permitem
repetir tentativas sem criar novas publicações. A capacidade global aplica
espera quando um inscrito impede a conclusão de muitas leituras.

Os testes automatizados (79 testes `unittest` + teste E2E `pytest`), a
validação de saturação de 10.000 vagas e a campanha consolidada de três
repetições por cenário confirmam as garantias funcionais do sistema e
delimitam seus principais gargalos experimentais: contenção de escrita única
no SQLite (~97 pub/s de platô até 500 sensores), custo de *fan-out* com 50
assinantes e teto de 1.000 leituras na fila RAM do sensor durante quedas
prolongadas em alta taxa. O [andamento do cronograma](cronograma.md) registra
a evolução das entregas da dupla.
