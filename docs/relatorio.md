# Middleware Publish/Subscribe para sensores remotos

Maria Clara e Mariana — Programação Distribuída

Instituto Federal da Paraíba · Campus João Pessoa · Prof. Ruan Delgado Gomes

## Cenário e objetivo

No cenário A, sensores remotos produzem leituras de temperatura da água e podem perder
temporariamente a conexão. O sistema distribui essas leituras aos aplicativos
inscritos nos tópicos correspondentes. O objetivo é preservar as publicações
aceitas pelo broker e retomar entregas ainda não confirmadas após reconexões.
Como o cenário admite mais latência e prioriza a confiabilidade das leituras,
o broker persiste a publicação antes de confirmá-la, e o sensor mantém uma
fila para atravessar interrupções temporárias.

Maria Clara implementou o protocolo binário, a biblioteca cliente, os exemplos e o
avaliador de carga. Mariana implementou o broker TCP, o armazenamento SQLite,
o controle de capacidade e as verificações de persistência e recuperação.

## Arquitetura e fluxo

O middleware executa com a biblioteca padrão do Python. Há um único broker.
Os sensores usam `Publicador`; os aplicativos usam `Assinante`. Essas classes
escondem a codificação dos quadros, a conexão TCP e as confirmações.

```mermaid
flowchart LR
    S["Sensor · Publicador"] -->|"PUBLICAR por TCP"| B["Broker"]
    B -->|"ACK_PUBLICACAO"| S
    B <-->|"Tópicos, inscrições e pendências"| D[("SQLite")]
    B -->|"ENTREGAR por TCP"| P["Painel · Assinante"]
    P -->|"ACK_ENTREGA"| B
```

Tópicos podem ser criados e excluídos com o broker em execução. O painel
pode se inscrever e cancelar inscrições pela biblioteca cliente. O tópico
precisa existir antes das inscrições e publicações. Cada cliente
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

## Método de avaliação

A campanha de 02/12/2026 reuniu 45 execuções, com três repetições independentes
para cada uma das 15 configurações. Os clientes e o broker usaram TCP local
e cada repetição teve seu próprio banco SQLite. O ambiente registrado foi
Windows 11, Python 3.13.4, processador Intel com 12 CPUs lógicas e 8 GiB de RAM.
Os testes de sensores concorrentes e de assinantes ativos usaram janelas de
10 segundos, após a preparação das conexões, com taxa configurada de uma
leitura por segundo por sensor. As maiores configurações são ensaios de
estresse. As janelas curtas deixam em aberto o comportamento durante
horas de operação de campo.

A vazão divide o número de publicações com `ACK_PUBLICACAO` e resultado
`OK` pelo tempo da janela. A latência do ACK vai do envio da tentativa
confirmada até a resposta. A latência de chegada vai do primeiro envio
até a primeira chegada no assinante. Uma publicação aceita pode gerar
várias chegadas. Uma entrega confirmada no broker exige o registro do
`ACK_ENTREGA` no SQLite.

Nas figuras, cada círculo aberto mostra uma repetição. O losango
identifica a repetição incompleta. A linha liga as medianas das três
repetições por configuração. Na Figura 2, calcula-se primeiro a mediana
das latências de chegada de cada repetição e depois a mediana desses
três valores. As figuras usam os tamanhos de carga como categorias no
eixo horizontal.

Os [comandos de avaliação](avaliacao.md) permitem reproduzir os ensaios. Os
[registros da campanha arquivados no Git](https://github.com/euclaraalmeida/middleware-pubsub/blob/d6d61bda73533112f65698ea56bdfe10ff60253e/resultados/campanha-20261202-203857/consolidado.csv)
preservam os resultados das execuções completas e incompletas. Das 45
repetições, 44 terminaram sem erro de execução e uma atingiu o timeout de
drenagem. Algumas rodadas também registraram falhas de comunicação e
leituras sem ACK observado até o encerramento.

## Resultados

### Sensores concorrentes

![Vazão de publicações aceitas por número de sensores](../resultados/campanha-20261202-203857/graficos/01_sensores_vazao.png)

*Figura 1. Publicações aceitas por segundo durante a janela de 10 segundos.*

A vazão mediana subiu de 1,00 publicação aceita/s com um sensor para 47,50
com 50, 76,59 com 100, 85,59 com 250 e 96,98 com 500. Dobrar de 250 para
500 sensores acrescentou cerca de 11,4 publicações aceitas/s nesta máquina.
No mesmo intervalo, a mediana da latência de ACK subiu de 250,68 para
411,24 ms, e o p95 do ACK passou de 4.038,21 para 4.397,54 ms
(medianas dos p95 por repetição). As três repetições com 500 sensores
somaram 1.160 retransmissões e 1.005 erros de comunicação. Os logs registraram `database is locked` nas cargas a partir
de 50 sensores. Isso evidencia contenção nas escritas nessas execuções.
O ensaio não separa seu efeito dos custos de agendamento e comunicação.

### Assinantes ativos

![Latência de chegada por número de assinantes](../resultados/campanha-20261202-203857/graficos/03_assinantes_latencia.png)

*Figura 2. Latência de chegada em milissegundos, com dez sensores ativos.*

Com dez sensores, a mediana da latência de chegada foi de 110,61 ms com um
assinante, 173,68 ms com dez, 241,54 ms com 25 e 249,78 ms com 50. Uma
publicação pode gerar uma entrega por assinante. A segunda repetição com
50 assinantes forneceu amostras de latência durante a janela e terminou
com timeout na drenagem, deixando 1.954 entregas pendentes no SQLite.
O ponto destacado preserva a medição dessa repetição e indica seu
encerramento incompleto.

### Capacidade e recuperação

Com um assinante offline, as três capacidades testadas ficaram cheias e
a publicação extra aguardou a liberação de uma vaga. Após o início da
reconexão, os tempos medianos para zerar as entregas pendentes foram
2,56 s, 15,71 s e 31,86 s nas capacidades de 100, 500 e 1.000 leituras.
A espera mediana da leitura extra ficou entre 1,05 e 1,06 s,
incluindo 1 s de observação antes da reconexão.

Na interrupção real do broker, as combinações de 10 leituras/s e 5 s,
25 leituras/s e 15 s, e 50 leituras/s e 30 s acumularam medianas de 49,
327 e 977 leituras no retorno. O último ACK desse grupo chegou, em
mediana, após 1,68 s, 13,49 s e 31,34 s, respectivamente. Todos os UUIDs
acumulados no retorno receberam ACK e chegaram ao assinante nas nove
repetições. Na configuração mais alta, a fila RAM atingiu 1.000 e a coleta
aguardou espaço. Como taxa e duração mudaram juntas, os resultados medem
o efeito combinado.

### Verificação funcional

A [validação histórica do broker](validacao_broker.md) confirma que o
sistema aceita até 10.000 leituras pendentes por TCP, retoma após a liberação
de uma vaga e preserva pendências no reinício com o mesmo SQLite. A perda
controlada do primeiro ACK provocou uma retransmissão do mesmo UUID e
uma única chegada. Depois dessa validação, o ajuste do sensor acrescentou
dois testes de fila cheia, espera de ACK e recuperação após indisponibilidade.
Com o [teste de ponta a ponta](../testes/test_fluxo_sensor_e2e.py), a
suíte executada chegou a 80 testes aprovados, em uma execução separada
da campanha de desempenho.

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

Há um único broker, sem replicação. A biblioteca se reconecta ao mesmo
endereço e não alterna entre instâncias automaticamente. O serviço fica indisponível durante sua
queda e retoma pendências ao voltar com o mesmo banco. Os testes não simulam
falha física do disco ou queda de energia. O projeto prioriza uma implementação
simples e verificável, mantendo explícitas essas limitações.

## Conclusão técnica e preparação da entrega

A solução conecta sensores e inscritos por TCP, persiste publicações antes
de confirmar e recupera entregas pendentes. Os identificadores permitem
repetir tentativas sem criar novas publicações. A capacidade global aplica
espera quando um inscrito impede a conclusão de muitas leituras.

A campanha demonstrou recuperação das leituras acumuladas sob as falhas
testadas. Sob maior concorrência, a vazão cresceu menos que a carga oferecida,
e a latência aumentou. Os dados descrevem o comportamento nessa máquina.
Eles não estabelecem uma capacidade universal nem isolam o efeito de um
sensor com conexão lenta sobre os demais. O cenário histórico de consumidor
lento mede atraso no consumo da aplicação, que é uma condição diferente.
