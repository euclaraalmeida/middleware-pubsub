# Avaliação de desempenho

O avaliador usa clientes e broker reais, TCP local e um SQLite novo por
repetição. O broker roda em processo separado. Cada comando executa uma
configuração, com três repetições por padrão, e encerra seus componentes.
Não é necessário iniciar o broker manualmente.

## Cenário 1. Sensores concorrentes

Compare 1, 50, 100, 250 e 500 sensores enviando ao mesmo tópico com um
assinante. Mantenha a mesma taxa por sensor e a janela de 10 segundos em
todas as configurações. A taxa é a cadência solicitada à coleta do sensor.
A aplicação pode gerar menos quando sua fila enche ou quando a máquina
fica sobrecarregada. Os resultados registram as leituras efetivamente geradas.

```powershell
python -B -m exemplos.avaliar sensores --sensores 50 --assinantes 1 --taxa 1 --duracao 10 --repeticoes 3
```

Repita o comando com cada quantidade de sensores. Compare publicações
aceitas por segundo, mediana e p95 de ACK, reenvios e erros. Uma tendência
de latência ou vazão pode indicar saturação sob a carga observada. Identificar
sua causa exige evidência adicional.

## Cenário 2. Destinatários e capacidade

### Parte A. Assinantes ativos

Mantenha dez sensores à mesma taxa e compare 1, 10, 25 e 50 assinantes.
Cada publicação aceita pode gerar uma entrega para cada inscrito. Compare
a latência de publicação e de chegada, as chegadas por segundo e as
confirmações persistidas. Mantenha constantes taxa, duração e número de
sensores entre as configurações.

```powershell
python -B -m exemplos.avaliar assinantes --sensores 10 --assinantes 10 --taxa 1 --duracao 10 --repeticoes 3
```

### Parte B. Assinante offline

O avaliador inscreve dois painéis e desconecta um deles. Publica até
preencher o broker, verifica no SQLite a quantidade de leituras pendentes
e envia uma leitura extra. Se a chamada extra terminar durante
`--observacao`, o ensaio falha. Depois, o painel retorna com o mesmo ID
e confirma suas entregas. O ensaio aguarda a aceitação da leitura extra
e a drenagem das entregas no SQLite.

```powershell
python -B -m exemplos.avaliar capacidade --capacidade 100 --observacao 1 --repeticoes 3
```

Repita com 500 e 1.000. O limite é aplicado somente ao broker dessa
repetição. A espera da leitura extra é medida do primeiro envio observado
até o ACK final. Ela inclui a observação deliberada e a reconexão.
O tempo de recuperação vai do início da reconexão à primeira consulta
que encontra zero entregas pendentes.

## Cenário 3. Rajada e queda do broker

O sensor começa com o broker disponível. O avaliador termina o processo
do broker e, após a pausa, inicia outro processo na mesma porta e com
o mesmo SQLite. Sensor e painel continuam ativos. O sensor coleta e
reenvia com a FIFO existente, que comporta até 1.000 leituras. Ao atingir
o limite, a espera por espaço aparece nos eventos.

```powershell
python -B -m exemplos.avaliar queda --taxa 10 --queda 5 --repeticoes 3
python -B -m exemplos.avaliar queda --taxa 25 --queda 15 --repeticoes 3
python -B -m exemplos.avaliar queda --taxa 50 --queda 30 --repeticoes 3
```

Use `--duracao` para ajustar o período ativo anterior à queda. O conjunto
`coorte_retorno` reúne UUIDs enfileirados antes do retorno observado
que ainda não tinham ACK `OK` naquele momento. O avaliador continua
coletando durante a recuperação, registra separadamente as novas leituras
e mede o tempo e a vazão até o ACK de todos os UUIDs da coorte. O atraso
de reconexão do cliente integra esse tempo. Os três pares variam taxa e
duração simultaneamente. Para isolar o efeito de uma variável, mantenha
a outra fixa.

## CSVs e interpretação

Use `--saida` para mudar a raiz e `--versao` para registrar a revisão.
A saída padrão é `resultados/experimentos/<modo>/<id>/rep-NN/`. Repetições
independentes têm tópicos e bancos isolados. São quatro modos de terminal
para os três cenários, pois o segundo tem duas partes.

- `resumo.csv` registra configuração, repetição, ambiente, resultados
  e erros. Os campos sem amostra ficam vazios quando aplicável.
- `eventos.csv` registra os tempos monotônicos relativos, UUID, cliente,
  tentativa, chegada, consumo, filas, retorno e erros.
- `broker.csv` registra amostras do SQLite. Uma leitura pode ocupar
  uma vaga com várias entregas individuais pendentes.

A janela de carga começa depois da preparação das conexões. Nos modos
`sensores` e `assinantes`, taxas e percentis da janela usam ACKs e chegadas
observados até o final dos segundos configurados. Os totais incluem
o encerramento. O campo `aceitas` conta UUIDs com ACK `OK`. Uma leitura sem
ACK observado pode ainda estar na fila ou já ter sido aceita pelo broker.
Compare esses campos com as pendências e os erros, especialmente em
ensaios interrompidos.

A latência de ACK começa no envio da tentativa confirmada. A latência de
chegada começa no primeiro envio daquele UUID. Os dois eventos usam
o relógio monotônico do processo dos clientes. O p95 usa o posto
`ceil(0,95 × n)`, e as latências do resumo usam milissegundos. A medição
inclui TCP, agendamento e instrumentação. A contagem de confirmações
persistidas combina entregas confirmadas ainda no SQLite com publicações
já concluídas, multiplicadas pelo número fixo de inscritos da repetição.
Na parte A, a taxa de confirmações persistidas usa uma consulta feita
logo após a marca de fim da janela. O intervalo até essa amostra é
registrado separadamente da janela de ACKs e chegadas.

A saída distingue reenvios do publicador, reentregas observadas na rede
e duplicatas consumidas pela aplicação. As leituras sem ACK observado
ou ainda pendentes no fim do prazo indicam resultado incompleto. O pico
de fila é observado durante as inserções e no fim da execução. O ensaio
de queda encerra o processo do broker e preserva o arquivo SQLite.
Ele não representa falha física de disco ou energia.

Cada sensor usa as rotinas reais de coleta e envio, com threads próprias.
A máquina que executa o teste pode limitar as configurações maiores.
Os CSVs registram sistema operacional, Python, processador, CPUs lógicas
e memória física quando disponível. Execute uma configuração de cada vez
e controle as outras cargas na máquina para comparar repetições.

## Validação inicial dos novos cenários

A validação usou uma repetição por modo, com saídas temporárias. Em
`sensores`, dois produtores entregaram oito leituras a um painel. Em
`assinantes`, dois produtores enviaram oito leituras e os dois painéis
registraram 16 chegadas no total. No ensaio de capacidade 4, a publicação
extra esperou o retorno do painel e o broker confirmou as dez entregas
das cinco leituras. Na queda curta, as quatro leituras pendentes na volta
receberam ACK e chegaram ao painel. Todos os ensaios terminaram com zero
pendências persistidas e zero duplicatas consumidas.

## Campanha consolidada em 02/12/2026

A campanha completa com três repetições por configuração foi executada na
revisão `ca70a66` e consolidada em
[`resultados/campanha-20261202-203857`](../resultados/campanha-20261202-203857/),
com os parâmetros em [`execucoes.csv`](../resultados/campanha-20261202-203857/execucoes.csv),
o resumo consolidado em [`consolidado.csv`](../resultados/campanha-20261202-203857/consolidado.csv)
e os seis gráficos PNG/SVG em [`graficos`](../resultados/campanha-20261202-203857/graficos/).
A síntese quantitativa dos resultados e gargalos está incorporada em
[relatório técnico](relatorio.md).

## Histórico

Os CSVs antigos permanecem em seus diretórios originais. O
[verificador de compatibilidade](validacao_broker.md) usa o módulo
`exemplos.avaliar_historico` para reproduzir a validação anterior, sem
misturar essas execuções com a campanha acima.

## Ensaios executados em 20/11/2026

Os seis comandos foram executados uma vez em TCP local, com banco
temporário, broker do commit `1a4d74e` e o avaliador desta etapa. Os
18 CSVs estão em [resultados](../resultados/). Cada resumo registra a
porta usada e o ambiente de execução.

| Cenário | Publicações aceitas | Chegadas únicas | Mediana do ACK (ms) | Mediana da chegada por assinante (ms) |
| --- | ---: | ---: | ---: | --- |
| Básico | 20 | 20 | 6,71 | 14,42 |
| Produtores | 60 | 60 | 31,71 | 69,44 |
| Dois assinantes | 20 | 40 | 18,95 | 38,41 / 50,01 |
| Lento | 20 | 40 | 13,81 | 31,01 / 36,06 |
| Desconectado | 20 | 40 | 6,52 | 16,97 / 244,77 |
| Rajadas | 60 | 60 | 25,57 | 46,94 |

As execuções terminaram com todas as entregas esperadas observadas e
sem pendências de consumo ou de saída. A fila de saída chegou a 30 no
cenário de rajadas. No cenário lento, o pico inferido da fila de entrada
foi 13 no consumidor lento e 1 no ativo. O assinante que voltou recebeu
as 16 leituras enviadas antes do evento de retorno. Nenhum ensaio registrou
retransmissão ou reentrega. Esses ensaios curtos verificam a coleta e o
fluxo local. Comparações de desempenho exigem repetições com os mesmos
parâmetros e condições de execução.

## Validações complementares e próximas medições

A [validação complementar de 21/11](validacao_broker.md) repetiu os seis
cenários com o broker atualizado. Também verificou a saturação em 10.000
leituras por TCP e a perda controlada do primeiro ACK de publicação.
`python -m broker.estado --banco dados/avaliacao.db` consulta as pendências
persistidas no banco, enquanto os CSVs do avaliador registram filas dos
clientes e entregas esperadas ainda não observadas.

O cenário de desconexão do avaliador desliga temporariamente um assinante.
A coleta do sensor durante uma queda do broker foi testada separadamente
em [testes/test_sensor_agua.py](../testes/test_sensor_agua.py). Os CSVs
históricos correspondem às versões executadas em 20 e 21/11. Para avaliar
o desempenho da versão atual, repita os ensaios em condições comparáveis
e registre a revisão e o ambiente de cada execução.
