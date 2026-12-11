# Middleware Publish/Subscribe

Telemetria de temperatura da água no cenário A da disciplina de Programação
Distribuída. Trabalho de **Maria Clara e Mariana**, IFPB Campus João Pessoa.

O [relatório](docs/relatorio.md) descreve a arquitetura, as decisões de
projeto, os testes e os resultados. Ele inclui os dois gráficos da apresentação.

## Demonstração

Use Python 3.11 ou superior. Abra três terminais na raiz do repositório.

**Terminal 1. Inicie o broker.**

```powershell
python -B -m broker --banco dados/demo.db
```

**Terminal 2. Crie o tópico e inicie o painel.**

```powershell
python -B -c "from client.assinante import Assinante; c = Assinante(cliente_id='preparacao'); c.conectar(); print(c.criar_topico('agua/temperatura').campos['resultado'].name); c.fechar()"
python -B -m exemplos.painel_agua --cliente-id painel-agua-01 --topico agua/temperatura
```

A criação mostra `OK` na primeira vez ou `TOPICO_JA_EXISTENTE` nas seguintes.
A inscrição exige que o tópico exista.

**Terminal 3. Inicie o sensor.**

```powershell
python -B -m exemplos.sensor_agua --cliente-id sensor-agua-01 --topico agua/temperatura --intervalo 1
```

O sensor gera uma leitura por segundo. O painel exibe o tópico, a temperatura
e o mesmo UUID que aparece no sensor.

### Continuidade durante uma queda

1. Encerre apenas o broker com Ctrl+C e mantenha o sensor e o painel abertos.
2. Observe os novos UUIDs enfileirados no sensor. A coleta continua enquanto
   houver espaço na fila RAM de 1.000 leituras.
3. Repita o comando do terminal 1 com o mesmo arquivo `dados/demo.db`.
   O painel reconecta com o mesmo ID, e o sensor retoma o envio em ordem.
   Compare os UUIDs enfileirados durante a queda com os recebidos no painel.

## Testes e avaliação

Para rodar os testes da biblioteca padrão:

```powershell
python -B -m unittest discover -s testes -v
```

Com pytest instalado, este comando executa a suíte incluindo o teste de
ponta a ponta:

```powershell
python -B -m pytest -q testes
```

Para rodar somente o teste de ponta a ponta:

```powershell
python -B -m pytest -q testes/test_fluxo_sensor_e2e.py
```

Os testes de integração usam portas livres e bancos temporários.
Os comandos dos ensaios de desempenho estão em
[avaliação](docs/avaliacao.md). A API está descrita em
[biblioteca cliente](docs/cliente.md), e o formato dos quadros em
[protocolo](docs/protocolo.md).
