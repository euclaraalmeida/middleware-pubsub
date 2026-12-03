# Andamento em 21/11/2026

Registro histórico baseado no cronograma de implementação e avaliação de
Clara e Mariana. A entrega técnica da Mariana, ainda local em 21/11, foi
incorporada à `main` no merge `b5fafc2`.

| Dia | Clara | Mariana |
| --- | --- | --- |
| Terça, 17/11 | Protocolo binário, codificação, reconstrução de quadros e testes publicados. | TCP concorrente, identificação, SQLite e testes publicados. |
| Quarta, 18/11 | Publicador, UUID, fila RAM, ACK e reenvio publicados. | Publicação atômica, descarte e deduplicação publicados. |
| Quinta, 19/11 | Assinante, comandos, ACK na RAM e reconexão publicados. | Inscrições, entregas, ACK individual e recuperação publicados. |
| Sexta, 20/11 | Seis cenários, instrumentação, CSVs e instruções publicados. | Capacidade, espera sem ACK, liberação de vagas, verificações e documentação implementadas nesta entrega local. |
| Sábado, 21/11 | Faltam repetições com cargas variadas, gráficos e análise final. | Relatório técnico redigido, validações complementares disponíveis; falta incorporar os gráficos e a análise final e revisar com Clara. |

## Entrega técnica da Mariana

- Limite padrão de 10.000 leituras pendentes e ajuste por `--capacidade`.
- Retomada após ACK sem prender o recebimento de comandos na conexão.
- Identificação duplicada, limpeza de conexões, encerramento e SQLite concorrente.
- Consulta direta de pendências por `python -m broker.estado`.
- Testes de capacidade, reenvio com ACK perdido, reinício e término forçado.
- Verificador que usa o avaliador da Clara e preenche 10.000 vagas por TCP.
- Relatório com arquitetura, decisões, trade-offs, evidências e limitações.

Os registros de validação local ficam em `resultados/broker/`. Os resultados
anteriores de Clara permanecem nos diretórios originais. Não há alteração da
biblioteca cliente, do protocolo nem do avaliador de Clara nesta etapa.

## O que foi integrado na etapa de 21/11

- Repetições com diferentes números de sensores, inscritos, capacidade e
  quedas de broker, guardando parâmetros, ambiente e revisão atualizada
  (concluído em 02/12 no commit `d6d61bd`).
- Geração dos seis gráficos de latência, vazão, filas, confirmações e
  recuperação em `resultados/campanha-20261202-203857/graficos/`.
- Incorporação da análise quantitativa e dos gargalos observados em
  [docs/relatorio.md](relatorio.md).

A perda controlada do ACK de publicação já está automatizada no verificador
do broker, com o publicador e o avaliador reais. Isso supre essa verificação
de integração sem modificar os arquivos sob responsabilidade de Clara.

## Fechamento conjunto

1. Publicar e integrar os commits desta etapa. Concluído no merge `b5fafc2`.
2. Clara repetir a avaliação contra a revisão integrada, usando a consulta
   de estado para observar também as pendências persistidas. Concluído em `d6d61bd`.
3. Incorporar os gráficos e a avaliação final ao relatório. Concluído em [docs/relatorio.md](relatorio.md).
4. Conferir os comandos em ambiente limpo e ensaiar a apresentação e a defesa
   individual. Cada integrante deve explicar suas decisões e as limitações.

## Atualização de 27/11/2026

- Clara publicou a coleta durante indisponibilidade do broker no commit
  `79ee016`. O sensor passou a separar coleta e envio, esperar por espaço
  na fila RAM e retomar o envio em ordem com os UUIDs originais.
- A suíte do ajuste teve 79 testes aprovados, incluindo dois testes do sensor
  para espera de ACK, fila cheia, retomada, encerramento e retorno do broker.
- A descrição do cliente agora reflete os testes de inscrição e entrega já
  integrados. Os resultados de 20 e 21/11 permanecem como registros das
  respectivas execuções.

## Atualização de 02/12/2026

- Commit `ca70a66`: Clara adicionou o teste ponta a ponta `pytest` em
  [testes/test_fluxo_sensor_e2e.py](../testes/test_fluxo_sensor_e2e.py),
  mantendo a compatibilidade com `python -m unittest discover`.
- Commit `d6d61bd`: Clara consolidou os três cenários de desempenho
  (`sensores`, `assinantes`/`capacidade` e `queda`), executando três
  repetições por configuração na campanha
  [`campanha-20261202-203857`](../resultados/campanha-20261202-203857/) e
  gerando os seis gráficos finais em `exemplos/gerar_graficos.py`.
- O relatório técnico ([docs/relatorio.md](relatorio.md)) e a documentação
  do repositório foram atualizados para refletir a campanha consolidada.
