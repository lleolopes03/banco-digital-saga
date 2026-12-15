# Changelog

Mudanças relevantes do projeto, agrupadas por data (ainda não há versões numeradas). Formato inspirado em
[Keep a Changelog](https://keepachangelog.com/pt-BR/1.1.0/).

## 2026-12-15

### Corrigido
- Com o Kafka fora do ar, o publicador do Outbox segurava a transação, as linhas travadas e uma conexão do banco por
  minutos, e a única thread de `@Scheduled` parava junto com o timeout das sagas. O producer agora falha em até 10 s, a
  espera pela confirmação tem limite, e o pool de agendamento tem 4 threads. O evento continua `PENDING` e é tentado na
  rodada seguinte.
- `tamanhoPagina` do extrato e das notificações não tinha limite: um usuário autenticado pedia o histórico inteiro de
  uma vez. **Comportamento da API:** o tamanho vai de 1 a 100 e a página mínima é 0 (valores fora disso são ajustados,
  não recusados).
- As portas do `docker-compose.yml` (Redis sem senha, bancos com senha padrão, Kafka, Grafana) estavam abertas para a
  rede inteira. Agora ficam presas a `127.0.0.1`.

### Alterado
- Imagens dos testes e do compose fixadas (Kafka 4.3.1, Redis 7, PostgreSQL 16, Jaeger 1.76.0, OpenTelemetry Collector
  0.156.0, Prometheus 3.5.0, Grafana 12.1.0). Com `:latest`, uma imagem nova podia quebrar o CI sem mudança no código.

## 2026-12-14

### Adicionado
- Reprocessamento automático da DLQ a cada 10 minutos, nos quatro serviços.
- Alertas do Prometheus para mensagens na DLQ e para consumer parado por falta do banco, e painel da DLQ no Grafana.

**Antes do primeiro deploy com reprocessamento:** mensagens que já estão nas DLQs também serão reprocessadas. Uma reserva
antiga, de saga que terminou por timeout antes da correção abaixo, prenderia saldo. Confira as DLQs e
[descarte o que for antigo](docs/resiliencia.md#reprocessamento-automático).

### Corrigido
- A imagem Docker do frontend não encaminhava `/api` nem `/ws`, então nem o login funcionava fora do `ng serve`. **Em
  produção, configure os [endereços dos serviços](docs/configuracao.md#frontend-imagem-docker).**
- Uma queda de poucos segundos do banco mandava para a DLQ todas as mensagens recebidas no período. O consumer agora
  espera o banco voltar.
- **Dinheiro criado ou preso quando o `account-service` ficava fora por mais de 2 minutos.** A saga em timeout continuava
  no mesmo status, então o estorno e o crédito podiam acontecer os dois, o estorno era repetido a cada timeout, e uma
  reserva feita depois do timeout nunca era liberada. Agora a saga passa por `COMPENSATING`, e o `account-service` guarda
  a situação de cada transferência (`transfer_operations`) na mesma transação do saldo: crédito e cancelamento são
  excludentes e cada passo tem efeito uma única vez.
- Saga em `ANTIFRAUD_REJECTED` com a liberação perdida ficava travada para sempre; o timeout agora repete o comando.
- Crédito em dobro quando o Redis falhava ao invalidar o cache de saldo depois do commit.
- Evento perdido quando o serviço caía no meio do processamento: `processed_events` é gravado na transação do efeito, e a
  chave do Redis só depois do commit. O Redis fora do ar não manda mais eventos para a DLQ.
- `SagaInstance` sem lock otimista: um evento e o timeout podiam sobrescrever um ao outro.
- CI: `mvnw ... | tee` sem `pipefail` deixava o job verde com testes falhando.
- Valores com mais de 2 casas decimais eram aceitos, e o arredondamento do banco debitava um valor e creditava outro.
  Transferências e depósitos assim agora recebem `400`.
- Conta de origem bloqueada ou fechada conseguia transferir; a saga agora falha com `CONTA_ORIGEM_<status>`.
- WebSocket: um usuário podia assinar `/topic/**` e ver as transferências de todos, ou publicar um status falso.
- `Idempotency-Key` valia para todos os usuários: quem repetisse a chave de outro recebia a transferência dele, e a
  própria não era criada. Agora vale por conta de origem.
- Pedidos simultâneos com a mesma `Idempotency-Key` (ex.: duplo clique) recebiam `500`; agora todos recebem a mesma
  transferência.
- `Idempotency-Key` repetida com outro valor ou destino devolvia a transferência antiga, como se a nova tivesse sido feita.
  **Comportamento da API:** agora responde `409`.
- O login respondia bem mais rápido quando o e-mail não existia, o que revelava quais estavam cadastrados.
- `GET /api/transfers/{id}` devolvia qualquer transferência a qualquer usuário autenticado; agora responde `403` a quem
  não é a conta de origem nem a de destino.
- Login sem limite de tentativas, o que permitia adivinhar senhas. Depois de 5 erros para o mesmo e-mail e IP em 15
  minutos, responde `429`. **Atrás de um proxy**, configure `SERVER_FORWARD_HEADERS_STRATEGY=native`
  ([detalhes](docs/seguranca.md)).
- O limite de transferências era contado pela conta informada no corpo, então qualquer usuário esgotava o de outra conta.
  Agora conta pela conta do token.
- O Redis fora do ar derrubava toda a API autenticada. Agora ela continua respondendo, sem a checagem de logout e sem os
  limites de login e de transferências ([detalhes](docs/resiliencia.md#redis-fora-do-ar)).
- `DebitConfirmationRequestedIdempotencyIT` passava sem que nenhum débito acontecesse.

### Alterado
- **Comportamento da API:** `GET /api/transfers/{id}` e o WebSocket podem devolver o status `COMPENSATING`. Um timeout em
  `STARTED` só vira `FAILED` depois que o `account-service` confirma o cancelamento.
- **Configuração:** `JWT_SECRET` é obrigatória fora do profile `dev`; antes valia um segredo público do repositório.
- O status da saga é enviado pelo WebSocket depois do commit.
- Timeout de 2 s nas conexões com o Redis (o padrão era 60 s).

**Ordem de deploy:** `account-service` antes do `transfer-service`.

## 2026-10-21

### Adicionado
- Documentação OpenAPI completa nos três serviços com API HTTP: resumo e descrição de cada endpoint, respostas com os
  códigos reais (`201`, `202`, `204` e os de erro `400`, `401`, `403`, `404`, `409`, `422`, `429`), schema de erro
  único, exemplos nos DTOs e login marcado como público. `OpenApiContractTest` compara a spec com o comportamento real.
- `EventTypeContractTest` nos quatro serviços: fixa os nomes dos eventos publicados no Kafka.
- Documentação reorganizada em `docs/` (arquitetura de cada tema, configuração, solução de problemas), `CONTRIBUTING.md`
  e este `CHANGELOG.md`; o README passou a ser um documento de entrada.
- CI: o job que falha publica o nome e o stack trace do teste como anotação, e os downloads do Maven têm retry.

### Alterado
- Os consumers roteiam eventos por classe (`EventRouter`) em vez de `switch` com texto. Não há mais texto de tipo de
  evento no código de produção.
- Nomes de comportamento do domínio de conta em português: `Account.abrir`, `depositar` e as fábricas de
  `TransactionLogEntry` (`deposito`, `transferenciaEnviada`, `transferenciaRecebida`, `estorno`).
- **Comportamento da API:** erros de validação (`400`) passam a devolver o formato padrão de erro
  (`timestamp`, `status`, `error`, `message`) com o campo e o motivo, em vez do corpo padrão do Spring.

### Corrigido
- Laço de reconexão do `KafkaAdmin` nos testes `contextLoads`, que consumia CPU e derrubou um job do CI.

## 2026-10-20

### Adicionado
- Poller do Outbox mais rápido (intervalo de 100 ms, envio em pipeline, dreno em loop) e seguro para várias instâncias
  (`FOR UPDATE SKIP LOCKED`, um evento por agregado), com índice parcial e teste de concorrência.
- Tópicos da saga declarados com 3 partições e consumers com 3 threads; dead-letter com partição escolhida pelo producer.
- Jaeger com armazenamento em disco (72 h) e limite de memória; `memory_limiter` no collector; amostragem de traces
  configurável.
- `anatomia-saga.mjs`, que decompõe onde o tempo da saga é gasto.

### Alterado
- Refatoração para responsabilidade única e sem repetição nos quatro serviços (`AccountSagaService`,
  `TransferInitiationService`, `SagaOutboxPublisher`, `OutboxRecordFactory`, `EventPayloadReader`, `BalanceCache`,
  `@RetryOnOptimisticLock`).
- Comentários do backend enxugados para o porquê não óbvio (de 1.092 para 689 linhas).
- Medido na rampa de carga: latência mediana da saga a 12 tx/s de 19,7 s para 0,9 s.

## 2026-10-15

### Adicionado
- Retenção de `outbox_events` e `processed_events` (lotes, transações curtas) e índice TTL no MongoDB.
- Testes de carga (rampa e longa duração) com sementes de contas.
- Falha rápida da saga quando a reserva de saldo é rejeitada (`TransferReservationFailed`), com o motivo real.

### Corrigido
- O `transfer-service` repassa o JWT na pré-checagem síncrona de saldo (antes caía no fallback em 100% dos casos).
- Scrape de métricas do `notification-service` e índices do MongoDB que nunca eram criados.
- README: a saga é orquestrada, não coreografada.

## 2026-08-10

### Adicionado
- `notification-service` de verdade, com MongoDB, consumindo o evento terminal da saga
  (`TransferCompleted`/`TransferFailed`).
- Swagger/OpenAPI (springdoc) em account, transfer e notification.
- `notification-service` no pipeline de CI/CD e no gate ponta a ponta da saga.

## 2026-07-24

### Adicionado
- Dead-letter queue nos consumers Kafka de account-service e antifraud-service.

## 2026-07-23

### Adicionado
- Dead-letter queue nos consumers Kafka do transfer-service.

## 2026-07-20

### Adicionado
- Pipeline de CI/CD: lint, testes com Testcontainers, build de imagens Docker e deploy no Railway.
