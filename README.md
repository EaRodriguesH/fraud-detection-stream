# Fraud Detection Stream

Motor de detecção de fraude em tempo quase real em **Java 21**, **Spring Boot 3.4**, **Apache Kafka 3.9**, **PostgreSQL 16** e **Redis 7**, com regras configuráveis em banco de dados, janelas deslizantes de velocidade em Redis, fila de revisão manual e reprocessamento estritamente idempotente.

## Arquitetura

```text
   POST /api/v1/transactions                 Kafka (KRaft)
   ─────────────────────────► [ transactions.incoming ]
                                         │
                                         ▼
                           ┌───────────────────────────┐
                           │  TransactionStreamConsumer│
                           │  + FraudDetectionService  │
                           └────┬────────┬────────┬────┘
                                │        │        │
            ┌───────────────────┘        │        └───────────────────┐
            ▼                            ▼                            ▼
  ┌───────────────────┐       ┌─────────────────────┐      ┌────────────────────┐
  │     Redis 7       │       │    PostgreSQL 16    │      │    Kafka Topics    │
  │ - ZSET velocidade │       │ - fraud_rules       │      │ - fraud.decisions  │
  │ - SET devices     │       │ - processed_tx (PK) │      │ - fraud.alerts     │
  └───────────────────┘       │ - manual_review     │      └────────────────────┘
                              └─────────────────────┘
```

### Recursos principais

- **Regras configuráveis (`fraud_rules`)**: gerenciadas via `/api/v1/rules` (criar, ativar/desativar, ajustar limiar, peso de risco e janela):
  - `HIGH_AMOUNT`: valor unitário acima do limiar configurado (+45 pts)
  - `VELOCITY_COUNT`: quantidade de transações da conta na janela deslizante (+40 pts)
  - `VELOCITY_AMOUNT`: volume financeiro acumulado na janela deslizante (+35 pts)
  - `HIGH_RISK_COUNTRY`: país da transação na lista de alto risco (+30 pts)
  - `NEW_DEVICE_HIGH_VALUE`: dispositivo inédito na conta combinado com valor elevado (+25 pts)
- **Decisão baseada em score**: `< 40` → `APPROVED`, `40..69` → `REVIEW` (prioridade `MEDIUM`), `>= 70` → `BLOCKED` (prioridade `HIGH`).
- **Janelas de velocidade por regra em Redis**: serializadas por conta com lock distribuído no Redis (`fraud:lock:acct:<accountId>`), combinando janela por `eventTime` (`[eventTime - windowSeconds, eventTime + 5m]`) e janela por horário de recebimento no servidor (`fraud:velocity:rx:<accountId>`). Timestamps futuros > 5 min ou mais antigos que 24 h são rejeitados, com retenção alinhada (> 24 h). A gravação no Redis ocorre **somente após o commit** no PostgreSQL.
- **Reprocessamento idempotente, Outbox e DLT**: `INSERT ... ON CONFLICT (transaction_id) DO NOTHING` garante deduplicação sob concorrência sem abortar a transação nem poluir o Redis; um job agendado (`@Scheduled`) republica eventos pendentes (`published_at IS NULL`) para `fraud.decisions` e `fraud.alerts`; eventos inválidos ou falhas esgotadas no consumidor Kafka são roteados para `transactions.incoming.DLT` via `DefaultErrorHandler`.
- **Segurança**: todas as rotas `/api/**` (leitura e escrita) exigem o cabeçalho `X-API-Key` (variável `FRAUD_API_KEY`, padrão de desenvolvimento `dev-fraud-api-key-change-me`). Portas do Docker Compose restritas a `127.0.0.1` e container runtime não-root (`appuser`).
- **Fila de Revisão Manual (`/api/v1/review-queue`)**: lista casos `OPEN`, `CONFIRMED_FRAUD` e `FALSE_POSITIVE`, permitindo resolução auditada por analista.

## Como rodar com Docker Compose

```bash
docker compose up -d --build
```

- API / Swagger UI: `http://localhost:8084/swagger-ui.html`
- Healthcheck: `http://localhost:8084/actuator/health`
- Métricas Prometheus: `http://localhost:8084/actuator/prometheus`

### Exemplo rápido de uso

```bash
# Ingestão assíncrona via Kafka (rotas mutáveis exigem X-API-Key, padrão dev: dev-fraud-api-key-change-me)
curl -X POST http://127.0.0.1:8084/api/v1/transactions \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-fraud-api-key-change-me" \
  -d '{
    "transactionId": "tx-demo-9001",
    "accountId": "acct-404",
    "amount": 6500.00,
    "currency": "BRL",
    "merchantCategory": "ELECTRONICS",
    "countryCode": "XX",
    "deviceId": "dev-new-01"
  }'

# Consultar fila de revisão manual e regras (também exigem X-API-Key)
curl -H "X-API-Key: dev-fraud-api-key-change-me" http://127.0.0.1:8084/api/v1/review-queue?status=OPEN
curl -H "X-API-Key: dev-fraud-api-key-change-me" http://127.0.0.1:8084/api/v1/rules
```

## Como rodar os testes

Com JDK 21 e Docker disponíveis (os testes de integração sobem PostgreSQL 16 + Redis 7 via Testcontainers e Kafka via EmbeddedKafka):

```bash
./mvnw -B clean verify
```

Para encerrar o ambiente Docker:

```bash
docker compose down -v
```

## Licença

MIT — Copyright (c) 2026 EaRHickenbick.
