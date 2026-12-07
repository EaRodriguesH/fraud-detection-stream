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
- **Janelas de velocidade em Redis**: `ZADD` + `ZREMRANGEBYSCORE` + `ZRANGEBYSCORE` por conta com TTL automático e `SADD`/`SISMEMBER` para histórico de dispositivos.
- **Reprocessamento sem duplicar (Idempotência)**: cada `transactionId` é chave primária em `processed_transactions`; reentregas do Kafka ou reenvios manuais são deduplicados antes de alterar as janelas de velocidade no Redis ou criar casos duplicados na fila de revisão.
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

# Consultar fila de revisão manual e regras
curl http://localhost:8084/api/v1/review-queue?status=OPEN
curl http://localhost:8084/api/v1/rules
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
