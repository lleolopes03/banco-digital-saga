-- Lock otimista: um evento Kafka e o SagaTimeoutScheduler podem alterar a mesma saga ao mesmo tempo.
ALTER TABLE saga_instances ADD COLUMN version BIGINT NOT NULL DEFAULT 0;
