-- A chave de idempotencia e escolhida pelo cliente: duas contas podem usar a mesma sem que uma receba a
-- transferencia da outra.
CREATE UNIQUE INDEX idx_saga_instances_account_idempotency_key ON saga_instances (account_origem_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

DROP INDEX idx_saga_instances_idempotency_key;
