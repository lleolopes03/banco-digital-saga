-- Situacao de cada transferencia do ponto de vista das contas. E o que impede dois comandos que competem
-- (ex.: credito e estorno da mesma transferencia) de terem efeito os dois.
CREATE TABLE transfer_operations (
    transfer_id         UUID PRIMARY KEY,
    status              VARCHAR(20) NOT NULL,
    credited_account_id UUID,
    version             BIGINT NOT NULL DEFAULT 0,
    created_at          TIMESTAMPTZ NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL
);

-- Transferencias em andamento no momento do deploy: a situacao e deduzida dos eventos que cada passo gravou no
-- Outbox na mesma transacao do saldo. Sem isto, um debito ou estorno pendente nao encontraria a sua operacao.
INSERT INTO transfer_operations (transfer_id, status, credited_account_id, created_at, updated_at)
SELECT aggregate_id,
       CASE
           WHEN bool_or(event_type IN ('ReservationReleased', 'DebitReversed')) THEN 'CANCELLED'
           WHEN bool_or(event_type = 'CreditConfirmed') THEN 'CREDITED'
           WHEN bool_or(event_type = 'DebitConfirmed') THEN 'DEBITED'
           WHEN bool_or(event_type = 'TransferReserved') THEN 'RESERVED'
           ELSE 'CANCELLED'
       END,
       (max(payload ->> 'accountDestinoId') FILTER (WHERE event_type = 'CreditConfirmed'))::uuid,
       min(created_at),
       max(created_at)
FROM outbox_events
WHERE aggregate_type = 'Transfer'
GROUP BY aggregate_id;
