package com.bancodigital.transfer.application;

import com.bancodigital.transfer.domain.IdempotencyKeyReusedException;
import com.bancodigital.transfer.domain.InsufficientBalanceException;
import com.bancodigital.transfer.domain.SagaInstance;
import com.bancodigital.transfer.infrastructure.client.AccountServiceClient;
import com.bancodigital.transfer.infrastructure.client.BalanceResponse;
import com.bancodigital.transfer.infrastructure.persistence.SagaInstanceRepository;
import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Porta de entrada de uma transferência: aplica a idempotência (Idempotency-Key), faz a pré-checagem
 * síncrona de saldo e abre a saga publicando {@code TransferRequested}. A condução dos passos
 * seguintes é do {@link SagaOrchestratorService}.
 */
@Service
public class TransferInitiationService {

    private final SagaInstanceRepository sagaInstanceRepository;
    private final AccountServiceClient accountServiceClient;
    private final SagaOutboxPublisher outboxPublisher;
    private final TransactionTemplate transactionTemplate;

    public TransferInitiationService(SagaInstanceRepository sagaInstanceRepository,
                                      AccountServiceClient accountServiceClient,
                                      SagaOutboxPublisher outboxPublisher,
                                      TransactionTemplate transactionTemplate) {
        this.sagaInstanceRepository = sagaInstanceRepository;
        this.accountServiceClient = accountServiceClient;
        this.outboxPublisher = outboxPublisher;
        this.transactionTemplate = transactionTemplate;
    }

    public UUID iniciarTransferencia(UUID accountOrigemId, UUID accountDestinoId, BigDecimal valor,
                                      String idempotencyKey) {
        String chave = idempotencyKey == null || idempotencyKey.isBlank() ? null : idempotencyKey;
        Optional<UUID> existente = buscarPorChave(accountOrigemId, accountDestinoId, valor, chave);
        if (existente.isPresent()) {
            return existente.get();
        }

        validarSaldoPrevio(accountOrigemId, valor);

        SagaInstance saga = SagaInstance.iniciar(UUID.randomUUID(), accountOrigemId, accountDestinoId, valor, chave);
        try {
            transactionTemplate.executeWithoutResult(status -> {
                sagaInstanceRepository.saveAndFlush(saga);
                outboxPublisher.transferenciaSolicitada(saga);
            });
            return saga.getId();
        } catch (DataIntegrityViolationException ex) {
            // Corrida entre dois pedidos com a mesma chave: devolve a saga que venceu. A busca precisa ficar fora da
            // transação acima, que o Postgres aborta na violação do índice único.
            return buscarPorChave(accountOrigemId, accountDestinoId, valor, chave).orElseThrow(() -> ex);
        }
    }

    /**
     * A chave vale por conta de origem: cada cliente escolhe as suas, e elas podem coincidir. Repetida com outro valor ou
     * destino é um erro do cliente: devolver a transferência antiga o faria crer que a nova foi feita.
     */
    private Optional<UUID> buscarPorChave(UUID accountOrigemId, UUID accountDestinoId, BigDecimal valor, String chave) {
        if (chave == null) {
            return Optional.empty();
        }
        return sagaInstanceRepository.findByAccountOrigemIdAndIdempotencyKey(accountOrigemId, chave)
                .map(saga -> {
                    if (!saga.ehDoMesmoPedido(accountDestinoId, valor)) {
                        throw new IdempotencyKeyReusedException();
                    }
                    return saga.getId();
                });
    }

    /*
     * Best-effort: evita abrir uma saga para um saldo obviamente insuficiente. Se o account-service estiver
     * indisponível a checagem é pulada; a validação definitiva é a reserva assíncrona da saga.
     */
    private void validarSaldoPrevio(UUID accountOrigemId, BigDecimal valor) {
        Optional<BalanceResponse> saldo = accountServiceClient.consultarSaldo(accountOrigemId);
        if (saldo.isPresent() && saldo.get().balance().compareTo(valor) < 0) {
            throw new InsufficientBalanceException(accountOrigemId, valor, saldo.get().balance());
        }
    }
}
