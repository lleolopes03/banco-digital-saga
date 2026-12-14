package com.bancodigital.account.application;

import com.bancodigital.account.domain.Account;
import com.bancodigital.account.domain.AccountNotFoundException;
import com.bancodigital.account.domain.AccountStatus;
import com.bancodigital.account.domain.TransactionLogEntry;
import com.bancodigital.account.domain.TransferOperation;
import com.bancodigital.account.domain.TransferOperationStatus;
import com.bancodigital.account.domain.event.CreditConfirmed;
import com.bancodigital.account.domain.event.CreditFailed;
import com.bancodigital.account.domain.event.CreditRequested;
import com.bancodigital.account.domain.event.DebitConfirmationRequested;
import com.bancodigital.account.domain.event.DebitConfirmed;
import com.bancodigital.account.domain.event.DebitReversed;
import com.bancodigital.account.domain.event.ReleaseReservedAmount;
import com.bancodigital.account.domain.event.ReservationReleased;
import com.bancodigital.account.domain.event.ReverseDebitRequested;
import com.bancodigital.account.domain.event.TransferRequested;
import com.bancodigital.account.domain.event.TransferReservationFailed;
import com.bancodigital.account.domain.event.TransferReserved;
import com.bancodigital.account.infrastructure.persistence.AccountRepository;
import com.bancodigital.account.infrastructure.persistence.TransactionLogRepository;
import com.bancodigital.account.infrastructure.persistence.TransferOperationRepository;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Os passos da saga do lado das contas: reservar, debitar, creditar e desfazer. Cada passo altera a conta e a
 * {@link TransferOperation}, registra o extrato (quando há) e grava o evento de resposta no Outbox, tudo na mesma
 * transação.
 *
 * Um comando que chega repetido, ou depois de a transferência já ter sido cancelada, é ignorado: quem decide é a
 * situação gravada na {@link TransferOperation}, não a ordem de chegada. Roda dentro da transação aberta pelo
 * IdempotentEventHandler, que também faz o retry de conflito de lock otimista ({@link RetryOnOptimisticLock}).
 */
@Service
@Transactional
public class AccountSagaService {

    private static final Logger log = LoggerFactory.getLogger(AccountSagaService.class);
    private static final String SALDO_INSUFICIENTE = "SALDO_INSUFICIENTE";

    private final AccountRepository accountRepository;
    private final TransferOperationRepository transferOperationRepository;
    private final TransactionLogRepository transactionLogRepository;
    private final OutboxEventWriter outboxEventWriter;
    private final BalanceCache balanceCache;

    public AccountSagaService(AccountRepository accountRepository,
                               TransferOperationRepository transferOperationRepository,
                               TransactionLogRepository transactionLogRepository, OutboxEventWriter outboxEventWriter,
                               BalanceCache balanceCache) {
        this.accountRepository = accountRepository;
        this.transferOperationRepository = transferOperationRepository;
        this.transactionLogRepository = transactionLogRepository;
        this.outboxEventWriter = outboxEventWriter;
        this.balanceCache = balanceCache;
    }

    /**
     * Primeiro passo da saga. Conta bloqueada/fechada e saldo insuficiente são recusas de negócio
     * (TransferReservationFailed), não exceções.
     */
    public void reservarSaldo(TransferRequested event) {
        UUID transferId = event.transferId();
        if (transferOperationRepository.existsById(transferId)) {
            // Pedido repetido, ou atrasado em relação ao cancelamento por timeout: reservar agora prenderia o saldo.
            log.info("Reserva ignorada: a transferência {} já foi tratada ou cancelada", transferId);
            return;
        }

        Account account = buscarConta(event.accountOrigemId());
        if (account.getStatus() != AccountStatus.ACTIVE) {
            recusarReserva(transferId, "CONTA_ORIGEM_" + account.getStatus());
            return;
        }
        if (!account.reservar(event.valor())) {
            recusarReserva(transferId, SALDO_INSUFICIENTE);
            return;
        }

        salvarConta(account);
        transferOperationRepository.save(TransferOperation.reservada(transferId));
        outboxEventWriter.gravarParaTransferencia(transferId, reservaConfirmada(event));
    }

    private void recusarReserva(UUID transferId, String motivo) {
        transferOperationRepository.save(TransferOperation.cancelada(transferId));
        outboxEventWriter.gravarParaTransferencia(transferId,
                new TransferReservationFailed(transferId, motivo, Instant.now()));
    }

    public void confirmarDebito(DebitConfirmationRequested event) {
        TransferOperation operacao = buscarOperacao(event.transferId());
        if (!podeExecutar(operacao, TransferOperationStatus.RESERVED, "Débito")) {
            return;
        }

        Account account = buscarConta(event.accountOrigemId());
        account.confirmarDebito(event.valor());
        Account updated = salvarConta(account);
        operacao.debitar();

        transactionLogRepository.save(TransactionLogEntry.transferenciaEnviada(event.transferId(),
                event.accountOrigemId(), event.valor(), updated.getBalance(), "Transferência enviada"));
        outboxEventWriter.gravarParaTransferencia(event.transferId(),
                new DebitConfirmed(event.transferId(), event.accountOrigemId(), event.valor(), Instant.now()));
    }

    /** Conta destino bloqueada/fechada é uma recusa de negócio (CreditFailed), que dispara a reversão do débito. */
    public void creditarPorTransferencia(CreditRequested event) {
        TransferOperation operacao = buscarOperacao(event.transferId());
        if (!podeExecutar(operacao, TransferOperationStatus.DEBITED, "Crédito")) {
            return;
        }

        Account account = buscarConta(event.accountDestinoId());
        if (account.getStatus() != AccountStatus.ACTIVE) {
            outboxEventWriter.gravarParaTransferencia(event.transferId(), creditoRecusado(event, account));
            return;
        }

        account.depositar(event.valor());
        Account updated = salvarConta(account);
        operacao.creditar(event.accountDestinoId());

        transactionLogRepository.save(TransactionLogEntry.transferenciaRecebida(event.transferId(),
                event.accountDestinoId(), event.valor(), updated.getBalance(), "Transferência recebida"));
        outboxEventWriter.gravarParaTransferencia(event.transferId(),
                new CreditConfirmed(event.transferId(), event.accountDestinoId(), event.valor(), Instant.now()));
    }

    public void liberarReserva(ReleaseReservedAmount event) {
        desfazer(event.transferId(), event.accountOrigemId(), event.valor());
    }

    public void reverterDebito(ReverseDebitRequested event) {
        desfazer(event.transferId(), event.accountOrigemId(), event.valor());
    }

    /*
     * Os dois comandos de compensação pedem a mesma coisa (devolver à origem o que saiu dela). O que há para desfazer
     * é decidido pela situação real, não pelo comando: num timeout o orquestrador não sabe até onde as contas
     * chegaram. Sempre responde, porque ele repete o comando até receber a confirmação.
     */
    private void desfazer(UUID transferId, UUID contaOrigem, BigDecimal valor) {
        TransferOperation operacao = transferOperationRepository.findById(transferId).orElse(null);
        if (operacao == null) {
            // Nada foi reservado ainda; a marca de cancelada barra o pedido de reserva que chegar atrasado.
            transferOperationRepository.save(TransferOperation.cancelada(transferId));
            responderReservaLiberada(transferId);
            return;
        }

        switch (operacao.getStatus()) {
            case RESERVED -> {
                Account account = buscarConta(contaOrigem);
                account.liberarReserva(valor);
                estornar(operacao, account, valor, "Estorno de reserva: transferência não concluída");
                responderReservaLiberada(transferId);
            }
            case DEBITED -> {
                Account account = buscarConta(contaOrigem);
                account.depositar(valor);
                estornar(operacao, account, valor, "Estorno de débito: crédito ao destinatário falhou");
                outboxEventWriter.gravarParaTransferencia(transferId,
                        new DebitReversed(transferId, contaOrigem, Instant.now()));
            }
            case CANCELLED -> responderReservaLiberada(transferId);
            // O destinatário já recebeu: a transferência aconteceu, e é isso que o orquestrador precisa saber.
            case CREDITED -> outboxEventWriter.gravarParaTransferencia(transferId,
                    new CreditConfirmed(transferId, operacao.getCreditedAccountId(), valor, Instant.now()));
        }
    }

    private void estornar(TransferOperation operacao, Account account, BigDecimal valor, String descricao) {
        Account updated = salvarConta(account);
        operacao.cancelar();
        transactionLogRepository.save(TransactionLogEntry.estorno(operacao.getTransferId(), account.getId(), valor,
                updated.getBalance(), descricao));
    }

    private void responderReservaLiberada(UUID transferId) {
        outboxEventWriter.gravarParaTransferencia(transferId, new ReservationReleased(transferId, Instant.now()));
    }

    private static boolean podeExecutar(TransferOperation operacao, TransferOperationStatus esperado, String passo) {
        if (operacao.getStatus() == esperado) {
            return true;
        }
        log.info("{} ignorado: a transferência {} está em {} (esperado {})", passo, operacao.getTransferId(),
                operacao.getStatus(), esperado);
        return false;
    }

    private Account salvarConta(Account account) {
        Account updated = accountRepository.saveAndFlush(account);
        invalidarCacheDepoisDoCommit(account.getId());
        return updated;
    }

    /** Antes do commit, uma leitura concorrente repopularia o cache com o saldo antigo. */
    private void invalidarCacheDepoisDoCommit(UUID accountId) {
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            balanceCache.invalidar(accountId);
            return;
        }
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                balanceCache.invalidar(accountId);
            }
        });
    }

    private TransferOperation buscarOperacao(UUID transferId) {
        return transferOperationRepository.findById(transferId).orElseThrow(() ->
                new IllegalStateException("Nenhuma reserva registrada para a transferência " + transferId));
    }

    private Account buscarConta(UUID accountId) {
        return accountRepository.findById(accountId).orElseThrow(() -> new AccountNotFoundException(accountId));
    }

    private static TransferReserved reservaConfirmada(TransferRequested event) {
        return new TransferReserved(event.transferId(), event.accountOrigemId(), event.accountDestinoId(),
                event.valor(), Instant.now());
    }

    private static CreditFailed creditoRecusado(CreditRequested event, Account contaDestino) {
        return new CreditFailed(event.transferId(), event.accountDestinoId(),
                "CONTA_DESTINO_" + contaDestino.getStatus(), Instant.now());
    }
}
