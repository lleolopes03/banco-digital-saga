package com.bancodigital.account.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.bancodigital.account.domain.Account;
import com.bancodigital.account.domain.AccountNotFoundException;
import com.bancodigital.account.domain.OutboxEvent;
import com.bancodigital.account.domain.TransactionLogEntry;
import com.bancodigital.account.domain.TransactionType;
import com.bancodigital.account.domain.TransferOperation;
import com.bancodigital.account.domain.event.CreditRequested;
import com.bancodigital.account.domain.event.DebitConfirmationRequested;
import com.bancodigital.account.domain.event.ReleaseReservedAmount;
import com.bancodigital.account.domain.event.ReverseDebitRequested;
import com.bancodigital.account.domain.event.TransferRequested;
import com.bancodigital.account.infrastructure.observability.SagaObservability;
import com.bancodigital.account.infrastructure.persistence.AccountRepository;
import com.bancodigital.account.infrastructure.persistence.OutboxEventRepository;
import com.bancodigital.account.infrastructure.persistence.TransactionLogRepository;
import com.bancodigital.account.infrastructure.persistence.TransferOperationRepository;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@ExtendWith(MockitoExtension.class)
class AccountSagaServiceTest {

    @Mock
    private AccountRepository accountRepository;

    @Mock
    private TransactionLogRepository transactionLogRepository;

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private TransferOperationRepository transferOperationRepository;

    @Mock
    private BalanceCache balanceCache;

    @Mock
    private SagaObservability sagaObservability;

    private AccountSagaService accountService;

    @BeforeEach
    void montarServico() {
        // Repositório em memória: os testes encadeiam passos da mesma transferência.
        Map<UUID, TransferOperation> operacoes = new HashMap<>();
        lenient().when(transferOperationRepository.save(any())).thenAnswer(invocation -> {
            TransferOperation operacao = invocation.getArgument(0);
            operacoes.put(operacao.getTransferId(), operacao);
            return operacao;
        });
        lenient().when(transferOperationRepository.findById(any()))
                .thenAnswer(invocation -> Optional.ofNullable(operacoes.get(invocation.<UUID>getArgument(0))));
        lenient().when(transferOperationRepository.existsById(any()))
                .thenAnswer(invocation -> operacoes.containsKey(invocation.<UUID>getArgument(0)));
        OutboxEventWriter outboxEventWriter = new OutboxEventWriter(outboxEventRepository, sagaObservability);
        accountService = new AccountSagaService(accountRepository, transferOperationRepository,
                transactionLogRepository, outboxEventWriter, balanceCache);
    }

    private void registrarReservada(UUID transferId) {
        transferOperationRepository.save(TransferOperation.reservada(transferId));
    }

    private void registrarDebitada(UUID transferId) {
        TransferOperation operacao = TransferOperation.reservada(transferId);
        operacao.debitar();
        transferOperationRepository.save(operacao);
    }

    @Test
    void deveReservarSaldoEPublicarTransferReservedQuandoHaSaldoSuficiente() {
        Account account = Account.abrir("Ana Lima", "11122233344");
        account.depositar(new BigDecimal("1000.00"));
        when(accountRepository.findById(account.getId())).thenReturn(Optional.of(account));
        when(accountRepository.saveAndFlush(any(Account.class))).thenAnswer(invocation -> invocation.getArgument(0));

        UUID transferId = UUID.randomUUID();
        TransferRequested event = new TransferRequested(transferId, account.getId(), UUID.randomUUID(),
                new BigDecimal("300.00"), Instant.now());

        accountService.reservarSaldo(event);

        assertThat(account.getBalance()).isEqualByComparingTo("700.00");
        assertThat(account.getReservedBalance()).isEqualByComparingTo("300.00");

        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(captor.capture());
        OutboxEvent outboxEvent = captor.getValue();
        assertThat(outboxEvent.getAggregateType()).isEqualTo("Transfer");
        assertThat(outboxEvent.getAggregateId()).isEqualTo(transferId);
        assertThat(outboxEvent.getEventType()).isEqualTo("TransferReserved");
    }

    @Test
    void deveRejeitarReservaEPublicarTransferReservationFailedQuandoSaldoInsuficiente() {
        Account account = Account.abrir("Ana Lima", "11122233344");
        when(accountRepository.findById(account.getId())).thenReturn(Optional.of(account));

        UUID transferId = UUID.randomUUID();
        TransferRequested event = new TransferRequested(transferId, account.getId(), UUID.randomUUID(),
                new BigDecimal("300.00"), Instant.now());

        accountService.reservarSaldo(event);

        assertThat(account.getBalance()).isEqualByComparingTo(BigDecimal.ZERO);
        assertThat(account.getReservedBalance()).isEqualByComparingTo(BigDecimal.ZERO);

        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(captor.capture());
        assertThat(captor.getValue().getEventType()).isEqualTo("TransferReservationFailed");
    }

    @Test
    void deveConfirmarDebitoEGravarTransactionLogEntryTransferOut() {
        Account account = Account.abrir("Ana Lima", "11122233344");
        account.depositar(new BigDecimal("1000.00"));
        account.reservar(new BigDecimal("300.00"));
        when(accountRepository.findById(account.getId())).thenReturn(Optional.of(account));
        when(accountRepository.saveAndFlush(any(Account.class))).thenAnswer(invocation -> invocation.getArgument(0));

        UUID transferId = UUID.randomUUID();
        registrarReservada(transferId);
        DebitConfirmationRequested event = new DebitConfirmationRequested(transferId, account.getId(),
                new BigDecimal("300.00"), Instant.now());

        accountService.confirmarDebito(event);

        assertThat(account.getReservedBalance()).isEqualByComparingTo(BigDecimal.ZERO);
        assertThat(account.getBalance()).isEqualByComparingTo("700.00");

        ArgumentCaptor<TransactionLogEntry> logCaptor = ArgumentCaptor.forClass(TransactionLogEntry.class);
        verify(transactionLogRepository).save(logCaptor.capture());
        assertThat(logCaptor.getValue().getType()).isEqualTo(TransactionType.TRANSFER_OUT);
        assertThat(logCaptor.getValue().getRelatedTransactionId()).isEqualTo(transferId);
        assertThat(logCaptor.getValue().getAmount()).isEqualByComparingTo("300.00");

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue().getEventType()).isEqualTo("DebitConfirmed");
        assertThat(outboxCaptor.getValue().getAggregateId()).isEqualTo(transferId);
    }

    @Test
    void deveCreditarContaDestinoEGravarTransactionLogEntryTransferIn() {
        Account account = Account.abrir("Carlos Souza", "99988877766");
        when(accountRepository.findById(account.getId())).thenReturn(Optional.of(account));
        when(accountRepository.saveAndFlush(any(Account.class))).thenAnswer(invocation -> invocation.getArgument(0));

        UUID transferId = UUID.randomUUID();
        registrarDebitada(transferId);
        CreditRequested event = new CreditRequested(transferId, account.getId(), new BigDecimal("300.00"), Instant.now());

        accountService.creditarPorTransferencia(event);

        assertThat(account.getBalance()).isEqualByComparingTo("300.00");

        ArgumentCaptor<TransactionLogEntry> logCaptor = ArgumentCaptor.forClass(TransactionLogEntry.class);
        verify(transactionLogRepository).save(logCaptor.capture());
        assertThat(logCaptor.getValue().getType()).isEqualTo(TransactionType.TRANSFER_IN);
        assertThat(logCaptor.getValue().getRelatedTransactionId()).isEqualTo(transferId);

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue().getEventType()).isEqualTo("CreditConfirmed");
        assertThat(outboxCaptor.getValue().getAggregateId()).isEqualTo(transferId);
    }

    @Test
    void devePublicarCreditFailedEmVezDeCreditarQuandoContaDestinoEstaBloqueada() {
        Account account = Account.abrir("Carlos Souza", "99988877766");
        account.bloquear();
        when(accountRepository.findById(account.getId())).thenReturn(Optional.of(account));

        UUID transferId = UUID.randomUUID();
        registrarDebitada(transferId);
        CreditRequested event = new CreditRequested(transferId, account.getId(), new BigDecimal("300.00"), Instant.now());

        accountService.creditarPorTransferencia(event);

        assertThat(account.getBalance()).isEqualByComparingTo(BigDecimal.ZERO);
        verify(accountRepository, never()).saveAndFlush(any());
        verify(transactionLogRepository, never()).save(any());

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue().getEventType()).isEqualTo("CreditFailed");
        assertThat(outboxCaptor.getValue().getAggregateId()).isEqualTo(transferId);
    }

    @Test
    void deveLiberarReservaDevolvendoValorParaBalanceEGravarReversalNoExtrato() {
        Account account = Account.abrir("Ana Lima", "11122233344");
        account.depositar(new BigDecimal("1000.00"));
        account.reservar(new BigDecimal("300.00"));
        when(accountRepository.findById(account.getId())).thenReturn(Optional.of(account));
        when(accountRepository.saveAndFlush(any(Account.class))).thenAnswer(invocation -> invocation.getArgument(0));

        UUID transferId = UUID.randomUUID();
        registrarReservada(transferId);
        ReleaseReservedAmount event = new ReleaseReservedAmount(transferId, account.getId(),
                new BigDecimal("300.00"), Instant.now());

        accountService.liberarReserva(event);

        assertThat(account.getBalance()).isEqualByComparingTo("1000.00");
        assertThat(account.getReservedBalance()).isEqualByComparingTo(BigDecimal.ZERO);

        ArgumentCaptor<TransactionLogEntry> logCaptor = ArgumentCaptor.forClass(TransactionLogEntry.class);
        verify(transactionLogRepository).save(logCaptor.capture());
        assertThat(logCaptor.getValue().getType()).isEqualTo(TransactionType.REVERSAL);
        assertThat(logCaptor.getValue().getRelatedTransactionId()).isEqualTo(transferId);
        assertThat(logCaptor.getValue().getAmount()).isEqualByComparingTo("300.00");

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue().getEventType()).isEqualTo("ReservationReleased");
        assertThat(outboxCaptor.getValue().getAggregateId()).isEqualTo(transferId);
    }

    @Test
    void deveReverterDebitoCreditandoDeVoltaEGravarReversalNoExtrato() {
        Account account = Account.abrir("Ana Lima", "11122233344");
        account.depositar(new BigDecimal("700.00"));
        when(accountRepository.findById(account.getId())).thenReturn(Optional.of(account));
        when(accountRepository.saveAndFlush(any(Account.class))).thenAnswer(invocation -> invocation.getArgument(0));

        UUID transferId = UUID.randomUUID();
        registrarDebitada(transferId);
        ReverseDebitRequested event = new ReverseDebitRequested(transferId, account.getId(),
                new BigDecimal("300.00"), Instant.now());

        accountService.reverterDebito(event);

        assertThat(account.getBalance()).isEqualByComparingTo("1000.00");

        ArgumentCaptor<TransactionLogEntry> logCaptor = ArgumentCaptor.forClass(TransactionLogEntry.class);
        verify(transactionLogRepository).save(logCaptor.capture());
        assertThat(logCaptor.getValue().getType()).isEqualTo(TransactionType.REVERSAL);
        assertThat(logCaptor.getValue().getRelatedTransactionId()).isEqualTo(transferId);
        assertThat(logCaptor.getValue().getAmount()).isEqualByComparingTo("300.00");

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue().getEventType()).isEqualTo("DebitReversed");
        assertThat(outboxCaptor.getValue().getAggregateId()).isEqualTo(transferId);
    }

    @Test
    void deveInvalidarOCacheDeSaldoDaContaAfetadaDepoisDoPasso() {
        Account account = Account.abrir("Ana Lima", "11122233344");
        account.depositar(new BigDecimal("1000.00"));
        when(accountRepository.findById(account.getId())).thenReturn(Optional.of(account));
        when(accountRepository.saveAndFlush(any(Account.class))).thenAnswer(invocation -> invocation.getArgument(0));

        accountService.reservarSaldo(new TransferRequested(UUID.randomUUID(), account.getId(), UUID.randomUUID(),
                new BigDecimal("300.00"), Instant.now()));

        verify(balanceCache).invalidar(account.getId());
    }

    @Test
    void naoDeveInvalidarOCacheSeOPassoFalhar() {
        UUID accountId = UUID.randomUUID();
        when(accountRepository.findById(accountId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> accountService.reservarSaldo(new TransferRequested(
                UUID.randomUUID(), accountId, UUID.randomUUID(), new BigDecimal("300.00"), Instant.now())))
                .isInstanceOf(AccountNotFoundException.class);

        verify(balanceCache, never()).invalidar(any());
    }

    private static final BigDecimal VALOR = new BigDecimal("100.00");

    private Account contaPersistida(String saldo) {
        Account account = Account.abrir("Ana Lima", "11122233344");
        account.depositar(new BigDecimal(saldo));
        lenient().when(accountRepository.findById(account.getId())).thenReturn(Optional.of(account));
        lenient().when(accountRepository.saveAndFlush(account)).thenReturn(account);
        return account;
    }

    private void reservar(UUID transferId, Account origem) {
        accountService.reservarSaldo(
                new TransferRequested(transferId, origem.getId(), UUID.randomUUID(), VALOR, Instant.now()));
    }

    private void debitar(UUID transferId, Account origem) {
        accountService.confirmarDebito(
                new DebitConfirmationRequested(transferId, origem.getId(), VALOR, Instant.now()));
    }

    private void creditar(UUID transferId, Account destino) {
        accountService.creditarPorTransferencia(new CreditRequested(transferId, destino.getId(), VALOR, Instant.now()));
    }

    private void liberar(UUID transferId, Account origem) {
        accountService.liberarReserva(new ReleaseReservedAmount(transferId, origem.getId(), VALOR, Instant.now()));
    }

    private void reverter(UUID transferId, Account origem) {
        accountService.reverterDebito(new ReverseDebitRequested(transferId, origem.getId(), VALOR, Instant.now()));
    }

    private List<String> eventosPublicados() {
        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository, atLeast(0)).save(captor.capture());
        return captor.getAllValues().stream().map(OutboxEvent::getEventType).toList();
    }

    @Test
    void deveEstornarUmaUnicaVezQuandoOComandoSeRepete() {
        Account origem = contaPersistida("100.00");
        UUID transferId = UUID.randomUUID();
        reservar(transferId, origem);
        debitar(transferId, origem);

        for (int i = 0; i < 3; i++) {
            reverter(transferId, origem);
        }

        assertThat(origem.getBalance()).isEqualByComparingTo("100.00");
        // Toda repetição é respondida: o orquestrador pode ter perdido a primeira confirmação.
        assertThat(eventosPublicados()).containsExactly("TransferReserved", "DebitConfirmed", "DebitReversed",
                "ReservationReleased", "ReservationReleased");
    }

    @Test
    void naoDeveEstornarQuandoODestinatarioJaRecebeu() {
        Account origem = contaPersistida("100.00");
        Account destino = contaPersistida("1.00");
        UUID transferId = UUID.randomUUID();
        reservar(transferId, origem);
        debitar(transferId, origem);
        creditar(transferId, destino);

        reverter(transferId, origem);

        assertThat(origem.getBalance()).isEqualByComparingTo("0.00");
        assertThat(destino.getBalance()).isEqualByComparingTo("101.00");
        assertThat(eventosPublicados()).last().isEqualTo("CreditConfirmed");
    }

    @Test
    void naoDeveCreditarDepoisDoEstornoNemDuasVezes() {
        Account origem = contaPersistida("200.00");
        Account destino = contaPersistida("1.00");
        UUID estornada = UUID.randomUUID();
        reservar(estornada, origem);
        debitar(estornada, origem);
        reverter(estornada, origem);
        creditar(estornada, destino);
        assertThat(destino.getBalance()).isEqualByComparingTo("1.00");
        assertThat(origem.getBalance()).isEqualByComparingTo("200.00");

        UUID normal = UUID.randomUUID();
        reservar(normal, origem);
        debitar(normal, origem);
        creditar(normal, destino);
        creditar(normal, destino);
        assertThat(destino.getBalance()).isEqualByComparingTo("101.00");
    }

    @Test
    void naoDeveReservarQuandoOCancelamentoChegouAntesDoPedido() {
        Account origem = contaPersistida("100.00");
        UUID transferId = UUID.randomUUID();

        liberar(transferId, origem);
        reservar(transferId, origem);

        assertThat(origem.getBalance()).isEqualByComparingTo("100.00");
        assertThat(origem.getReservedBalance()).isEqualByComparingTo("0.00");
        assertThat(eventosPublicados()).containsExactly("ReservationReleased");
        verify(transactionLogRepository, never()).save(any());
    }

    /** O débito venceu a corrida com a liberação: sem olhar a situação, ela sairia da reserva da OUTRA. */
    @Test
    void naoDeveUsarAReservaDeOutraTransferenciaAoDesfazerUmDebitoJaConfirmado() {
        Account origem = contaPersistida("200.00");
        UUID desfeita = UUID.randomUUID();
        reservar(desfeita, origem);
        reservar(UUID.randomUUID(), origem);
        debitar(desfeita, origem);

        liberar(desfeita, origem);

        assertThat(origem.getBalance()).isEqualByComparingTo("100.00");
        assertThat(origem.getReservedBalance()).isEqualByComparingTo("100.00");
        assertThat(eventosPublicados()).last().isEqualTo("DebitReversed");
    }

    @Test
    void naoDeveDebitarSemReservaRegistrada() {
        Account origem = contaPersistida("100.00");

        assertThatThrownBy(() -> debitar(UUID.randomUUID(), origem)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void deveInvalidarOCacheSomenteDepoisDoCommit() {
        Account origem = contaPersistida("100.00");
        TransactionSynchronizationManager.initSynchronization();
        try {
            reservar(UUID.randomUUID(), origem);
            verify(balanceCache, never()).invalidar(any());

            TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);
            verify(balanceCache).invalidar(origem.getId());
        } finally {
            TransactionSynchronizationManager.clearSynchronization();
        }
    }

    @Test
    void deveRecusarReservaDeContaBloqueadaSemMexerNoSaldo() {
        Account origem = contaPersistida("100.00");
        origem.bloquear();

        reservar(UUID.randomUUID(), origem);

        assertThat(origem.getBalance()).isEqualByComparingTo("100.00");
        assertThat(origem.getReservedBalance()).isEqualByComparingTo("0.00");
        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(captor.capture());
        assertThat(captor.getValue().getEventType()).isEqualTo("TransferReservationFailed");
        assertThat(captor.getValue().getPayload()).contains("CONTA_ORIGEM_BLOCKED");
    }

    /** Bloquear a conta impede transferências novas, mas não pode prender o dinheiro de uma que já estava em voo. */
    @Test
    void deveDevolverAReservaMesmoSeAContaFoiBloqueadaDepois() {
        Account origem = contaPersistida("100.00");
        UUID transferId = UUID.randomUUID();
        reservar(transferId, origem);
        origem.bloquear();

        liberar(transferId, origem);

        assertThat(origem.getBalance()).isEqualByComparingTo("100.00");
    }
}
