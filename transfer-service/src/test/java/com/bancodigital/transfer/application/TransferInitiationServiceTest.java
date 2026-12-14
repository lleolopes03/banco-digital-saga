package com.bancodigital.transfer.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.bancodigital.transfer.domain.IdempotencyKeyReusedException;
import com.bancodigital.transfer.domain.InsufficientBalanceException;
import com.bancodigital.transfer.domain.OutboxEvent;
import com.bancodigital.transfer.domain.SagaInstance;
import com.bancodigital.transfer.domain.SagaStatus;
import com.bancodigital.transfer.infrastructure.client.AccountServiceClient;
import com.bancodigital.transfer.infrastructure.client.BalanceResponse;
import com.bancodigital.transfer.infrastructure.observability.SagaObservability;
import com.bancodigital.transfer.infrastructure.persistence.OutboxEventRepository;
import com.bancodigital.transfer.infrastructure.persistence.SagaInstanceRepository;
import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@ExtendWith(MockitoExtension.class)
class TransferInitiationServiceTest {

    @Mock
    private SagaInstanceRepository sagaInstanceRepository;

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private AccountServiceClient accountServiceClient;

    @Mock
    private SagaObservability sagaObservability;

    private TransferInitiationService initiation;

    @BeforeEach
    void setUp() {
        // accountServiceClient não é stubado explicitamente: Mockito já retorna Optional.empty() por
        // padrão, o que reproduz o comportamento de fallback (pular a pré-checagem de saldo) sem
        // precisar simular o circuito aqui — isso é coberto por TransferServiceCircuitBreakerTest.
        initiation = new TransferInitiationService(sagaInstanceRepository, accountServiceClient,
                new SagaOutboxPublisher(outboxEventRepository, sagaObservability),
                new TransactionTemplate(mock(PlatformTransactionManager.class)));
    }

    @Test
    void deveIniciarTransferenciaCriandoSagaEPublicandoTransferRequested() {
        UUID accountOrigemId = UUID.randomUUID();
        UUID accountDestinoId = UUID.randomUUID();

        UUID transferId = initiation.iniciarTransferencia(accountOrigemId, accountDestinoId,
                new BigDecimal("300.00"), null);

        ArgumentCaptor<SagaInstance> sagaCaptor = ArgumentCaptor.forClass(SagaInstance.class);
        verify(sagaInstanceRepository).saveAndFlush(sagaCaptor.capture());
        assertThat(sagaCaptor.getValue().getId()).isEqualTo(transferId);
        assertThat(sagaCaptor.getValue().getStatus()).isEqualTo(SagaStatus.STARTED);

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue().getEventType()).isEqualTo("TransferRequested");
        assertThat(outboxCaptor.getValue().getAggregateType()).isEqualTo("Transfer");
        assertThat(outboxCaptor.getValue().getAggregateId()).isEqualTo(transferId);
    }

    @Test
    void deveCriarSagaQuandoConsultaDeSaldoIndicaSaldoSuficiente() {
        UUID accountOrigemId = UUID.randomUUID();
        when(accountServiceClient.consultarSaldo(accountOrigemId))
                .thenReturn(Optional.of(new BalanceResponse(accountOrigemId, new BigDecimal("1000.00"))));

        UUID transferId = initiation.iniciarTransferencia(accountOrigemId, UUID.randomUUID(),
                new BigDecimal("300.00"), null);

        verify(sagaInstanceRepository).saveAndFlush(any());
        assertThat(transferId).isNotNull();
    }

    @Test
    void deveRecusarComSaldoInsuficienteSemCriarSagaQuandoConsultaDeSaldoRespondeuComSucesso() {
        UUID accountOrigemId = UUID.randomUUID();
        when(accountServiceClient.consultarSaldo(accountOrigemId))
                .thenReturn(Optional.of(new BalanceResponse(accountOrigemId, new BigDecimal("10.00"))));

        assertThatThrownBy(() -> initiation.iniciarTransferencia(accountOrigemId, UUID.randomUUID(),
                new BigDecimal("300.00"), null))
                .isInstanceOf(InsufficientBalanceException.class);

        verify(sagaInstanceRepository, never()).saveAndFlush(any());
        verify(outboxEventRepository, never()).save(any());
    }

    @Test
    void deveRetornarSagaExistenteEmVezDeCriarNovaQuandoIdempotencyKeyJaFoiUsada() {
        SagaInstance sagaExistente = SagaInstance.iniciar(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                new BigDecimal("300.00"));
        when(sagaInstanceRepository.findByAccountOrigemIdAndIdempotencyKey(sagaExistente.getAccountOrigemId(),
                "chave-123")).thenReturn(Optional.of(sagaExistente));

        UUID transferId = initiation.iniciarTransferencia(sagaExistente.getAccountOrigemId(),
                sagaExistente.getAccountDestinoId(), new BigDecimal("300"), "chave-123");

        assertThat(transferId).isEqualTo(sagaExistente.getId());
        verify(sagaInstanceRepository, never()).saveAndFlush(any());
        verify(outboxEventRepository, never()).save(any());
    }

    @Test
    void deveCriarSagaComIdempotencyKeyQuandoAindaNaoExiste() {
        UUID accountOrigemId = UUID.randomUUID();
        when(sagaInstanceRepository.findByAccountOrigemIdAndIdempotencyKey(accountOrigemId, "chave-nova"))
                .thenReturn(Optional.empty());
        UUID accountDestinoId = UUID.randomUUID();
        UUID transferId = initiation.iniciarTransferencia(accountOrigemId, accountDestinoId,
                new BigDecimal("300.00"), "chave-nova");

        ArgumentCaptor<SagaInstance> sagaCaptor = ArgumentCaptor.forClass(SagaInstance.class);
        verify(sagaInstanceRepository).saveAndFlush(sagaCaptor.capture());
        assertThat(sagaCaptor.getValue().getId()).isEqualTo(transferId);
        assertThat(sagaCaptor.getValue().getIdempotencyKey()).isEqualTo("chave-nova");
        verify(outboxEventRepository).save(any());
    }

    @Test
    void deveRecusarIdempotencyKeyRepetidaComOutroValorOuDestino() {
        SagaInstance existente = SagaInstance.iniciar(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                new BigDecimal("300.00"));
        UUID origem = existente.getAccountOrigemId();
        when(sagaInstanceRepository.findByAccountOrigemIdAndIdempotencyKey(origem, "chave-123"))
                .thenReturn(Optional.of(existente));

        assertThatThrownBy(() -> initiation.iniciarTransferencia(origem, existente.getAccountDestinoId(),
                new BigDecimal("300.01"), "chave-123")).isInstanceOf(IdempotencyKeyReusedException.class);
        assertThatThrownBy(() -> initiation.iniciarTransferencia(origem, UUID.randomUUID(),
                new BigDecimal("300.00"), "chave-123")).isInstanceOf(IdempotencyKeyReusedException.class);

        verify(sagaInstanceRepository, never()).saveAndFlush(any());
    }
}
