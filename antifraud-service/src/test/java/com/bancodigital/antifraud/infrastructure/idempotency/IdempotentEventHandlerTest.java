package com.bancodigital.antifraud.infrastructure.idempotency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.bancodigital.antifraud.infrastructure.persistence.ProcessedEventRepository;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

@ExtendWith(MockitoExtension.class)
class IdempotentEventHandlerTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOperations;

    @Mock
    private ProcessedEventRepository processedEventRepository;

    @Mock
    private PlatformTransactionManager transactionManager;

    private final UUID eventId = UUID.randomUUID();
    private final String chave = "idempotency:antifraud-service:" + eventId;
    private final AtomicInteger execucoes = new AtomicInteger();

    private IdempotentEventHandler handler;

    @BeforeEach
    void setUp() {
        lenient().when(transactionManager.getTransaction(any())).thenReturn(new SimpleTransactionStatus());
        lenient().when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        handler = new IdempotentEventHandler(redisTemplate, processedEventRepository,
                new TransactionTemplate(transactionManager), "antifraud-service");
    }

    @Test
    void deveRegistrarOEventoNaTransacaoDoProcessamentoESoDepoisMarcarNoRedis() {
        when(processedEventRepository.registrarSeNovo(eq(eventId), any())).thenReturn(1);

        handler.processarSeNovo(eventId, "TesteEvento", execucoes::incrementAndGet);

        assertThat(execucoes.get()).isEqualTo(1);
        // Marcar antes do commit perderia o evento se o serviço caísse no meio.
        InOrder ordem = inOrder(transactionManager, processedEventRepository, valueOperations);
        ordem.verify(transactionManager).getTransaction(any());
        ordem.verify(processedEventRepository).registrarSeNovo(eq(eventId), any());
        ordem.verify(transactionManager).commit(any());
        ordem.verify(valueOperations).set(eq(chave), any(), any(Duration.class));
    }

    @Test
    void naoDeveProcessarQuandoEventoJaMarcadoNoRedis() {
        when(redisTemplate.hasKey(chave)).thenReturn(true);

        handler.processarSeNovo(eventId, "TesteEvento", execucoes::incrementAndGet);

        assertThat(execucoes.get()).isZero();
        verify(processedEventRepository, never()).registrarSeNovo(any(), any());
    }

    @Test
    void naoDeveProcessarQuandoJaRegistradoNoPostgresComRedisLimpo() {
        when(processedEventRepository.registrarSeNovo(eq(eventId), any())).thenReturn(0);

        handler.processarSeNovo(eventId, "TesteEvento", execucoes::incrementAndGet);

        assertThat(execucoes.get()).isZero();
    }

    @Test
    void deveDesfazerORegistroENaoMarcarNoRedisSeProcessamentoFalhar() {
        when(processedEventRepository.registrarSeNovo(eq(eventId), any())).thenReturn(1);

        assertThatThrownBy(() -> handler.processarSeNovo(eventId, "TesteEvento", () -> {
            throw new IllegalStateException("falha simulada");
        })).isInstanceOf(IllegalStateException.class);

        verify(transactionManager).rollback(any());
        verify(valueOperations, never()).set(any(), any(), any(Duration.class));
    }

    @Test
    void deveProcessarUmaVezMesmoComORedisForaDoAr() {
        when(redisTemplate.hasKey(chave)).thenThrow(new RedisConnectionFailureException("fora do ar"));
        when(redisTemplate.opsForValue()).thenThrow(new RedisConnectionFailureException("fora do ar"));
        when(processedEventRepository.registrarSeNovo(eq(eventId), any())).thenReturn(1, 0);

        handler.processarSeNovo(eventId, "TesteEvento", execucoes::incrementAndGet);
        handler.processarSeNovo(eventId, "TesteEvento", execucoes::incrementAndGet);

        assertThat(execucoes.get()).isEqualTo(1);
    }
}
