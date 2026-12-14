package com.bancodigital.notification.infrastructure.idempotency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.bancodigital.notification.infrastructure.persistence.ProcessedEventRepository;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;

class IdempotentEventHandlerTest {

    private final StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
    private final ProcessedEventRepository processedEventRepository = mock(ProcessedEventRepository.class);
    private final IdempotentEventHandler handler =
            new IdempotentEventHandler(redisTemplate, processedEventRepository, "notification-service");
    private final UUID eventId = UUID.randomUUID();
    private final AtomicInteger execucoes = new AtomicInteger();

    @Test
    void naoDeveProcessarEventoJaRegistradoNoMongo() {
        redisForaDoAr();
        when(processedEventRepository.existsById(eventId)).thenReturn(true);

        handler.processarSeNovo(eventId, "TesteEvento", execucoes::incrementAndGet);

        assertThat(execucoes.get()).isZero();
    }

    @Test
    void deveProcessarERegistrarMesmoComORedisForaDoAr() {
        redisForaDoAr();

        handler.processarSeNovo(eventId, "TesteEvento", execucoes::incrementAndGet);

        assertThat(execucoes.get()).isEqualTo(1);
        verify(processedEventRepository).save(any());
    }

    @Test
    void naoDeveRegistrarSeProcessamentoFalhar() {
        assertThatThrownBy(() -> handler.processarSeNovo(eventId, "TesteEvento", () -> {
            throw new IllegalStateException("falha simulada");
        })).isInstanceOf(IllegalStateException.class);

        verify(processedEventRepository, never()).save(any());
        verify(redisTemplate, never()).opsForValue();
    }

    private void redisForaDoAr() {
        when(redisTemplate.hasKey(any())).thenThrow(new RedisConnectionFailureException("fora do ar"));
        when(redisTemplate.opsForValue()).thenThrow(new RedisConnectionFailureException("fora do ar"));
    }
}
