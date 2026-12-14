package com.bancodigital.account.infrastructure.cache;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;

/** Regressão: uma falha do Redis ao invalidar, já depois do commit, fazia o Kafka reentregar e creditar em dobro. */
class RedisBalanceCacheTest {

    private final StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
    private final RedisBalanceCache cache = new RedisBalanceCache(redisTemplate);

    @Test
    void naoDeveLancarComORedisForaDoAr() {
        when(redisTemplate.opsForValue()).thenThrow(new RedisConnectionFailureException("fora do ar"));
        when(redisTemplate.delete(anyString())).thenThrow(new RedisConnectionFailureException("fora do ar"));

        assertThat(cache.buscar(UUID.randomUUID())).isEmpty();
        assertThatCode(() -> cache.guardar(UUID.randomUUID(), BigDecimal.TEN)).doesNotThrowAnyException();
        assertThatCode(() -> cache.invalidar(UUID.randomUUID())).doesNotThrowAnyException();
    }
}
