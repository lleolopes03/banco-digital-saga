package com.bancodigital.account.infrastructure.security;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;

class LoginAttemptLimiterTest {

    @Test
    void redisForaDoArNaoDeveImpedirOLogin() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        when(redis.opsForValue()).thenThrow(new RedisConnectionFailureException("fora do ar"));
        when(redis.delete(anyString())).thenThrow(new RedisConnectionFailureException("fora do ar"));
        LoginAttemptLimiter limiter = new LoginAttemptLimiter(redis, 5, Duration.ofMinutes(15));

        assertThatCode(() -> {
            limiter.registrarTentativa("maria@exemplo.com", "203.0.113.7");
            limiter.zerar("maria@exemplo.com", "203.0.113.7");
        }).doesNotThrowAnyException();
    }
}
