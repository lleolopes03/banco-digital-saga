package com.bancodigital.account.infrastructure.cache;

import com.bancodigital.account.application.BalanceCache;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/**
 * Cache-aside de saldo em Redis. Nenhuma operação lança: com o Redis fora do ar a leitura cai no Postgres, e uma
 * invalidação perdida (que roda depois do commit, quando o saldo já mudou) custa no máximo um TTL de defasagem.
 */
@Component
class RedisBalanceCache implements BalanceCache {

    private static final String KEY_PREFIX = "balance:";
    private static final Logger log = LoggerFactory.getLogger(RedisBalanceCache.class);
    // TTL curto de propósito: saldo é dinheiro, então prioriza consistência razoável (no máximo
    // 30s de defasagem) sobre o máximo de performance/hit-rate possível do cache.
    private static final Duration TTL = Duration.ofSeconds(30);

    private final StringRedisTemplate redisTemplate;

    RedisBalanceCache(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    @Override
    public Optional<BigDecimal> buscar(UUID accountId) {
        try {
            return Optional.ofNullable(redisTemplate.opsForValue().get(chave(accountId))).map(BigDecimal::new);
        } catch (DataAccessException ex) {
            registrarFalha("ler", accountId, ex);
            return Optional.empty();
        }
    }

    @Override
    public void guardar(UUID accountId, BigDecimal saldo) {
        try {
            redisTemplate.opsForValue().set(chave(accountId), saldo.toPlainString(), TTL);
        } catch (DataAccessException ex) {
            registrarFalha("gravar", accountId, ex);
        }
    }

    @Override
    public void invalidar(UUID accountId) {
        try {
            redisTemplate.delete(chave(accountId));
        } catch (DataAccessException ex) {
            registrarFalha("invalidar", accountId, ex);
        }
    }

    private static void registrarFalha(String operacao, UUID accountId, DataAccessException ex) {
        log.warn("Falha ao {} o cache de saldo da conta {}: {}", operacao, accountId, ex.getMessage());
    }

    private static String chave(UUID accountId) {
        return KEY_PREFIX + accountId;
    }
}
