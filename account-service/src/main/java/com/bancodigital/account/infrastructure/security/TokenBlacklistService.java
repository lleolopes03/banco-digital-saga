package com.bancodigital.account.infrastructure.security;

import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

/*
 * Blacklist de logout: guarda o JTI (não o token inteiro) com TTL igual ao tempo de validade
 * restante do token, para que a entrada suma do Redis sozinha assim que o token expiraria de
 * qualquer forma — sem isso a blacklist cresceria para sempre. O valor gravado é irrelevante
 * (só a existência da chave importa), então usamos uma string vazia.
 */
@Service
public class TokenBlacklistService {

    private static final Logger log = LoggerFactory.getLogger(TokenBlacklistService.class);
    private static final String BLACKLIST_KEY_PREFIX = "jwt:blacklist:";

    private final StringRedisTemplate redisTemplate;

    public TokenBlacklistService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    public void blacklist(String jti, Duration ttlRestante) {
        if (ttlRestante.isNegative() || ttlRestante.isZero()) {
            // Token já expirado: não há necessidade de blacklist, a expiração natural já cobre.
            return;
        }
        redisTemplate.opsForValue().set(BLACKLIST_KEY_PREFIX + jti, "", ttlRestante);
    }

    /**
     * Com o Redis fora do ar o token é aceito: recusar derrubaria a API inteira junto com ele. O custo é limitado: um
     * token que já fez logout volta a valer só durante a queda, e no máximo até expirar (15 min por padrão).
     */
    public boolean estaNaBlacklist(String jti) {
        try {
            return Boolean.TRUE.equals(redisTemplate.hasKey(BLACKLIST_KEY_PREFIX + jti));
        } catch (DataAccessException ex) {
            log.warn("Redis indisponível, token aceito sem checar o logout: {}", ex.getMessage());
            return false;
        }
    }
}
