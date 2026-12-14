package com.bancodigital.notification.infrastructure.security;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

/*
 * Mesma chave/prefixo do account-service (jwt:blacklist:<jti>) — os serviços apontam para a
 * mesma instância Redis (ver docker-compose.yml), então um logout feito via account-service
 * também bloqueia o token aqui. notification-service só consulta, nunca escreve nesta blacklist
 * (quem escreve é o endpoint de logout, que só existe no account-service).
 */
@Service
public class TokenBlacklistService {

    private static final Logger log = LoggerFactory.getLogger(TokenBlacklistService.class);
    private static final String BLACKLIST_KEY_PREFIX = "jwt:blacklist:";

    private final StringRedisTemplate redisTemplate;

    public TokenBlacklistService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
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
