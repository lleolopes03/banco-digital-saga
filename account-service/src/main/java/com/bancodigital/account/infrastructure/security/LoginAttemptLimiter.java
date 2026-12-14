package com.bancodigital.account.infrastructure.security;

import com.bancodigital.account.domain.TooManyLoginAttemptsException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

/**
 * Freia a adivinhação de senhas: poucas tentativas erradas por e-mail e IP em cada janela; um login certo zera a conta.
 *
 * <ul>
 *   <li>A chave inclui o IP para que um atacante não consiga bloquear o login de outra pessoa só errando a senha dela.</li>
 *   <li>A tentativa é contada antes de conferir a senha: contar só depois deixaria passar uma rajada simultânea.</li>
 *   <li>Vale também para e-mails que não existem; bloquear só os cadastrados revelaria quais são.</li>
 *   <li>Com o Redis fora do ar o login continua funcionando, sem o limite.</li>
 * </ul>
 */
@Service
public class LoginAttemptLimiter {

    private static final Logger log = LoggerFactory.getLogger(LoginAttemptLimiter.class);
    private static final String KEY_PREFIX = "ratelimit:login:";

    private final StringRedisTemplate redisTemplate;
    private final int maxTentativas;
    private final Duration janela;

    public LoginAttemptLimiter(StringRedisTemplate redisTemplate,
                               @Value("${rate-limit.login.max-attempts:5}") int maxTentativas,
                               @Value("${rate-limit.login.window:15m}") Duration janela) {
        this.redisTemplate = redisTemplate;
        this.maxTentativas = maxTentativas;
        this.janela = janela;
    }

    public void registrarTentativa(String email, String ip) {
        Duration espera;
        try {
            espera = contar(chave(email, ip));
        } catch (DataAccessException ex) {
            log.warn("Redis indisponível, login sem limite de tentativas: {}", ex.getMessage());
            return;
        }
        if (!espera.isZero()) {
            log.warn("Limite de tentativas de login excedido a partir do IP {}", ip);
            throw new TooManyLoginAttemptsException(espera);
        }
    }

    public void zerar(String email, String ip) {
        try {
            redisTemplate.delete(chave(email, ip));
        } catch (DataAccessException ex) {
            log.warn("Falha ao zerar as tentativas de login no Redis: {}", ex.getMessage());
        }
    }

    /** Devolve quanto falta para poder tentar de novo, ou zero se a tentativa é permitida. */
    private Duration contar(String chave) {
        Long tentativas = redisTemplate.opsForValue().increment(chave);
        if (tentativas != null && tentativas == 1L) {
            redisTemplate.expire(chave, janela);
        }
        if (tentativas == null || tentativas <= maxTentativas) {
            return Duration.ZERO;
        }
        Long ttl = redisTemplate.getExpire(chave, TimeUnit.SECONDS);
        if (ttl == null || ttl < 0) {
            // Um crash entre o INCR e o EXPIRE deixaria a chave sem validade, e o usuário bloqueado para sempre.
            redisTemplate.expire(chave, janela);
            return janela;
        }
        return Duration.ofSeconds(Math.max(ttl, 1));
    }

    /** Hash: o e-mail vem do cliente, sem limite de tamanho, e não deve ficar legível no Redis. */
    private static String chave(String email, String ip) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest((email + "|" + ip).getBytes(StandardCharsets.UTF_8));
            return KEY_PREFIX + HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException(ex);
        }
    }
}
