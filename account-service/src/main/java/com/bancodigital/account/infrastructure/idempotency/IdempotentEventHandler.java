package com.bancodigital.account.infrastructure.idempotency;

import com.bancodigital.account.application.RetryOnOptimisticLock;
import com.bancodigital.account.infrastructure.persistence.ProcessedEventRepository;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Garante que cada evento Kafka tenha efeito uma única vez (a entrega é at-least-once).
 *
 * <ul>
 *   <li>A linha em processed_events é gravada na mesma transação do processamento: ou os dois são confirmados, ou
 *       nenhum. Um crash no meio não perde o evento nem o aplica duas vezes.</li>
 *   <li>O Redis (TTL 24h) só evita a ida ao banco em repetições. A chave é gravada depois do commit, e uma falha do
 *       Redis não impede o processamento.</li>
 *   <li>A chave do Redis inclui o nome do serviço: num tópico com fan-out (ex.: transfer.reserved) o mesmo eventId
 *       chega a mais de um serviço, e cada entrega é legítima.</li>
 * </ul>
 */
@Component
public class IdempotentEventHandler {

    private static final Logger log = LoggerFactory.getLogger(IdempotentEventHandler.class);
    private static final String REDIS_KEY_PREFIX = "idempotency:";
    private static final Duration TTL = Duration.ofHours(24);

    private final StringRedisTemplate redisTemplate;
    private final ProcessedEventRepository processedEventRepository;
    private final TransactionTemplate transactionTemplate;
    private final String nomeServico;

    public IdempotentEventHandler(StringRedisTemplate redisTemplate, ProcessedEventRepository processedEventRepository,
                                   TransactionTemplate transactionTemplate,
                                   @Value("${spring.application.name}") String nomeServico) {
        this.redisTemplate = redisTemplate;
        this.processedEventRepository = processedEventRepository;
        this.transactionTemplate = transactionTemplate;
        this.nomeServico = nomeServico;
    }

    /** O retry de conflito de lock fica aqui, por fora da transação: cada tentativa precisa de uma transação nova. */
    @RetryOnOptimisticLock
    public void processarSeNovo(UUID eventId, String eventType, Runnable processamento) {
        String chaveRedis = REDIS_KEY_PREFIX + nomeServico + ":" + eventId;
        if (estaNoCache(chaveRedis)) {
            log.info("Evento duplicado ignorado (Redis): eventId={}, eventType={}", eventId, eventType);
            return;
        }

        boolean processado = Boolean.TRUE.equals(transactionTemplate.execute(status -> {
            if (processedEventRepository.registrarSeNovo(eventId, Instant.now()) == 0) {
                return false;
            }
            processamento.run();
            return true;
        }));

        if (!processado) {
            log.info("Evento duplicado ignorado (Postgres): eventId={}, eventType={}", eventId, eventType);
        }
        guardarNoCache(chaveRedis, eventType);
    }

    private boolean estaNoCache(String chave) {
        try {
            return Boolean.TRUE.equals(redisTemplate.hasKey(chave));
        } catch (DataAccessException ex) {
            log.warn("Redis indisponível na checagem de idempotência, seguindo só com o Postgres: {}", ex.getMessage());
            return false;
        }
    }

    private void guardarNoCache(String chave, String eventType) {
        try {
            redisTemplate.opsForValue().set(chave, eventType, TTL);
        } catch (DataAccessException ex) {
            log.warn("Falha ao gravar a chave de idempotência {} no Redis: {}", chave, ex.getMessage());
        }
    }
}
