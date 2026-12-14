package com.bancodigital.notification.infrastructure.idempotency;

import com.bancodigital.notification.domain.ProcessedEvent;
import com.bancodigital.notification.infrastructure.persistence.ProcessedEventRepository;
import java.time.Duration;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/*
 * Evita processar duas vezes o mesmo evento Kafka (a entrega é at-least-once). A coleção processed_events é a fonte
 * de verdade; o Redis (TTL 24h) só evita a ida ao Mongo em repetições, e uma falha dele não impede o processamento.
 * A chave do Redis inclui o nome do serviço, como nos outros serviços.
 *
 * Diferente deles, aqui não há transação unindo o efeito e o registro (exigiria um replica set): o registro vem
 * depois, então um crash entre os dois repete a notificação em vez de perdê-la.
 */
@Component
public class IdempotentEventHandler {

    private static final Logger log = LoggerFactory.getLogger(IdempotentEventHandler.class);
    private static final String REDIS_KEY_PREFIX = "idempotency:";
    private static final Duration TTL = Duration.ofHours(24);

    private final StringRedisTemplate redisTemplate;
    private final ProcessedEventRepository processedEventRepository;
    private final String nomeServico;

    public IdempotentEventHandler(StringRedisTemplate redisTemplate, ProcessedEventRepository processedEventRepository,
                                   @Value("${spring.application.name}") String nomeServico) {
        this.redisTemplate = redisTemplate;
        this.processedEventRepository = processedEventRepository;
        this.nomeServico = nomeServico;
    }

    public void processarSeNovo(UUID eventId, String eventType, Runnable processamento) {
        String chaveRedis = REDIS_KEY_PREFIX + nomeServico + ":" + eventId;
        if (estaNoCache(chaveRedis)) {
            log.info("Evento duplicado ignorado (Redis): eventId={}, eventType={}", eventId, eventType);
            return;
        }

        if (processedEventRepository.existsById(eventId)) {
            log.info("Evento duplicado ignorado (MongoDB): eventId={}, eventType={}", eventId, eventType);
        } else {
            processamento.run();
            processedEventRepository.save(ProcessedEvent.agora(eventId));
        }
        guardarNoCache(chaveRedis, eventType);
    }

    private boolean estaNoCache(String chave) {
        try {
            return Boolean.TRUE.equals(redisTemplate.hasKey(chave));
        } catch (DataAccessException ex) {
            log.warn("Redis indisponível na checagem de idempotência, seguindo só com o MongoDB: {}", ex.getMessage());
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
