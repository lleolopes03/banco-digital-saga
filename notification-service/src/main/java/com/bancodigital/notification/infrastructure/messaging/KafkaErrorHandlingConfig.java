package com.bancodigital.notification.infrastructure.messaging;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Impede que uma mensagem com falha permanente trave a partição: depois de 1 tentativa + 2 retries
 * (1 s entre elas, bem abaixo do timeout de 2 min da saga) ela vai para o tópico "{@code <original>-dlt}", de onde o
 * {@link DeadLetterReprocessScheduler} a devolve periodicamente.
 *
 * Banco fora do ar é diferente: a mensagem não tem defeito e as seguintes falhariam igual. Nesse caso o consumer espera
 * a volta, repetindo com intervalo crescente, em vez de despejar a fila inteira na DLQ.
 * O Spring Boot aplica este handler a todos os {@code @KafkaListener} do serviço.
 */
@Configuration(proxyBeanMethods = false)
public class KafkaErrorHandlingConfig {

    static final String DLQ_SCHEDULER = "dlqTaskScheduler";

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorHandlingConfig.class);
    private static final String SUFIXO_DLQ = "-dlt";

    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> kafkaTemplate, MeterRegistry meterRegistry) {
        // Partição -1: o producer escolhe; a de origem pode não existir no -dlt.
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, ex) -> new TopicPartition(topicoDlq(record.topic()), -1));
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(1_000L, 2));
        ExponentialBackOff esperaPelaInfraestrutura = new ExponentialBackOff(1_000L, 2);
        esperaPelaInfraestrutura.setMaxInterval(30_000L);
        errorHandler.setBackOffFunction((record, ex) ->
                infraestruturaIndisponivel(ex) ? esperaPelaInfraestrutura : null);
        errorHandler.setRetryListeners(new MonitoringRetryListener(meterRegistry));
        return errorHandler;
    }

    /**
     * Thread própria para o reprocessamento da DLQ, que não pode atrasar o Outbox. {@code defaultCandidate = false}
     * impede que os outros {@code @Scheduled} passem a usá-la.
     */
    @Bean(name = DLQ_SCHEDULER, defaultCandidate = false)
    ThreadPoolTaskScheduler dlqTaskScheduler() {
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setThreadNamePrefix("dlq-");
        return scheduler;
    }

    static String topicoDlq(String topico) {
        return topico + SUFIXO_DLQ;
    }

    static String topicoOriginal(String topicoDlq) {
        return topicoDlq.substring(0, topicoDlq.length() - SUFIXO_DLQ.length());
    }

    static Counter contadorDlq(MeterRegistry meterRegistry, String topico) {
        return meterRegistry.counter("kafka.dlt.messages", "topic", topico);
    }

    static boolean infraestruturaIndisponivel(Throwable ex) {
        for (Throwable causa = ex; causa != null; causa = causa.getCause()) {
            if (causa instanceof DataAccessResourceFailureException || causa instanceof CannotCreateTransactionException) {
                return true;
            }
        }
        return false;
    }

    private static class MonitoringRetryListener implements RetryListener {

        private final MeterRegistry meterRegistry;

        MonitoringRetryListener(MeterRegistry meterRegistry) {
            this.meterRegistry = meterRegistry;
        }

        @Override
        public void failedDelivery(ConsumerRecord<?, ?> record, Exception ex, int deliveryAttempt) {
            log.warn("Falha ao processar mensagem do tópico {} (tentativa {}): {}", record.topic(), deliveryAttempt,
                    ex.getMessage());
            if (infraestruturaIndisponivel(ex)) {
                meterRegistry.counter("kafka.consumer.infra.failures", "topic", record.topic()).increment();
            }
        }

        @Override
        public void recovered(ConsumerRecord<?, ?> record, Exception ex) {
            contadorDlq(meterRegistry, record.topic()).increment();
            log.error("Mensagem do tópico {} enviada para a DLQ após esgotar as tentativas: {}", record.topic(),
                    ex.getMessage());
        }

        @Override
        public void recoveryFailed(ConsumerRecord<?, ?> record, Exception original, Exception failure) {
            log.error("Falha ao publicar mensagem do tópico {} na DLQ", record.topic(), failure);
        }
    }
}
