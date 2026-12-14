package com.bancodigital.notification.infrastructure.messaging;

import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Devolve periodicamente as mensagens da DLQ ao tópico original. A que falhar de novo volta para a DLQ, então nada se
 * perde: um erro corrigido por um deploy se resolve sozinho no ciclo seguinte, e um que continua mantém o alerta ativo.
 *
 * É seguro repetir porque os consumers são idempotentes e a saga ignora eventos atrasados. O offset só avança depois
 * que o Kafka confirma a republicação.
 */
@Component
public class DeadLetterReprocessScheduler {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterReprocessScheduler.class);
    private static final String PREFIXO_HEADERS_DLT = "kafka_dlt-";
    private static final Duration DURACAO_MAXIMA_DO_CICLO = Duration.ofMinutes(1);
    // Acima dos 7 dias padrão: dá tempo de corrigir a causa mesmo com o serviço fora do ar.
    private static final Duration RETENCAO = Duration.ofDays(30);

    private final ConsumerFactory<String, String> consumerFactory;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaAdmin kafkaAdmin;
    private final KafkaListenerEndpointRegistry listeners;
    private final MeterRegistry meterRegistry;
    private final String nomeServico;
    private final int maximoPorCiclo;
    private final int particoes;
    private final int replicas;

    public DeadLetterReprocessScheduler(ConsumerFactory<String, String> consumerFactory,
                                        KafkaTemplate<String, String> kafkaTemplate, KafkaAdmin kafkaAdmin,
                                        KafkaListenerEndpointRegistry listeners, MeterRegistry meterRegistry,
                                        @Value("${spring.application.name}") String nomeServico,
                                        @Value("${app.dlq.batch-size:50}") int maximoPorCiclo,
                                        @Value("${app.kafka.partitions:3}") int particoes,
                                        @Value("${app.kafka.replicas:1}") int replicas) {
        this.consumerFactory = consumerFactory;
        this.kafkaTemplate = kafkaTemplate;
        this.kafkaAdmin = kafkaAdmin;
        this.listeners = listeners;
        this.meterRegistry = meterRegistry;
        this.nomeServico = nomeServico;
        this.maximoPorCiclo = maximoPorCiclo;
        this.particoes = particoes;
        this.replicas = replicas;
    }

    /** O contador precisa existir em 0 antes da primeira falha: o increase() do Prometheus não enxerga um que nasce em 1. */
    @EventListener(ApplicationReadyEvent.class)
    void registrarContadores() {
        topicosConsumidos().forEach(topico -> KafkaErrorHandlingConfig.contadorDlq(meterRegistry, topico));
    }

    @Scheduled(scheduler = KafkaErrorHandlingConfig.DLQ_SCHEDULER,
            fixedDelayString = "${app.dlq.reprocess-interval:PT10M}",
            initialDelayString = "${app.dlq.reprocess-interval:PT10M}")
    public void reprocessar() {
        List<String> topicosDlq = topicosConsumidos().stream().map(KafkaErrorHandlingConfig::topicoDlq).toList();
        kafkaAdmin.createOrModifyTopics(topicosDlq.stream().map(this::declarar).toArray(NewTopic[]::new));

        Properties ajustes = new Properties();
        ajustes.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        ajustes.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, String.valueOf(maximoPorCiclo));
        try (Consumer<String, String> consumer = consumerFactory.createConsumer(nomeServico + "-dlt", "dlq", null, ajustes)) {
            int devolvidas = devolverPendentes(consumer, topicosDlq);
            if (devolvidas > 0) {
                log.info("{} mensagem(ns) da DLQ devolvida(s) ao tópico original", devolvidas);
            }
        }
    }

    int devolverPendentes(Consumer<String, String> consumer, List<String> topicosDlq) {
        // Fim de cada partição no início do ciclo: o que falhar de novo e voltar para a DLQ fica para o próximo.
        Map<TopicPartition, Long> fim = new HashMap<>();
        consumer.subscribe(topicosDlq, new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> atribuidas) {
                fim.putAll(consumer.endOffsets(atribuidas));
            }

            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> revogadas) {
                revogadas.forEach(fim::remove);
            }
        });

        int devolvidas = 0;
        long inicio = System.nanoTime();
        while (devolvidas < maximoPorCiclo && !terminou(consumer, fim)
                && System.nanoTime() - inicio < DURACAO_MAXIMA_DO_CICLO.toNanos()) {
            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                TopicPartition particao = new TopicPartition(record.topic(), record.partition());
                if (devolvidas == maximoPorCiclo || record.offset() >= fim.getOrDefault(particao, 0L)) {
                    continue;
                }
                if (falhouNesteServico(record)) {
                    devolver(record);
                    devolvidas++;
                }
                consumer.commitSync(Map.of(particao, new OffsetAndMetadata(record.offset() + 1)));
            }
        }
        return devolvidas;
    }

    private static boolean terminou(Consumer<String, String> consumer, Map<TopicPartition, Long> fim) {
        return !fim.isEmpty() && fim.entrySet().stream().allMatch(e -> consumer.position(e.getKey()) >= e.getValue());
    }

    /** transfer.reserved tem dois serviços consumidores e uma só DLQ: cada um devolve apenas as próprias falhas. */
    private boolean falhouNesteServico(ConsumerRecord<String, String> record) {
        Header grupo = record.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_CONSUMER_GROUP);
        return grupo == null || nomeServico.equals(new String(grupo.value(), StandardCharsets.UTF_8));
    }

    private void devolver(ConsumerRecord<String, String> record) {
        ProducerRecord<String, String> original = new ProducerRecord<>(
                KafkaErrorHandlingConfig.topicoOriginal(record.topic()), null, record.key(), record.value());
        for (Header header : record.headers()) {
            // Os headers da falha anterior se acumulariam a cada volta.
            if (!header.key().startsWith(PREFIXO_HEADERS_DLT)) {
                original.headers().add(header);
            }
        }
        try {
            kafkaTemplate.send(original).get(10, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Reprocessamento da DLQ interrompido", ex);
        } catch (Exception ex) {
            throw new IllegalStateException("Falha ao devolver mensagem de " + record.topic() + " ao tópico original", ex);
        }
    }

    private List<String> topicosConsumidos() {
        return listeners.getListenerContainers().stream()
                .flatMap(container -> List.of(container.getContainerProperties().getTopics()).stream())
                .distinct().toList();
    }

    private NewTopic declarar(String topicoDlq) {
        return TopicBuilder.name(topicoDlq).partitions(particoes).replicas(replicas)
                .config("retention.ms", String.valueOf(RETENCAO.toMillis())).build();
    }
}
