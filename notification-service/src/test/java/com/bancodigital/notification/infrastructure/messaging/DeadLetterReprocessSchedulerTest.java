package com.bancodigital.notification.infrastructure.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.transaction.CannotCreateTransactionException;

class DeadLetterReprocessSchedulerTest {

    private static final String TOPICO = "transfer.finished";
    private static final TopicPartition PARTICAO_DLQ = new TopicPartition(TOPICO + "-dlt", 0);
    private static final int MAXIMO_POR_CICLO = 2;

    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
    private final MockConsumer<String, String> consumer = new MockConsumer<>("earliest");

    @SuppressWarnings("unchecked")
    private final DeadLetterReprocessScheduler scheduler = new DeadLetterReprocessScheduler(mock(ConsumerFactory.class),
            kafkaTemplate, mock(KafkaAdmin.class), mock(KafkaListenerEndpointRegistry.class), new SimpleMeterRegistry(),
            "notification-service", MAXIMO_POR_CICLO, 1, 1);

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
    }

    /** {@code fim} é o fim da partição no início do ciclo; registros além dele simulam os que chegaram durante o ciclo. */
    private void naDlq(long fim, String... grupos) {
        consumer.updateBeginningOffsets(Map.of(PARTICAO_DLQ, 0L));
        consumer.updateEndOffsets(Map.of(PARTICAO_DLQ, fim));
        consumer.schedulePollTask(() -> {
            consumer.rebalance(List.of(PARTICAO_DLQ));
            for (int offset = 0; offset < grupos.length; offset++) {
                ConsumerRecord<String, String> record = new ConsumerRecord<>(PARTICAO_DLQ.topic(), 0, offset, "chave",
                        "payload-" + offset);
                record.headers().add("eventId", bytes("evento-" + offset));
                record.headers().add(KafkaHeaders.DLT_ORIGINAL_CONSUMER_GROUP, bytes(grupos[offset]));
                consumer.addRecord(record);
            }
        });
    }

    private static byte[] bytes(String texto) {
        return texto.getBytes(StandardCharsets.UTF_8);
    }

    private int executar() {
        return scheduler.devolverPendentes(consumer, List.of(PARTICAO_DLQ.topic()));
    }

    private OffsetAndMetadata confirmado() {
        return consumer.committed(Set.of(PARTICAO_DLQ)).get(PARTICAO_DLQ);
    }

    @Test
    @SuppressWarnings("unchecked")
    void deveDevolverAoTopicoOriginalSemOsHeadersDaFalha() {
        naDlq(1, "notification-service");

        assertThat(executar()).isEqualTo(1);

        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(captor.capture());
        ProducerRecord<String, String> devolvido = captor.getValue();
        assertThat(devolvido.topic()).isEqualTo(TOPICO);
        assertThat(devolvido.key()).isEqualTo("chave");
        assertThat(devolvido.value()).isEqualTo("payload-0");
        assertThat(devolvido.headers().toArray()).singleElement()
                .satisfies(header -> assertThat(header.key()).isEqualTo("eventId"));
        assertThat(confirmado().offset()).isEqualTo(1);
    }

    @Test
    @SuppressWarnings("unchecked")
    void naoDeveDevolverFalhaDeOutroServico() {
        naDlq(1, "outro-service");

        assertThat(executar()).isZero();

        verify(kafkaTemplate, never()).send(any(ProducerRecord.class));
    }

    /** Sem esse corte, uma mensagem que sempre falha ficaria girando dentro do mesmo ciclo. */
    @Test
    void deveDeixarParaOProximoCicloOQueChegouDuranteEste() {
        naDlq(1, "notification-service", "notification-service");

        assertThat(executar()).isEqualTo(1);

        assertThat(confirmado().offset()).isEqualTo(1);
    }

    @Test
    void deveRespeitarOMaximoPorCiclo() {
        naDlq(3, "notification-service", "notification-service", "notification-service");

        assertThat(executar()).isEqualTo(MAXIMO_POR_CICLO);

        assertThat(confirmado().offset()).isEqualTo(2);
    }

    @Test
    @SuppressWarnings("unchecked")
    void naoDeveAvancarOOffsetSeARepublicacaoFalhar() {
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker fora")));
        naDlq(1, "notification-service");

        assertThatThrownBy(this::executar).isInstanceOf(IllegalStateException.class);

        verify(kafkaTemplate, times(1)).send(any(ProducerRecord.class));
        assertThat(confirmado()).isNull();
    }

    @Test
    void soBancoIndisponivelDeveSerTratadoComoInfraestrutura() {
        assertThat(KafkaErrorHandlingConfig.infraestruturaIndisponivel(
                new RuntimeException(new DataAccessResourceFailureException("sem conexão")))).isTrue();
        assertThat(KafkaErrorHandlingConfig.infraestruturaIndisponivel(
                new RuntimeException(new CannotCreateTransactionException("sem conexão")))).isTrue();
        assertThat(KafkaErrorHandlingConfig.infraestruturaIndisponivel(
                new RuntimeException(new DataIntegrityViolationException("duplicado")))).isFalse();
        assertThat(KafkaErrorHandlingConfig.infraestruturaIndisponivel(new IllegalStateException("payload"))).isFalse();
    }
}
