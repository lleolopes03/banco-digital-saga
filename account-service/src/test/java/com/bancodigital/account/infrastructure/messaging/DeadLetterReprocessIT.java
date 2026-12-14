package com.bancodigital.account.infrastructure.messaging;

import static org.assertj.core.api.Assertions.assertThat;

import com.bancodigital.account.AbstractIntegrationTest;
import com.bancodigital.account.domain.event.TransferRequested;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Kafka e Postgres reais: a DLQ se recupera sozinha, e uma queda do banco não manda nada para ela. */
@TestPropertySource(properties = {"spring.datasource.hikari.connection-timeout=1000",
        "spring.datasource.hikari.validation-timeout=500"})
class DeadLetterReprocessIT extends AbstractIntegrationTest {

    private static final String TOPICO = "transfer.requested";

    @Autowired
    private DeadLetterReprocessScheduler scheduler;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private MeterRegistry meterRegistry;

    @Autowired
    private PostgreSQLContainer postgres;

    private static void aguardar(String oQue, Duration limite, BooleanSupplier condicao) throws InterruptedException {
        long fim = System.nanoTime() + limite.toNanos();
        while (!condicao.getAsBoolean()) {
            assertThat(System.nanoTime()).as("tempo esgotado esperando: " + oQue).isLessThan(fim);
            Thread.sleep(200);
        }
    }

    private void criarConta(UUID contaId) {
        jdbcTemplate.update("INSERT INTO accounts (id, owner_name, owner_document, balance, status, created_at) "
                + "VALUES (?, 'Teste DLQ', ?, 100.00, 'ACTIVE', now())", contaId, contaId.toString().substring(0, 18));
    }

    private void pedirReserva(UUID contaId) throws Exception {
        UUID transferId = UUID.randomUUID();
        String payload = new ObjectMapper().registerModule(new JavaTimeModule()).writeValueAsString(
                new TransferRequested(transferId, contaId, UUID.randomUUID(), new BigDecimal("30.00"), Instant.now()));
        ProducerRecord<String, String> record = new ProducerRecord<>(TOPICO, transferId.toString(), payload);
        record.headers().add("eventId", UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record).get();
    }

    private double reservado(UUID contaId) {
        return jdbcTemplate.queryForObject("SELECT reserved_balance FROM accounts WHERE id = ?", Double.class, contaId);
    }

    private double naDlq() {
        return meterRegistry.get("kafka.dlt.messages").tag("topic", TOPICO).counter().count();
    }

    private double falhasDeInfra() {
        var contador = meterRegistry.find("kafka.consumer.infra.failures").tag("topic", TOPICO).counter();
        return contador == null ? 0 : contador.count();
    }

    @Test
    void deveReprocessarDepoisQueACausaFoiCorrigida() throws Exception {
        UUID contaId = UUID.randomUUID();
        double antes = naDlq();
        pedirReserva(contaId); // a conta ainda não existe: falha permanente
        aguardar("mensagem na DLQ", Duration.ofSeconds(30), () -> naDlq() == antes + 1);

        scheduler.reprocessar(); // a causa continua: volta para a DLQ, sem se perder
        aguardar("mensagem de volta à DLQ", Duration.ofSeconds(30), () -> naDlq() == antes + 2);

        criarConta(contaId);
        scheduler.reprocessar();

        aguardar("reserva efetuada", Duration.ofSeconds(30), () -> reservado(contaId) == 30.00);
        assertThat(naDlq()).isEqualTo(antes + 2);
    }

    /** Regressão: 3 tentativas em 2 s mandavam para a DLQ toda mensagem recebida durante uma queda curta do banco. */
    @Test
    void quedaDoBancoDeveEsperarEmVezDeMandarParaADlq() throws Exception {
        UUID contaId = UUID.randomUUID();
        criarConta(contaId);
        double dlqAntes = naDlq();
        double falhasAntes = falhasDeInfra();

        postgres.getDockerClient().pauseContainerCmd(postgres.getContainerId()).exec();
        try {
            pedirReserva(contaId);
            aguardar("mais tentativas do que as 3 de uma falha comum", Duration.ofSeconds(60),
                    () -> falhasDeInfra() >= falhasAntes + 4);
        } finally {
            postgres.getDockerClient().unpauseContainerCmd(postgres.getContainerId()).exec();
        }

        aguardar("reserva efetuada após a volta do banco", Duration.ofSeconds(60), () -> reservado(contaId) == 30.00);
        assertThat(naDlq()).isEqualTo(dlqAntes);
    }
}
