package com.bancodigital.account.infrastructure.messaging;

import static org.assertj.core.api.Assertions.assertThat;

import com.bancodigital.account.AbstractIntegrationTest;
import com.bancodigital.account.domain.Account;
import com.bancodigital.account.domain.TransferOperation;
import com.bancodigital.account.infrastructure.persistence.AccountRepository;
import com.bancodigital.account.infrastructure.persistence.TransactionLogRepository;
import com.bancodigital.account.infrastructure.persistence.TransferOperationRepository;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.kafka.KafkaContainer;

/*
 * Kafka é at-least-once, então o mesmo evento pode chegar mais de uma vez (redelivery após rebalance, timeout de
 * commit, etc). Aqui o mesmo DebitConfirmationRequested (mesmo eventId) é publicado duas vezes, direto no tópico.
 *
 * O débito não muda o saldo disponível (ele já saiu na reserva), então o que prova o efeito é a reserva. Ela começa
 * em 600, o dobro do valor: um segundo débito passaria sem erro e a deixaria em zero.
 */
class DebitConfirmationRequestedIdempotencyIT extends AbstractIntegrationTest {

    @Autowired
    private AccountRepository accountRepository;

    @Autowired
    private TransferOperationRepository transferOperationRepository;

    @Autowired
    private TransactionLogRepository transactionLogRepository;

    @Autowired
    private KafkaContainer kafkaContainer;

    @Test
    void deveDebitarApenasUmaVezMesmoComEventoReentregueDuasVezes() throws InterruptedException {
        Account conta = Account.abrir("Redelivery Teste", "55566677788");
        conta.depositar(new BigDecimal("1000.00"));
        conta.reservar(new BigDecimal("600.00"));
        accountRepository.saveAndFlush(conta);

        UUID transferId = UUID.randomUUID();
        transferOperationRepository.saveAndFlush(TransferOperation.reservada(transferId));
        String payload = "{\"transferId\":\"" + transferId + "\",\"accountOrigemId\":\"" + conta.getId()
                + "\",\"valor\":300.00,\"timestamp\":\"" + Instant.now() + "\"}";

        publicarDuasVezes(UUID.randomUUID(), payload);

        Instant prazo = Instant.now().plus(Duration.ofSeconds(20));
        while (reserva(conta).compareTo(new BigDecimal("600.00")) == 0 && Instant.now().isBefore(prazo)) {
            Thread.sleep(300);
        }
        // Dá tempo de a segunda entrega ser consumida, para o teste conseguir flagrar um débito repetido.
        Thread.sleep(3_000);

        assertThat(reserva(conta)).isEqualByComparingTo("300.00");
        assertThat(transactionLogRepository.findAll())
                .filteredOn(lancamento -> transferId.equals(lancamento.getRelatedTransactionId())).hasSize(1);
    }

    private BigDecimal reserva(Account conta) {
        return accountRepository.findById(conta.getId()).orElseThrow().getReservedBalance();
    }

    private void publicarDuasVezes(UUID eventId, String payload) {
        Map<String, Object> producerProps = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class
        );
        KafkaTemplate<String, String> kafkaTemplate = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(producerProps));
        try {
            for (int i = 0; i < 2; i++) {
                ProducerRecord<String, String> record = new ProducerRecord<>("transfer.debit", null, payload);
                record.headers().add(new RecordHeader("eventId", eventId.toString().getBytes(StandardCharsets.UTF_8)));
                kafkaTemplate.send(record);
            }
            kafkaTemplate.flush();
        } finally {
            kafkaTemplate.destroy();
        }
    }
}
