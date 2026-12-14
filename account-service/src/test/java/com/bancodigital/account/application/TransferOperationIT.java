package com.bancodigital.account.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.bancodigital.account.AbstractIntegrationTest;
import com.bancodigital.account.domain.Account;
import com.bancodigital.account.domain.TransferOperation;
import com.bancodigital.account.domain.event.CreditRequested;
import com.bancodigital.account.domain.event.ReverseDebitRequested;
import com.bancodigital.account.infrastructure.idempotency.IdempotentEventHandler;
import com.bancodigital.account.infrastructure.persistence.AccountRepository;
import com.bancodigital.account.infrastructure.persistence.ProcessedEventRepository;
import com.bancodigital.account.infrastructure.persistence.TransferOperationRepository;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

/** O que só o Postgres de verdade prova: atomicidade, disputa entre transações e a migration dos dados existentes. */
class TransferOperationIT extends AbstractIntegrationTest {

    private static final BigDecimal VALOR = new BigDecimal("100.00");

    @Autowired
    private AccountSagaService accountSagaService;

    @Autowired
    private IdempotentEventHandler idempotentEventHandler;

    @Autowired
    private AccountRepository accountRepository;

    @Autowired
    private TransferOperationRepository transferOperationRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private DataSource dataSource;

    private Account novaConta() {
        String documento = String.valueOf(ThreadLocalRandom.current().nextLong(10_000_000_000L, 99_999_999_999L));
        return accountRepository.saveAndFlush(Account.abrir("Teste", documento));
    }

    private BigDecimal saldo(Account conta) {
        return accountRepository.findById(conta.getId()).orElseThrow().getBalance();
    }

    private UUID transferenciaDebitada() {
        TransferOperation operacao = TransferOperation.reservada(UUID.randomUUID());
        operacao.debitar();
        return transferOperationRepository.saveAndFlush(operacao).getTransferId();
    }

    @Test
    void creditoEEstornoSimultaneosNuncaAcontecemOsDois() throws Exception {
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            for (int rodada = 0; rodada < 20; rodada++) {
                Account origem = novaConta();
                Account destino = novaConta();
                UUID transferId = transferenciaDebitada();
                CyclicBarrier largada = new CyclicBarrier(2);

                List<Future<?>> futuros = List.of(
                        executor.submit(() -> processar(largada, () -> accountSagaService.creditarPorTransferencia(
                                new CreditRequested(transferId, destino.getId(), VALOR, Instant.now())))),
                        executor.submit(() -> processar(largada, () -> accountSagaService.reverterDebito(
                                new ReverseDebitRequested(transferId, origem.getId(), VALOR, Instant.now())))));
                for (Future<?> futuro : futuros) {
                    futuro.get();
                }

                assertThat(saldo(origem).add(saldo(destino))).isEqualByComparingTo(VALOR);
            }
        }
    }

    private Void processar(CyclicBarrier largada, Runnable passo) throws Exception {
        largada.await();
        idempotentEventHandler.processarSeNovo(UUID.randomUUID(), "Teste", passo);
        return null;
    }

    @Test
    void falhaNoMeioDoProcessamentoDesfazSaldoERegistroEAReentregaCompleta() {
        Account destino = novaConta();
        UUID transferId = transferenciaDebitada();
        UUID eventId = UUID.randomUUID();
        Runnable credito = () -> accountSagaService.creditarPorTransferencia(
                new CreditRequested(transferId, destino.getId(), VALOR, Instant.now()));

        assertThatThrownBy(() -> idempotentEventHandler.processarSeNovo(eventId, "CreditRequested", () -> {
            credito.run();
            throw new IllegalStateException("queda simulada antes do commit");
        })).isInstanceOf(IllegalStateException.class);

        assertThat(saldo(destino)).isEqualByComparingTo("0.00");
        assertThat(processedEventRepository.existsById(eventId)).isFalse();

        idempotentEventHandler.processarSeNovo(eventId, "CreditRequested", credito);
        idempotentEventHandler.processarSeNovo(eventId, "CreditRequested", credito);

        assertThat(saldo(destino)).isEqualByComparingTo(VALOR);
        assertThat(processedEventRepository.existsById(eventId)).isTrue();
    }

    @Test
    void migrationDeduzASituacaoDasTransferenciasEmAndamento() {
        String schema = "migracao_v10";
        migrar(schema, "9");
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        UUID reservada = gravarEventos(jdbc, schema, "TransferReserved");
        UUID debitada = gravarEventos(jdbc, schema, "TransferReserved", "DebitConfirmed", "CreditFailed");
        UUID creditada = gravarEventos(jdbc, schema, "TransferReserved", "DebitConfirmed", "CreditConfirmed");
        UUID estornada = gravarEventos(jdbc, schema, "TransferReserved", "DebitConfirmed", "DebitReversed");
        UUID recusada = gravarEventos(jdbc, schema, "TransferReservationFailed");

        migrar(schema, "10");

        assertThat(status(jdbc, schema, reservada)).isEqualTo("RESERVED");
        assertThat(status(jdbc, schema, debitada)).isEqualTo("DEBITED");
        assertThat(status(jdbc, schema, creditada)).isEqualTo("CREDITED");
        assertThat(status(jdbc, schema, estornada)).isEqualTo("CANCELLED");
        assertThat(status(jdbc, schema, recusada)).isEqualTo("CANCELLED");
        assertThat(jdbc.queryForObject("SELECT credited_account_id FROM " + schema
                + ".transfer_operations WHERE transfer_id = ?", UUID.class, creditada)).isEqualTo(creditada);
    }

    private void migrar(String schema, String versao) {
        Flyway.configure().dataSource(dataSource).schemas(schema).locations("classpath:db/migration/account")
                .target(versao).load().migrate();
    }

    private static UUID gravarEventos(JdbcTemplate jdbc, String schema, String... tipos) {
        UUID transferId = UUID.randomUUID();
        for (String tipo : tipos) {
            jdbc.update("INSERT INTO " + schema + ".outbox_events (id, aggregate_type, aggregate_id, event_type, payload,"
                            + " status, created_at) VALUES (?, 'Transfer', ?, ?, ?::jsonb, 'PUBLISHED', now())",
                    UUID.randomUUID(), transferId, tipo, "{\"accountDestinoId\":\"" + transferId + "\"}");
        }
        return transferId;
    }

    private static String status(JdbcTemplate jdbc, String schema, UUID transferId) {
        return jdbc.queryForObject("SELECT status FROM " + schema + ".transfer_operations WHERE transfer_id = ?",
                String.class, transferId);
    }
}
