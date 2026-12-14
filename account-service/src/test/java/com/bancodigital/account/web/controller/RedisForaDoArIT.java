package com.bancodigital.account.web.controller;

import static org.assertj.core.api.Assertions.assertThat;

import com.bancodigital.account.AbstractIntegrationTest;
import com.bancodigital.account.domain.Account;
import com.bancodigital.account.infrastructure.persistence.AccountRepository;
import com.bancodigital.account.web.dto.BalanceResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.resttestclient.TestRestTemplate;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.annotation.DirtiesContext;
import org.testcontainers.containers.GenericContainer;

/** Para o Redis de verdade; por isso o contexto não pode ser reaproveitado por outros testes. */
@DirtiesContext
class RedisForaDoArIT extends AbstractIntegrationTest {

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private AccountRepository accountRepository;

    @Autowired
    private GenericContainer<?> redisContainer;

    private ResponseEntity<BalanceResponse> consultarSaldo(UUID contaId, String token) {
        return restTemplate.exchange("/api/accounts/" + contaId + "/balance", HttpMethod.GET, autenticado(null, token),
                BalanceResponse.class);
    }

    @Test
    void loginEConsultaDeSaldoDevemFuncionarSemORedis() {
        UUID contaId = accountRepository.saveAndFlush(Account.abrir("Sem Redis", "55555555555")).getId();
        assertThat(consultarSaldo(contaId, criarUsuarioEObterToken(restTemplate, contaId)).getStatusCode())
                .isEqualTo(HttpStatus.OK);

        redisContainer.getDockerClient().stopContainerCmd(redisContainer.getContainerId()).withTimeout(1).exec();

        String token = criarUsuarioEObterToken(restTemplate, contaId);
        Instant inicio = Instant.now();
        assertThat(consultarSaldo(contaId, token).getStatusCode()).isEqualTo(HttpStatus.OK);
        // Abaixo dos 2 s do timeout: o comando tem que ser recusado na hora, não esperar a reconexão.
        assertThat(Duration.between(inicio, Instant.now())).isLessThan(Duration.ofMillis(1_500));

        // O logout não pode fingir que revogou o token.
        assertThat(restTemplate.exchange("/api/auth/logout", HttpMethod.POST, autenticado(null, token), String.class)
                .getStatusCode().is2xxSuccessful()).isFalse();
        assertThat(restTemplate.getForEntity("/actuator/health", String.class).getStatusCode())
                .isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    }
}
