package com.bancodigital.notification.web.controller;

import static org.assertj.core.api.Assertions.assertThat;

import com.bancodigital.notification.AbstractIntegrationTest;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.resttestclient.TestRestTemplate;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.test.annotation.DirtiesContext;
import org.testcontainers.containers.GenericContainer;

/** Para o Redis de verdade; por isso o contexto não pode ser reaproveitado por outros testes. */
@DirtiesContext
class RedisForaDoArIT extends AbstractIntegrationTest {

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private GenericContainer<?> redisContainer;

    private HttpStatusCode consultar(UUID accountId) {
        return restTemplate.exchange("/api/notifications/" + accountId, HttpMethod.GET, autenticado(null, accountId),
                String.class).getStatusCode();
    }

    @Test
    void notificacoesDevemContinuarDisponiveisSemORedis() {
        UUID accountId = UUID.randomUUID();
        assertThat(consultar(accountId)).isEqualTo(HttpStatus.OK);

        redisContainer.getDockerClient().stopContainerCmd(redisContainer.getContainerId()).withTimeout(1).exec();

        assertThat(consultar(accountId)).isEqualTo(HttpStatus.OK);
        Instant inicio = Instant.now();
        assertThat(consultar(accountId)).isEqualTo(HttpStatus.OK);
        // Abaixo dos 2 s do timeout: o comando tem que ser recusado na hora, não esperar a reconexão.
        assertThat(Duration.between(inicio, Instant.now())).isLessThan(Duration.ofMillis(1_500));
    }
}
