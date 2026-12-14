package com.bancodigital.transfer.web.controller;

import static org.assertj.core.api.Assertions.assertThat;

import com.bancodigital.transfer.AbstractIntegrationTest;
import com.bancodigital.transfer.web.dto.CreateTransferRequest;
import com.bancodigital.transfer.web.dto.TransferAcceptedResponse;
import java.math.BigDecimal;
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
    private GenericContainer<?> redisContainer;

    @Test
    void apiDeveContinuarRespondendoSemORedis() {
        UUID accountOrigemId = UUID.randomUUID();
        CreateTransferRequest request = new CreateTransferRequest(accountOrigemId, UUID.randomUUID(),
                new BigDecimal("10.00"));
        assertThat(restTemplate.postForEntity("/api/transfers", autenticado(request, accountOrigemId), String.class)
                .getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);

        redisContainer.getDockerClient().stopContainerCmd(redisContainer.getContainerId()).withTimeout(1).exec();

        ResponseEntity<TransferAcceptedResponse> criada = restTemplate.postForEntity("/api/transfers",
                autenticado(request, accountOrigemId), TransferAcceptedResponse.class);
        assertThat(criada.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);

        Instant inicio = Instant.now();
        ResponseEntity<String> consultada = restTemplate.exchange("/api/transfers/" + criada.getBody().transferId(),
                HttpMethod.GET, autenticado(null, accountOrigemId), String.class);
        assertThat(consultada.getStatusCode()).isEqualTo(HttpStatus.OK);
        // Abaixo dos 2 s do timeout: o comando tem que ser recusado na hora, não esperar a reconexão.
        assertThat(Duration.between(inicio, Instant.now())).isLessThan(Duration.ofMillis(1_500));
    }
}
