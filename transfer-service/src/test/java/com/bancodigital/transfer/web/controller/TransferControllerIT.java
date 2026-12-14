package com.bancodigital.transfer.web.controller;

import static org.assertj.core.api.Assertions.assertThat;

import com.bancodigital.transfer.AbstractIntegrationTest;
import com.bancodigital.transfer.infrastructure.security.TestJwtFactory;
import com.bancodigital.transfer.web.dto.CreateTransferRequest;
import com.bancodigital.transfer.web.dto.TransferAcceptedResponse;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.resttestclient.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

class TransferControllerIT extends AbstractIntegrationTest {

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void devePostarDuasVezesComMesmaIdempotencyKeyERetornarOMesmoTransferId() {
        UUID accountOrigemId = UUID.randomUUID();
        CreateTransferRequest request = new CreateTransferRequest(accountOrigemId, UUID.randomUUID(),
                new BigDecimal("300.00"));
        HttpHeaders headers = new HttpHeaders();
        headers.set("Idempotency-Key", "chave-idempotencia-teste-" + UUID.randomUUID());
        headers.setBearerAuth(TestJwtFactory.tokenPara(accountOrigemId));
        HttpEntity<CreateTransferRequest> entity = new HttpEntity<>(request, headers);

        ResponseEntity<TransferAcceptedResponse> primeira = restTemplate.postForEntity("/api/transfers", entity,
                TransferAcceptedResponse.class);
        ResponseEntity<TransferAcceptedResponse> segunda = restTemplate.postForEntity("/api/transfers", entity,
                TransferAcceptedResponse.class);

        assertThat(primeira.getBody().transferId()).isEqualTo(segunda.getBody().transferId());
    }

    @Test
    void devePostarDuasTransferenciasDistintasQuandoSemIdempotencyKey() {
        UUID accountOrigemId = UUID.randomUUID();
        CreateTransferRequest request = new CreateTransferRequest(accountOrigemId, UUID.randomUUID(),
                new BigDecimal("300.00"));

        ResponseEntity<TransferAcceptedResponse> primeira = restTemplate.postForEntity("/api/transfers",
                autenticado(request, accountOrigemId), TransferAcceptedResponse.class);
        ResponseEntity<TransferAcceptedResponse> segunda = restTemplate.postForEntity("/api/transfers",
                autenticado(request, accountOrigemId), TransferAcceptedResponse.class);

        assertThat(primeira.getBody().transferId()).isNotEqualTo(segunda.getBody().transferId());
    }

    /** Regressão: com 3 casas, o arredondamento do Postgres debitava um valor e creditava outro. */
    @Test
    void deveRecusarValorComMaisDeDuasCasasDecimais() {
        UUID accountOrigemId = UUID.randomUUID();
        CreateTransferRequest request = new CreateTransferRequest(accountOrigemId, UUID.randomUUID(),
                new BigDecimal("0.015"));

        ResponseEntity<String> response = restTemplate.postForEntity("/api/transfers",
                autenticado(request, accountOrigemId), String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody()).contains("valor");
    }

    private ResponseEntity<TransferAcceptedResponse> transferir(UUID accountOrigemId, UUID accountDestinoId,
            String idempotencyKey) {
        HttpHeaders headers = new HttpHeaders();
        headers.set("Idempotency-Key", idempotencyKey);
        headers.setBearerAuth(TestJwtFactory.tokenPara(accountOrigemId));
        return restTemplate.postForEntity("/api/transfers", new HttpEntity<>(new CreateTransferRequest(accountOrigemId,
                accountDestinoId, new BigDecimal("10.00")), headers), TransferAcceptedResponse.class);
    }

    /** Regressão: a chave valia para todos, e o segundo usuário recebia a transferência do primeiro sem criar a sua. */
    @Test
    void mesmaIdempotencyKeyDeContasDiferentesDeveCriarTransferenciasDistintas() {
        String chave = "chave-comum-" + UUID.randomUUID();

        ResponseEntity<TransferAcceptedResponse> deUm = transferir(UUID.randomUUID(), UUID.randomUUID(), chave);
        ResponseEntity<TransferAcceptedResponse> deOutro = transferir(UUID.randomUUID(), UUID.randomUUID(), chave);

        assertThat(deUm.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(deOutro.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(deUm.getBody().transferId()).isNotEqualTo(deOutro.getBody().transferId());
    }

    /** Regressão: quem perdia a corrida (ex.: duplo clique) recebia 500 em vez da transferência já criada. */
    @Test
    void pedidosSimultaneosComAMesmaIdempotencyKeyDevemReceberAMesmaTransferencia() throws Exception {
        UUID accountOrigemId = UUID.randomUUID();
        UUID accountDestinoId = UUID.randomUUID();
        String chave = "chave-simultanea-" + UUID.randomUUID();
        int pedidos = 8;
        CyclicBarrier largada = new CyclicBarrier(pedidos);

        List<Future<ResponseEntity<TransferAcceptedResponse>>> respostas = new ArrayList<>();
        try (ExecutorService executor = Executors.newFixedThreadPool(pedidos)) {
            for (int i = 0; i < pedidos; i++) {
                respostas.add(executor.submit(() -> {
                    largada.await();
                    return transferir(accountOrigemId, accountDestinoId, chave);
                }));
            }
        }

        Set<UUID> transferencias = new HashSet<>();
        for (Future<ResponseEntity<TransferAcceptedResponse>> resposta : respostas) {
            assertThat(resposta.get().getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
            transferencias.add(resposta.get().getBody().transferId());
        }
        assertThat(transferencias).hasSize(1);
    }

    @Test
    void deveResponder409QuandoAChaveERepetidaComOutroDestino() {
        UUID accountOrigemId = UUID.randomUUID();
        String chave = "chave-reusada-" + UUID.randomUUID();

        assertThat(transferir(accountOrigemId, UUID.randomUUID(), chave).getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(transferir(accountOrigemId, UUID.randomUUID(), chave).getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    }
}
