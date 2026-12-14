package com.bancodigital.account.web;

import static org.assertj.core.api.Assertions.assertThat;

import com.bancodigital.account.AbstractIntegrationTest;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.resttestclient.TestRestTemplate;

/*
 * A spec OpenAPI é um contrato: este teste a compara com o comportamento real da API. Falha se aparecer um
 * endpoint sem documentação, se o código de sucesso divergir do que o controller devolve ou se um erro
 * conhecido deixar de estar documentado.
 */
class OpenApiContractTest extends AbstractIntegrationTest {

    private record Esperado(String sucesso, Set<String> erros, boolean publico) {
    }

    private static final Map<String, Esperado> CONTRATO = Map.ofEntries(
            Map.entry("POST /api/auth/login", new Esperado("200", Set.of("400", "401", "429"), true)),
            Map.entry("POST /api/auth/logout", new Esperado("204", Set.of("401"), false)),
            Map.entry("POST /api/accounts", new Esperado("201", Set.of("400", "401", "409"), false)),
            Map.entry("GET /api/accounts/{id}", new Esperado("200", Set.of("401", "403", "404"), false)),
            Map.entry("GET /api/accounts/{id}/balance", new Esperado("200", Set.of("401", "403", "404"), false)),
            Map.entry("POST /api/accounts/{id}/deposits",
                    new Esperado("200", Set.of("400", "401", "403", "404", "409"), false)),
            Map.entry("GET /api/accounts/{id}/statement", new Esperado("200", Set.of("401", "403", "404"), false)));

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Autowired
    private TestRestTemplate rest;

    @Test
    void todaOperacaoEstaDocumentadaComOCodigoDeSucessoEOsErrosReais() throws Exception {
        JsonNode spec = MAPPER.readTree(rest.getForObject("/v3/api-docs", String.class));
        Map<String, JsonNode> operacoes = new TreeMap<>();
        Iterator<Map.Entry<String, JsonNode>> caminhos = spec.get("paths").fields();
        while (caminhos.hasNext()) {
            Map.Entry<String, JsonNode> caminho = caminhos.next();
            Iterator<Map.Entry<String, JsonNode>> metodos = caminho.getValue().fields();
            while (metodos.hasNext()) {
                Map.Entry<String, JsonNode> metodo = metodos.next();
                operacoes.put(metodo.getKey().toUpperCase() + " " + caminho.getKey(), metodo.getValue());
            }
        }

        assertThat(operacoes.keySet()).as("operações expostas")
                .containsExactlyInAnyOrderElementsOf(CONTRATO.keySet());

        operacoes.forEach((nome, operacao) -> {
            Esperado esperado = CONTRATO.get(nome);
            assertThat(operacao.path("summary").asText()).as(nome + " summary").isNotBlank();
            assertThat(operacao.path("description").asText()).as(nome + " description").isNotBlank();
            assertThat(operacao.path("tags").get(0).asText()).as(nome + " tag").doesNotEndWith("-controller");

            Set<String> codigos = new TreeSet<>();
            operacao.path("responses").fieldNames().forEachRemaining(codigos::add);
            assertThat(codigos).as(nome + " respostas").contains(esperado.sucesso()).containsAll(esperado.erros());
            assertThat(codigos.stream().filter(c -> c.startsWith("2")))
                    .as(nome + " só o código de sucesso real").containsExactly(esperado.sucesso());

            if (!"204".equals(esperado.sucesso())) {
                assertThat(operacao.path("responses").path(esperado.sucesso()).has("content"))
                        .as(nome + " resposta de sucesso com corpo documentado").isTrue();
            }

            if (esperado.publico()) {
                assertThat(operacao.has("security") && operacao.get("security").isEmpty())
                        .as(nome + " é público e não deve exigir token na spec").isTrue();
            }
        });
    }
}
