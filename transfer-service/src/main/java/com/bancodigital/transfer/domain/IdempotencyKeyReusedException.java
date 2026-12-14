package com.bancodigital.transfer.domain;

public class IdempotencyKeyReusedException extends RuntimeException {

    public IdempotencyKeyReusedException() {
        super("A Idempotency-Key já foi usada em uma transferência com outro valor ou destino. Use uma chave nova.");
    }
}
