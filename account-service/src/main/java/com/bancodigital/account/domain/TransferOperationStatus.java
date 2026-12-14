package com.bancodigital.account.domain;

/** CREDITED e CANCELLED são finais e excludentes: ou o destinatário recebeu, ou a origem ficou com o dinheiro. */
public enum TransferOperationStatus {
    RESERVED,
    DEBITED,
    CREDITED,
    CANCELLED
}
