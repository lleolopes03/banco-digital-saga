package com.bancodigital.account.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;

/**
 * Até onde uma transferência avançou nas contas. Os comandos da saga chegam por tópicos diferentes, sem ordem entre
 * si, e podem se repetir com outro eventId; esta linha, alterada na mesma transação do saldo, é o que garante que
 * cada passo tenha efeito uma única vez e que crédito e estorno nunca aconteçam os dois.
 */
@Entity
@Table(name = "transfer_operations")
public class TransferOperation {

    @Id
    @Column(name = "transfer_id")
    private UUID transferId;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false)
    private TransferOperationStatus status;

    @Column(name = "credited_account_id")
    private UUID creditedAccountId;

    @Version
    @Column(name = "version", nullable = false)
    private Long version;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected TransferOperation() {
    }

    private TransferOperation(UUID transferId, TransferOperationStatus status) {
        this.transferId = transferId;
        this.status = status;
        this.createdAt = Instant.now();
        this.updatedAt = this.createdAt;
    }

    public static TransferOperation reservada(UUID transferId) {
        return new TransferOperation(transferId, TransferOperationStatus.RESERVED);
    }

    /** Encerrada sem reserva: o saldo não bastou, ou o cancelamento chegou antes do pedido de reserva. */
    public static TransferOperation cancelada(UUID transferId) {
        return new TransferOperation(transferId, TransferOperationStatus.CANCELLED);
    }

    public void debitar() {
        avancar(TransferOperationStatus.RESERVED, TransferOperationStatus.DEBITED);
    }

    public void creditar(UUID contaCreditada) {
        avancar(TransferOperationStatus.DEBITED, TransferOperationStatus.CREDITED);
        this.creditedAccountId = contaCreditada;
    }

    public void cancelar() {
        if (status == TransferOperationStatus.CREDITED) {
            throw new IllegalStateException("Transferência " + transferId + " já creditada não pode ser cancelada");
        }
        mudarPara(TransferOperationStatus.CANCELLED);
    }

    private void avancar(TransferOperationStatus esperado, TransferOperationStatus novo) {
        if (status != esperado) {
            throw new IllegalStateException(
                    "Transferência " + transferId + " está em " + status + ", esperado " + esperado);
        }
        mudarPara(novo);
    }

    private void mudarPara(TransferOperationStatus novo) {
        this.status = novo;
        this.updatedAt = Instant.now();
    }

    public UUID getTransferId() {
        return transferId;
    }

    public TransferOperationStatus getStatus() {
        return status;
    }

    public UUID getCreditedAccountId() {
        return creditedAccountId;
    }
}
