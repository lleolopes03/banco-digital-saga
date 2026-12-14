package com.bancodigital.transfer.domain;

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

/**
 * Máquina de estados pura, sem dependência de nenhum framework: recebe uma {@link SagaInstance}
 * e um {@link SagaEvent}, valida se a transição é permitida a partir do estado atual da saga e,
 * se for, aplica a mudança. Se não for, nada na saga é alterado e uma
 * {@link InvalidSagaTransitionException} é lançada.
 */
public class SagaStateMachine {

    private static final Map<SagaStatus, Set<SagaStatus>> TRANSICOES_VALIDAS = new EnumMap<>(SagaStatus.class);

    static {
        // COMPENSATING é alcançável de qualquer estado em que o dinheiro possa estar em trânsito: o
        // SagaTimeoutScheduler pode desistir de uma saga travada em qualquer um deles. FAILED direto de um estado
        // intermediário cobre as compensações que já estavam em andamento antes de COMPENSATING existir.
        TRANSICOES_VALIDAS.put(SagaStatus.STARTED,
                EnumSet.of(SagaStatus.RESERVED, SagaStatus.COMPENSATING, SagaStatus.FAILED));
        TRANSICOES_VALIDAS.put(SagaStatus.RESERVED,
                EnumSet.of(SagaStatus.ANTIFRAUD_PENDING, SagaStatus.COMPENSATING, SagaStatus.FAILED));
        TRANSICOES_VALIDAS.put(SagaStatus.ANTIFRAUD_PENDING,
                EnumSet.of(SagaStatus.ANTIFRAUD_APPROVED, SagaStatus.ANTIFRAUD_REJECTED, SagaStatus.COMPENSATING,
                        SagaStatus.FAILED));
        TRANSICOES_VALIDAS.put(SagaStatus.ANTIFRAUD_APPROVED,
                EnumSet.of(SagaStatus.DEBITED, SagaStatus.COMPENSATING, SagaStatus.FAILED));
        TRANSICOES_VALIDAS.put(SagaStatus.ANTIFRAUD_REJECTED, EnumSet.of(SagaStatus.FAILED));
        TRANSICOES_VALIDAS.put(SagaStatus.DEBITED,
                EnumSet.of(SagaStatus.CREDITED, SagaStatus.COMPENSATING, SagaStatus.FAILED));
        TRANSICOES_VALIDAS.put(SagaStatus.CREDITED, EnumSet.of(SagaStatus.COMPLETED, SagaStatus.FAILED));
        // CREDITED: o crédito pode ter vencido a corrida com a compensação, e então a transferência aconteceu.
        TRANSICOES_VALIDAS.put(SagaStatus.COMPENSATING, EnumSet.of(SagaStatus.CREDITED, SagaStatus.FAILED));
        TRANSICOES_VALIDAS.put(SagaStatus.COMPLETED, EnumSet.noneOf(SagaStatus.class));
        TRANSICOES_VALIDAS.put(SagaStatus.FAILED, EnumSet.noneOf(SagaStatus.class));
    }

    public void transicionar(SagaInstance saga, SagaEvent evento) {
        SagaStatus estadoAtual = saga.getStatus();
        SagaStatus proximoEstado = evento.getProximoEstado();

        Set<SagaStatus> estadosPermitidos = TRANSICOES_VALIDAS.getOrDefault(estadoAtual, Set.of());
        if (!estadosPermitidos.contains(proximoEstado)) {
            throw new InvalidSagaTransitionException(estadoAtual, evento, proximoEstado);
        }

        saga.aplicarTransicao(proximoEstado, evento.name());
    }
}
