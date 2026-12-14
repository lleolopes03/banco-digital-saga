package com.bancodigital.transfer.infrastructure.websocket;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import com.bancodigital.transfer.domain.SagaInstance;
import java.math.BigDecimal;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

class SagaStatusPublisherTest {

    private final SimpMessagingTemplate messagingTemplate = mock(SimpMessagingTemplate.class);
    private final SagaStatusPublisher publisher = new SagaStatusPublisher(messagingTemplate);

    @Test
    void deveEnviarOStatusSomenteDepoisDoCommit() {
        SagaInstance saga = SagaInstance.iniciar(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                BigDecimal.TEN);
        TransactionSynchronizationManager.initSynchronization();
        try {
            publisher.publish(saga);
            verifyNoInteractions(messagingTemplate);

            TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);
            verify(messagingTemplate).convertAndSend(eq("/topic/transfers/" + saga.getId()), any(Object.class));
        } finally {
            TransactionSynchronizationManager.clearSynchronization();
        }
    }
}
