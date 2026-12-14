package com.bancodigital.transfer.infrastructure.websocket;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.bancodigital.transfer.domain.SagaInstance;
import com.bancodigital.transfer.infrastructure.persistence.SagaInstanceRepository;
import com.bancodigital.transfer.infrastructure.security.JwtService;
import com.bancodigital.transfer.infrastructure.security.TokenBlacklistService;
import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.MessagingException;
import org.springframework.messaging.simp.stomp.StompCommand;
import org.springframework.messaging.simp.stomp.StompHeaderAccessor;
import org.springframework.messaging.support.MessageBuilder;

class StompAuthChannelInterceptorTest {

    private final SagaInstanceRepository sagaInstanceRepository = mock(SagaInstanceRepository.class);
    private final MessageChannel canal = mock(MessageChannel.class);
    private final StompAuthChannelInterceptor interceptor = new StompAuthChannelInterceptor(mock(JwtService.class),
            mock(TokenBlacklistService.class), sagaInstanceRepository);
    private final SagaInstance saga = SagaInstance.iniciar(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
            BigDecimal.TEN);
    private final String topico = "/topic/transfers/" + saga.getId();

    @BeforeEach
    void setUp() {
        when(sagaInstanceRepository.findById(saga.getId())).thenReturn(Optional.of(saga));
    }

    private static Message<byte[]> frame(StompCommand comando, String destino, UUID accountId) {
        StompHeaderAccessor accessor = StompHeaderAccessor.create(comando);
        accessor.setLeaveMutable(true);
        accessor.setDestination(destino);
        accessor.setUser(new StompPrincipal(accountId));
        return MessageBuilder.createMessage(new byte[0], accessor.getMessageHeaders());
    }

    @Test
    void deveAceitarAssinaturaDaOrigemEDoDestino() {
        assertThatCode(() -> {
            interceptor.preSend(frame(StompCommand.SUBSCRIBE, topico, saga.getAccountOrigemId()), canal);
            interceptor.preSend(frame(StompCommand.SUBSCRIBE, topico, saga.getAccountDestinoId()), canal);
        }).doesNotThrowAnyException();
    }

    @Test
    void deveRecusarAssinaturaDeTerceiro() {
        assertThatThrownBy(() -> interceptor.preSend(
                frame(StompCommand.SUBSCRIBE, topico, UUID.randomUUID()), canal)).isInstanceOf(MessagingException.class);
    }

    /** Regressão: só o prefixo exato era verificado, e um curinga dava acesso às transferências de todos. */
    @ParameterizedTest
    @ValueSource(strings = {"/topic/**", "/topic/*/*", "/**", "/topic/transfers/*", "/topic/transfers/**", "/topic/outro"})
    void deveRecusarCuringasEOutrosDestinos(String destino) {
        assertThatThrownBy(() -> interceptor.preSend(
                frame(StompCommand.SUBSCRIBE, destino, saga.getAccountOrigemId()), canal))
                .isInstanceOf(MessagingException.class);
    }

    /** Regressão: um cliente podia publicar um status falso no tópico; nem o dono da transferência pode. */
    @ParameterizedTest
    @EnumSource(value = StompCommand.class, names = {"SEND", "MESSAGE"})
    void deveRecusarPublicacaoDeClientes(StompCommand comando) {
        assertThatThrownBy(() -> interceptor.preSend(frame(comando, topico, saga.getAccountOrigemId()), canal))
                .isInstanceOf(MessagingException.class);
    }

    @ParameterizedTest
    @EnumSource(value = StompCommand.class, names = {"UNSUBSCRIBE", "DISCONNECT"})
    void deveDeixarPassarOsDemaisFrames(StompCommand comando) {
        assertThatCode(() -> interceptor.preSend(frame(comando, null, saga.getAccountOrigemId()), canal))
                .doesNotThrowAnyException();
    }
}
