package com.bancodigital.transfer.infrastructure.websocket;

import com.bancodigital.transfer.domain.SagaInstance;
import com.bancodigital.transfer.infrastructure.persistence.SagaInstanceRepository;
import com.bancodigital.transfer.infrastructure.security.JwtService;
import com.bancodigital.transfer.infrastructure.security.TokenBlacklistService;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtException;
import java.util.UUID;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.MessagingException;
import org.springframework.messaging.simp.SimpMessageType;
import org.springframework.messaging.simp.stomp.StompCommand;
import org.springframework.messaging.simp.stomp.StompHeaderAccessor;
import org.springframework.messaging.support.ChannelInterceptor;
import org.springframework.messaging.support.MessageHeaderAccessor;
import org.springframework.stereotype.Component;

/**
 * Autentica o frame STOMP CONNECT (o handshake HTTP do WebSocket é público, pois o navegador não envia
 * Authorization nele) e autoriza cada SUBSCRIBE: só o dono da conta de origem ou de destino pode
 * assinar {@code /topic/transfers/{transferId}}.
 *
 * Qualquer outro destino é recusado, e não ignorado: o broker aceita curingas ({@code /topic/**}), que dariam acesso às
 * transferências de todos. Clientes também não publicam: o broker repassaria a mensagem aos assinantes como se fosse
 * um status legítimo.
 */
@Component
public class StompAuthChannelInterceptor implements ChannelInterceptor {

    private static final String AUTH_HEADER = "Authorization";
    private static final String BEARER_PREFIX = "Bearer ";
    private static final String TRANSFERS_TOPIC_PREFIX = "/topic/transfers/";

    private final JwtService jwtService;
    private final TokenBlacklistService tokenBlacklistService;
    private final SagaInstanceRepository sagaInstanceRepository;

    public StompAuthChannelInterceptor(JwtService jwtService, TokenBlacklistService tokenBlacklistService,
                                        SagaInstanceRepository sagaInstanceRepository) {
        this.jwtService = jwtService;
        this.tokenBlacklistService = tokenBlacklistService;
        this.sagaInstanceRepository = sagaInstanceRepository;
    }

    @Override
    public Message<?> preSend(Message<?> message, MessageChannel channel) {
        // getAccessor devolve o accessor mutável da mensagem; wrap() criaria outro e o Principal definido
        // no CONNECT se perderia antes do SUBSCRIBE.
        StompHeaderAccessor accessor = MessageHeaderAccessor.getAccessor(message, StompHeaderAccessor.class);

        if (StompCommand.CONNECT.equals(accessor.getCommand())) {
            accessor.setUser(autenticar(accessor));
        } else if (StompCommand.SUBSCRIBE.equals(accessor.getCommand())) {
            autorizarSubscricao(accessor);
        } else if (SimpMessageType.MESSAGE.equals(accessor.getMessageType())) {
            throw new MessagingException("Envio recusado: este canal é somente leitura.");
        }

        return message;
    }

    private StompPrincipal autenticar(StompHeaderAccessor accessor) {
        String header = accessor.getFirstNativeHeader(AUTH_HEADER);
        if (header == null || !header.startsWith(BEARER_PREFIX)) {
            throw new MessagingException("Token JWT ausente no CONNECT.");
        }

        String token = header.substring(BEARER_PREFIX.length());
        try {
            Claims claims = jwtService.validarEExtrairClaims(token);
            if (tokenBlacklistService.estaNaBlacklist(claims.getId())) {
                throw new MessagingException("Token invalidado por logout.");
            }
            return new StompPrincipal(jwtService.extrairAccountId(claims));
        } catch (JwtException | IllegalArgumentException ex) {
            throw new MessagingException("Token JWT inválido ou expirado.", ex);
        }
    }

    private static UUID extrairTransferId(String destination) {
        try {
            return UUID.fromString(destination.substring(TRANSFERS_TOPIC_PREFIX.length()));
        } catch (IllegalArgumentException ex) {
            throw new MessagingException("Assinatura recusada: destino não permitido.", ex);
        }
    }

    private void autorizarSubscricao(StompHeaderAccessor accessor) {
        String destination = accessor.getDestination();
        if (destination == null || !destination.startsWith(TRANSFERS_TOPIC_PREFIX)) {
            throw new MessagingException("Assinatura recusada: destino não permitido.");
        }

        if (!(accessor.getUser() instanceof StompPrincipal principal)) {
            throw new MessagingException("Assinatura recusada: usuário não autenticado.");
        }

        UUID transferId = extrairTransferId(destination);
        SagaInstance saga = sagaInstanceRepository.findById(transferId)
                .orElseThrow(() -> new MessagingException("Transferência não encontrada: " + transferId));

        UUID accountId = principal.accountId();
        if (!accountId.equals(saga.getAccountOrigemId()) && !accountId.equals(saga.getAccountDestinoId())) {
            throw new MessagingException("Assinatura recusada: transferência não pertence ao usuário autenticado.");
        }
    }
}
