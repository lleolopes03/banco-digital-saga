package com.bancodigital.account.application;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.bancodigital.account.domain.InvalidCredentialsException;
import com.bancodigital.account.domain.User;
import com.bancodigital.account.infrastructure.persistence.UserRepository;
import com.bancodigital.account.infrastructure.security.JwtService;
import com.bancodigital.account.infrastructure.security.LoginAttemptLimiter;
import com.bancodigital.account.infrastructure.security.TokenBlacklistService;
import com.bancodigital.account.web.dto.LoginRequest;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;

class AuthServiceTest {

    private final UserRepository userRepository = mock(UserRepository.class);
    private final PasswordEncoder passwordEncoder = spy(new BCryptPasswordEncoder());
    private final AuthService authService = new AuthService(userRepository, passwordEncoder, mock(JwtService.class),
            mock(TokenBlacklistService.class), mock(LoginAttemptLimiter.class));

    /** Regressão: sem o BCrypt, a resposta para e-mail inexistente era muito mais rápida e o denunciava. */
    @Test
    void emailInexistenteDeveCustarOMesmoQueSenhaErrada() {
        when(userRepository.findByEmail("nao-existe@teste.com")).thenReturn(Optional.empty());

        assertThatThrownBy(() -> authService.login(new LoginRequest("nao-existe@teste.com", "qualquer"), "203.0.113.7"))
                .isInstanceOf(InvalidCredentialsException.class);

        // Mesmo custo (10) do hash de uma senha real.
        String custo = passwordEncoder.encode("outra").substring(0, 7);
        verify(passwordEncoder).matches(eq("qualquer"), argThat(hash -> hash.startsWith(custo)));
    }

    @Test
    void senhaErradaDeveSerRecusada() {
        User user = User.criar("maria@teste.com", passwordEncoder.encode("certa"), UUID.randomUUID());
        when(userRepository.findByEmail("maria@teste.com")).thenReturn(Optional.of(user));

        assertThatThrownBy(() -> authService.login(new LoginRequest("maria@teste.com", "errada"), "203.0.113.7"))
                .isInstanceOf(InvalidCredentialsException.class);
    }
}
