package com.bancodigital.account.application;

import com.bancodigital.account.domain.InvalidCredentialsException;
import com.bancodigital.account.domain.User;
import com.bancodigital.account.infrastructure.persistence.UserRepository;
import com.bancodigital.account.infrastructure.security.JwtService;
import com.bancodigital.account.infrastructure.security.LoginAttemptLimiter;
import com.bancodigital.account.infrastructure.security.TokenBlacklistService;
import com.bancodigital.account.web.dto.LoginRequest;
import com.bancodigital.account.web.dto.LoginResponse;
import io.jsonwebtoken.Claims;
import java.time.Duration;
import java.time.Instant;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;

@Service
public class AuthService {

    private final UserRepository userRepository;
    private final PasswordEncoder passwordEncoder;
    private final JwtService jwtService;
    private final TokenBlacklistService tokenBlacklistService;
    private final LoginAttemptLimiter loginAttemptLimiter;
    // O BCrypt domina o tempo do login: sem conferir um hash também quando o e-mail não existe, a resposta mais rápida
    // revelaria quais e-mails estão cadastrados.
    private final String hashParaEmailInexistente;

    public AuthService(UserRepository userRepository, PasswordEncoder passwordEncoder, JwtService jwtService,
                        TokenBlacklistService tokenBlacklistService, LoginAttemptLimiter loginAttemptLimiter) {
        this.userRepository = userRepository;
        this.passwordEncoder = passwordEncoder;
        this.jwtService = jwtService;
        this.tokenBlacklistService = tokenBlacklistService;
        this.loginAttemptLimiter = loginAttemptLimiter;
        this.hashParaEmailInexistente = passwordEncoder.encode("senha-que-nao-pertence-a-ninguem");
    }

    public LoginResponse login(LoginRequest request, String ip) {
        loginAttemptLimiter.registrarTentativa(request.email(), ip);
        User user = userRepository.findByEmail(request.email()).orElse(null);
        boolean senhaConfere = passwordEncoder.matches(request.senha(),
                user == null ? hashParaEmailInexistente : user.getPasswordHash());
        if (user == null || !senhaConfere) {
            throw new InvalidCredentialsException();
        }
        loginAttemptLimiter.zerar(request.email(), ip);

        String token = jwtService.gerarToken(user.getId(), user.getAccountId());
        return new LoginResponse(token, user.getAccountId(), jwtService.expiration().toSeconds());
    }

    /*
     * Blacklist só o JTI, com TTL igual ao tempo de validade restante do token: assim a entrada
     * some do Redis sozinha no exato momento em que o token expiraria de qualquer forma, sem
     * precisar de faxina manual.
     */
    public void logout(String token) {
        Claims claims = jwtService.validarEExtrairClaims(token);
        Duration ttlRestante = Duration.between(Instant.now(), claims.getExpiration().toInstant());
        tokenBlacklistService.blacklist(claims.getId(), ttlRestante);
    }
}
