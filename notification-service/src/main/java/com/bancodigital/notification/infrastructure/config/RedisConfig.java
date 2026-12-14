package com.bancodigital.notification.infrastructure.config;

import io.lettuce.core.ClientOptions.DisconnectedBehavior;
import org.springframework.boot.data.redis.autoconfigure.LettuceClientOptionsBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Sem conexão com o Redis, recusa o comando na hora. O padrão do Lettuce é enfileirá-lo até o timeout (2 s), e cada
 * requisição esperaria isso uma ou mais vezes, embora o serviço saiba funcionar sem o Redis.
 */
@Configuration(proxyBeanMethods = false)
public class RedisConfig {

    @Bean
    LettuceClientOptionsBuilderCustomizer recusarComandosSemConexao() {
        return options -> options.disconnectedBehavior(DisconnectedBehavior.REJECT_COMMANDS);
    }
}
