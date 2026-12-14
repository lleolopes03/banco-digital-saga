# Autenticação

[← Voltar ao README](../README.md)

`account-service`, `transfer-service` e `notification-service` exigem um JWT válido em toda rota
que não seja `/api/auth/**` ou `/actuator/health` (`SecurityConfig` de cada serviço).
`antifraud-service` continua sem autenticação — não expõe nenhum endpoint HTTP consumido pelo
frontend, só participa da saga via Kafka.

## Login, logout e blacklist

- **`POST /api/auth/login`** (só existe no `account-service`, dono da tabela `users`): recebe
  `email`/`senha`, valida a senha com BCrypt e devolve um JWT HS256 de **15 minutos** com claims
  `sub` (userId), `accountId` e `jti` (id único do token).
- **Limite de tentativas**: depois de 5 senhas erradas para o mesmo e-mail e IP em 15 minutos, o login responde `429` com
  `Retry-After`, mesmo com a senha certa. Um login certo zera a contagem. O IP entra na conta para que ninguém consiga
  bloquear o login de outra pessoa. **Atrás de um proxy** (Railway, nginx), configure
  `SERVER_FORWARD_HEADERS_STRATEGY=native` no `account-service`: sem isso todos aparecem com o IP do proxy, e errar a
  senha de alguém bloqueia também o dono. O limite não detém um ataque distribuído por muitos IPs.
- **E-mail inexistente** recebe a mesma resposta de senha errada, e o servidor confere um hash fictício para levar o mesmo
  tempo. Assim o login não revela quais e-mails estão cadastrados.
- **`POST /api/auth/logout`**: extrai o `jti` e a expiração do token recebido e grava
  `jwt:blacklist:<jti>` no Redis com TTL igual ao tempo de validade **restante** do token — a
  entrada some sozinha do Redis exatamente quando o token expiraria de qualquer forma.
- **`JwtAuthenticationFilter`** (duplicado em `account-service`, `transfer-service` e
  `notification-service`, mesma convenção de duplicação entre serviços já usada para
  `OutboxEvent`/`ProcessedEvent`): valida a assinatura do token e, antes de autorizar, confere se
  o `jti` está na blacklist do Redis. Os três serviços apontam para a mesma instância Redis
  (`docker-compose.yml`) e compartilham o segredo de assinatura via `JWT_SECRET`, então um logout
  feito no `account-service` também invalida o token nos outros dois imediatamente.
- **Com o Redis fora do ar** a API continua respondendo, com menos proteção: um token que já fez logout volta a ser aceito
  até expirar ou o Redis voltar, e os limites de login e de transferências deixam de valer. O logout responde erro,
  porque não há como revogar o token. Cada caso gera um aviso no log. Ver [Resiliência](resiliencia.md#redis-fora-do-ar).

## Autorização por conta

Todo endpoint escopado por conta valida que o `accountId` do token bate com o `accountId` da
requisição, devolvendo `403` caso contrário:

| Serviço | Endpoint | Conta verificada |
|---|---|---|
| account-service | `GET/POST /api/accounts/{id}...` (balance, deposits, statement, busca por id) | `{id}` da URL |
| transfer-service | `POST /api/transfers` | `accountOrigemId` do corpo |
| transfer-service | `GET /api/transfers/{id}` | conta de origem ou de destino da transferência |
| notification-service | `GET /api/notifications/{accountId}` | `{accountId}` da URL |

O WebSocket aplica a mesma regra do `GET /api/transfers/{id}` a cada assinatura. A `Idempotency-Key` também é por conta
de origem: duas contas podem usar a mesma chave sem que uma receba a transferência da outra.

## Próximos passos

- **Refresh token**: o sistema usa só um access token de 15 minutos, sem refresh — o usuário
  precisa logar de novo quando expirar. Ainda não implementado.
- **Signup**: não há endpoint de cadastro de usuário — `User` só é criado diretamente
  no banco (ver testes `*IT`). `POST /api/accounts` exige um JWT válido, mas não precisa ser de um
  usuário já vinculado àquela conta (abrir uma nova conta não tem `{accountId}` para validar
  contra).
