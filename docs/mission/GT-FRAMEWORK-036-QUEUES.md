# GT-FRAMEWORK-036-QUEUES — Relatório P1

## Retomada
Feito e provado: candidato P1 `0.1.0` implementado, validado localmente e aprovado no CI integral `51385576081`.
Decisões fechadas: drivers Sync, PDO e Redis; entrega persistente at-least-once; tenants e idempotência permanecem explícitos.
Bloqueio atual: nenhum para o marco P1; a auditoria independente continua pendente.
Próximo passo: aguardar a auditoria independente; tag, GitHub Release e Packagist ficam para etapa autorizada posterior.

## Escopo entregue

O repositório `gouveatech/queues` entrega a infraestrutura de filas para o marco P1, candidata à versão `0.1.0`, sob MIT e com suporte declarado a PHP `>=8.1 <8.6`. A missão não cria pacotes Workers, Scheduler ou Notifications e não publica tag, GitHub Release nem versão no Packagist.

## Contratos e arquitetura

Contratos públicos tipados implementados:

- `Message`, `Envelope` e `TenantIdentity` para mensagem imutável, envelope e identidade explícita de tenant.
- `JobHandlerInterface`, `QueueInterface`, `QueueDriverInterface` e `HandlerResolverInterface`.
- `RetryPolicyInterface`, `FailedQueueInterface`, `JobMiddlewareInterface`, `ClockInterface` e interfaces auxiliares de jitter, observação e integração de tenant.
- `Dispatcher`, `QueueProcessor`, `QueuesServiceProvider`, registro explícito de handlers e resolução de serviços pelo container dentro do `CoreExecutionMiddleware`/`ExecutionScope`.
- Integrações opcionais com Events, Multitenant e Persistence, incluindo despacho após commit.

Decisões técnicas:

- Sync executa imediatamente e não apresenta persistência simulada.
- PDO dá suporte a SQLite, MySQL e PostgreSQL, com schema instalável, parâmetros vinculados, reserva atômica, prazo de lease, token de ownership, recuperação de reservas expiradas, retry e dead-letter. A reserva usa `BEGIN IMMEDIATE` no SQLite e `FOR UPDATE SKIP LOCKED` nos bancos que oferecem essa operação.
- Redis usa transições Lua atômicas, namespace/hash tag de fila e lease token. Para recuperação de leases vencidos, os nomes das filas precisam estar configurados pelo consumidor.
- Drivers persistentes oferecem semântica at-least-once. Uma falha entre efeito do handler e confirmação pode causar repetição; não há promessa de exactly-once nem outbox transacional.
- Envelopes são JSON validados, com limites de tamanho, profundidade, nós e tipos. Payload não instancia classes. Idempotência é opcional e delimitada pela fila e pela identidade tipada do tenant.
- Retries usam limite configurável, backoff exponencial, jitter injetável e relógio injetável. Registros de falha não persistem mensagem de exceção nem payload sensível.
- Tenant vindo da mensagem é validado antes do handler. O contexto é restaurado após exceções; mensagens sem tenant não herdam implicitamente o tenant ativo do chamador.
- O callback afterCommit só despacha após commit. Rollback descarta callbacks conforme a semântica de transações aninhadas do Persistence; uma falha depois do commit é propagada como falha de despacho observável e não desfaz o commit.

## Dependências

Dependências runtime estáveis declaradas em `composer.json`:

- PHP `>=8.1 <8.6`.
- `gouveatech/core ^0.1.0`.
- `psr/container ^2.0`.

PDO, drivers PDO de banco e `ext-redis` são opcionais por driver e aparecem em `suggest`; não são requisitos gerais do pacote. Events, Multitenant e Persistence também são integrações opcionais. Dependências de desenvolvimento incluem PHPUnit 10.5, PHPStan 2.1 e os pacotes opcionais de integração.

## Evidências de validação

Validações locais registradas no candidato funcional:

- `composer run check`: aprovado; inclui `composer validate --strict`, lint de 72 arquivos PHP, PHPUnit (`22 tests`, `75 assertions`), PHPStan no nível máximo sem baseline, `composer audit --locked` online e execução do exemplo básico.
- Autoload PSR-4 padrão e classmap autoritativo: aprovados; o exemplo básico também executou após `composer install --no-dev`.
- Integração SQLite/afterCommit: 3 testes passaram, cobrindo commit, rollback, rollback aninhado e falha de despacho após commit.
- Code Audit `scan --changed`: 87 arquivos verificados, zero achados.
- Code Audit `git-meta` do commit inicial (`HEAD`, usado porque o remoto estava vazio antes do push): 1 commit, zero achados.

CI integral do commit funcional `86079e180408324a320fe709afe1ff64a1d64bf0`:

- Workflow [Queues CI — execução 51383048535](https://github.com/gouveatech/queues/actions/runs/51383048535): concluído com sucesso, 11/11 jobs verdes.
- Matriz de qualidade: PHP 8.1, 8.2, 8.3, 8.4 e 8.5 em Ubuntu e Windows (10 combinações), todas aprovadas.
- Job de serviços persistentes: MySQL 8.4, PostgreSQL 17 e Redis 7.4 reais; quality checks e testes de integração aprovados.
- Os testes de integração exercitam ciclo de vida dos três drivers persistentes e usam processos PHP concorrentes com barreira para comprovar reservas distintas sem duplicidade de lease.
- A primeira tentativa do job integrado na execução `51383923947` recebeu uma resposta vazia de um worker MySQL durante uma consulta `SKIP LOCKED`; o rerun passou. O worker de teste foi ajustado no commit `f1188bbe439e123a17769fedb637c72407c4f616` para repetir uma reserva vazia por até 5 segundos e continuar exigindo que os dois processos obtenham IDs distintos. O CI integral `51385576081` passou após esse ajuste.

## Limitações e estado de publicação

- O marco concluído é o candidato P1 funcional. A auditoria independente está pendente.
- Não há tag nem GitHub Release; a versão não foi cadastrada/publicada no Packagist, conforme o escopo da missão.
- Exactly-once e outbox transacional não são oferecidos. Consumidores devem tornar handlers seguros para repetição e configurar filas Redis que precisam de recuperação de lease.
- Não há homologação de aplicação consumidora nem validação em produção nesta missão.

## Identificação Git

- SHA funcional e CI integral: `86079e180408324a320fe709afe1ff64a1d64bf0`.
- SHA do ajuste do harness concorrente e CI final: `f1188bbe439e123a17769fedb637c72407c4f616` (`51385576081`, 11/11 jobs verdes).
- O primeiro push criou `main` no remoto vazio, sem force push.
- CI do primeiro commit documental `0cfe227f31b49c390dfe1c1eb94496908fa32795`: execução `51386198916`, com 11/11 jobs verdes.
