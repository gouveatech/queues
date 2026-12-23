# GT-FRAMEWORK-039-QUEUES-AUDIT — Auditoria independente do Queues 0.1.0

> **Retomada**
> Feito e provado: 10 defeitos (F1–F10) reproduzidos, corrigidos e cobertos por regressões. A CI 51396238563 do SHA funcional `31da631` passou 12/12, incluindo MySQL 8.4, PostgreSQL 17 e Redis 7.4 reais.
> Decisões fechadas: o payload armazenado é imutável e as colunas/meta são autoritativas; quarentena `invalid`; `renew()` entrou no contrato; reserva em READ COMMITTED no MySQL; ACK após expiração continua recusado.
> Bloqueio: nenhum.
> Próximo passo: publicação P3/P4 (tag, GitHub Release, Packagist) por decisão do proprietário.

- **Agente:** Claudinho (Claude Code). O implementador original foi o Capivara (GT-FRAMEWORK-036-QUEUES).
- **HEAD auditado:** `d0ac5454c1f55c021511052b878b72da0f76c0c7` (CI 51386741002, 11/11).
- **SHA funcional:** `31da63159c9017130a54a0cf45f5be75ab904743` (CI 51396238563, 12/12).
- **SHA final:** o commit que publica este relatório e a documentação. A CI dele é a do HEAD final.
- **Veredito:** **APROVADO PARA RELEASE**.

## 1. Método

A auditoria partiu do código e dos testes existentes. As provas foram construídas de forma independente:

1. **Leitura integral** dos contratos e da implementação: `Message`, `Envelope`, codec, validação JSON, os três drivers, processador, dispatcher, middlewares, provider e integrações.
2. **Reprodução local** de cada suspeita com scripts e testes, em PHP 8.5.
3. **Contraprova:** as regressões novas rodaram contra uma cópia do código original (`d0ac545`). Elas falham ali e passam com a correção.
4. **Cenários compartilhados entre os drivers** (`tests/Support/DriverScenarios.php`). Cada cenário abre conexões independentes, então "outro worker" é de fato um segundo cliente. Os mesmos cenários rodam em SQLite (localmente e em toda a matriz) e em MySQL, PostgreSQL e Redis reais (na CI).
5. **Processos reais** com `proc_open`:
   - de 4 a 6 workers drenando a mesma fila;
   - um worker morto (TerminateProcess/SIGKILL) enquanto detém um lease;
   - um worker morto dentro da transação de reserva, logo depois de travar a linha.
6. **Interleavings determinísticos** com `HookPdo`, sem depender de tempo: um segundo worker reserva enquanto o primeiro está parado dentro da sua transação. O mesmo mecanismo injeta deadlocks e erros transitórios.

## 2. Defeitos encontrados e corrigidos

| ID | Severidade | Defeito | Reprodução | Correção | Regressão |
|---|---|---|---|---|---|
| F1 | Crítica | `reserve()` chamado com uma transação do chamador aberta na mesma conexão falhava e fazia `rollBack()` da transação do chamador. O `commit()` seguinte lançava "There is no active transaction", e o trabalho do chamador se perdia sem aviso. | Script local e `testCallerTransaction…` contra `d0ac545`. | A reserva recusa transação alheia aberta, com mensagem clara, e só desfaz o que ela mesma abriu. `enqueue()` continua participando da transação do chamador. | Cenário `scenarioCallerTransaction` em SQLite, MySQL e PostgreSQL. |
| F2 | Alta | Mensagens aceitas pelo construtor não voltavam do armazenamento. Payload com profundidade 15 a 16 dava "envelope is not valid JSON". Payload e metadata dentro dos limites próprios estouravam o limite de nós do envelope. Toda mensagem assim virava veneno. | Script local e `AuditBoundaryTest` contra `d0ac545`. | O envelope é decodificado com folga exata (dois níveis de invólucro, profundidade de escalar). Payload e metadata são revalidados por `Message` com os limites reais. | `AuditBoundaryTest` (profundidade, nós e bytes máximos). |
| F3 | Média | Datas antes de 1970 ou depois de 9999 eram aceitas, mas `fromMilliseconds` as recusava na leitura, criando outra mensagem-veneno. | Script local e `AuditBoundaryTest`. | `Timestamp` limita os valores a 1970-01-01..9999-12-31 nos dois sentidos, e `Message` e `Envelope` validam na construção. | `AuditBoundaryTest`. |
| F4 | Crítica | Uma única linha indecodificável travava a fila: toda `reserve()` lançava "invalid stored message". Como `recoverExpired()` também decodificava, um lease corrompido derrubava o `processNext()` de todas as filas. | `scenarioQuarantine…` contra `d0ac545`. | O payload gravado é imutável, e `attempt`/`available_at_ms` são autoritativos. Recuperação, retry, release e falha não decodificam JSON. Linha indecodificável, ou de outra mensagem ou fila, vai para a quarentena `invalid` e a reserva segue para a próxima. | `scenarioQuarantineOfCorruptMessages` nos 4 drivers. |
| F5 | Alta | Redis: os scripts Lua faziam `cjson.decode`/`encode` do envelope a cada reserva, recuperação e retry. O cjson usa 14 dígitos e números double, o que corrompia inteiros grandes e floats do payload. | `testRedisCjsonReencodingWouldCorruptNumbers` mostra o mecanismo no Redis 7.4 real. | Lua nunca decodifica JSON. Tentativa, prioridade e disponibilidade ficam no hash `meta`, e o payload é gravado uma vez pelo PHP. | `scenarioPayloadFidelityAcrossTransitions`, que cobre PHP_INT_MAX/MIN, 2^53+1, 0.1, 1e300, 1.0 e Unicode em todas as transições. |
| F6 | Média | Redis: um ID na fila pronta sem payload fazia a reserva devolver vazio sem removê-lo, travando a prioridade inteira. | `testRedisOrphansAndBrokenMetaNeverBlockTheQueue`. | Órfãos são removidos; meta inválida vai para o sorted set `invalid`. | Mesmo teste. |
| F7 | Alta | MySQL: o índice `ready_idx` não seguia o `ORDER BY` da reserva. O `FOR UPDATE SKIP LOCKED` ordenava todos os candidatos e travava cada um, e um segundo worker via a fila falsamente vazia. É a causa do flake da P1, contornado em `f1188bb` com 5 s de repetição. | `testLockedCandidateNeverMakesTheQueueLookEmpty` recria o índice da P1 e prova `[true, false]` no MySQL 8.4. | O índice passa a ser `(status, queue_name, priority DESC, available_at_ms, created_at_ms, message_id)`. A reserva no MySQL roda em READ COMMITTED, sem travas de intervalo. O `reserve_worker.php` voltou a uma única tentativa. | O mesmo teste (`[true, true]` em MySQL e PostgreSQL) e a concorrência de 2 processos sem repetição. |
| F8 | Média | PostgreSQL: um enqueue com chave idempotente duplicada dentro da transação do chamador abortava a transação inteira (25P02). | `testPostgresqlDuplicateInsertWouldAbortTheCallerTransaction` prova o mecanismo. | `ON CONFLICT DO NOTHING` em SQLite e PostgreSQL; no MySQL, captura de 23000. ID duplicado sem chave gera um erro explícito. | `scenarioCallerTransaction` e `scenarioIdempotencyAndDuplicates`. |
| F9 | Alta | Não havia renovação de lease: todo handler mais longo que o lease era entregue duas vezes, sem saída para o desenvolvedor. | Análise do contrato. | `QueueDriverInterface::renew()` nos três drivers e `JobContext::renewLease()` no processador. | `scenarioLeaseOwnership…` nos 4 drivers e `ProcessorAuditTest`. |
| F10 | Média | Deadlock, falha de serialização e banco ocupado não tinham retentativa nas transações internas. | `testDeadlocks…` contra `d0ac545`. | Até 3 tentativas para 40001/40P01, MySQL 1205/1213 e SQLite 5/6. Recuperação e retry manual viraram um único UPDATE guardado. | `testDeadlocksAndBusyDatabasesAreRetriedBoundedly`. |

Também corrigido: a recuperação do Redis só visitava as filas configuradas no processo. Agora há um registro persistido por namespace (`testRedisRecoveryCoversQueuesUnknownToTheProcess`). O Sync driver ganhou desempate por ID, como o PDO.

### Mudança de contrato público

`QueueDriverInterface::renew(Lease $lease, DateTimeImmutable $leaseUntil, DateTimeImmutable $now): Lease`.

- **Justificativa:** sem renovação, nenhuma aplicação consegue processar com segurança jobs mais longos que o lease (F9).
- **Impacto:** drivers próprios precisam implementar o método. A mudança entra antes da primeira release, então nenhuma versão publicada é afetada. Está documentada no CHANGELOG e em `docs/ARCHITECTURE.md`.

`JobContext` ganhou o parâmetro opcional `$leaseRenewer`, uma mudança compatível. O formato de armazenamento do Redis (hash `meta`, `invalid`, registro) e o índice do PDO também mudaram. Nada disso foi publicado, então não há migração a fazer.

## 3. Verificações que não indicaram defeito

- `Message`, `Envelope`, `Lease` e `FailureRecord` são imutáveis.
- `Lease` redige o token em `print_r`/`var_dump` e bloqueia `serialize`.
- Não há `unserialize`, `eval` nem instanciação de classe vinda do payload. Texto serializado de PHP continua sendo texto inerte (teste adversarial).
- O handler é escolhido por um registro explícito.
- Erros de banco e de Redis não expõem SQL, DSN, payload nem texto do servidor (verificado também nos erros injetados).
- Nomes de fila hostis (`../etc`, quebra de linha, `{tag}`, `:`, Unicode, 64 caracteres, vazio) são recusados em `Message`, `reserve`, `listFailed` e `retryFailed` nos 4 drivers.
- `TenantIdentity` tem tipos estritos.
- Tenant:
  - um tenant desconhecido falha fechado antes do handler;
  - o contexto é restaurado depois de uma exceção;
  - jobs sequenciais de tenants diferentes não vazam contexto;
  - duas Fibers intercaladas mantêm cada uma o seu tenant;
  - um job sem tenant não herda o escopo do chamador.
- A chave de idempotência considera o tipo do tenant.
- `ExponentialRetryPolicy`: o backoff e o jitter são determinísticos (teste existente).
- `NonRetryableJobExceptionInterface` vai direto para dead letter.
- Dependências: o consumidor limpo instala só `core` 0.1.0 e `psr/container` 2.0.2. Events 0.1.0, Multitenant 0.1.0, Persistence 0.2.0 e DataLayer 0.2.0 ficam só em dev. O Core não depende de Queues, então não há acoplamento circular.

## 4. Semântica de entrega comprovada

- **At-least-once:**
  - um worker morto com lease ativo não perde a mensagem: ela é recuperada e reentregue com `attempt = 2` (SQLite, MySQL, PostgreSQL e Redis);
  - um worker morto dentro da transação de reserva deixa a mensagem pronta e sem tentativa contada (SQLite, MySQL e PostgreSQL).
- **Sem duplicidade sem expiração:** 4 processos por 60 mensagens (SQLite, Ubuntu e Windows, PHP 8.1 a 8.5) e 6 processos por 120 mensagens (MySQL, PostgreSQL e Redis) entregaram cada mensagem exatamente uma vez.
- **Posse:**
  - ACK, renovação, release e dead-letter com token errado são recusados;
  - os mesmos atos depois da expiração, ou depois de outro worker recuperar a mensagem, também são;
  - um retry manual concorrente tem um único vencedor;
  - uma recuperação concorrente não se repete.
- **Relógios diferentes:** um worker com relógio adiantado recupera o lease antes da hora. Isso gera uma entrega extra, mas o dono antigo perde a posse, porque o token é limpo. A limitação está documentada.
- **Sem exactly-once.** A documentação separa a idempotência de enfileiramento (válida enquanto a mensagem existe e liberada no ACK) da idempotência dos efeitos de negócio, que é responsabilidade do handler.

## 5. afterCommit com Persistence real

Testado com o `PdoQueueDriver` real sobre o mesmo arquivo SQLite que o DataLayer/`TransactionManager` usa:

- **Commit:** a mensagem é despachada depois do commit, e nada é gravado antes dele.
- **Rollback:** nada é despachado.
- **Falha no próprio COMMIT** (FK diferida): nada é despachado e os dados de negócio são desfeitos.
- **Savepoint desfeito:** descarta só o seu despacho, e a ordem dos callbacks é a ordem de registro.
- **Falha no despacho depois do commit:** surge `AfterCommitException`, o commit de negócio permanece e a mensagem se perde. Isso documenta que afterCommit **não** é outbox.

A falha de conexão no despacho é coberta pelo mesmo caminho: um driver que lança `QueueDriverException` (tabela ausente) gera `AfterCommitException`.

## 6. Testes e asserções

| Suíte | Onde | Resultado |
|---|---|---|
| Unit + SQLite (`phpunit.xml.dist`) | Local, PHP 8.5.13 e 8.1.25 (Windows) | 45 testes, 310 asserções, OK nas duas versões |
| Unit + SQLite | CI: PHP 8.1, 8.2, 8.3, 8.4 e 8.5 × Ubuntu e Windows | 10/10 jobs verdes, com processos reais em todos |
| Integração real (`phpunit.integration.xml.dist`, `failOnSkipped`) | CI: MySQL 8.4, PostgreSQL 17, Redis 7.4 | 16 testes, verde. A execução anterior, com 1 erro corrigido depois, registrou 430 asserções |

Antes da auditoria, a base tinha 22 testes e 75 asserções na suíte padrão.

## 7. Qualidade

- **`composer validate --strict`:** OK.
- **Lint:** 80 arquivos PHP, sem erro.
- **PHPStan nível máximo, sem baseline:** 0 erros.
- **`composer audit`:** online e `--locked`, sem advisories.
- **Exemplo:** `examples/basic.php` executa.
- **Consumidor mínimo limpo:** instalado por repositório path. Opera PDO SQLite e Sync, incluindo `renew()` e fidelidade de PHP_INT_MAX, com o autoload padrão e com `--classmap-authoritative`.
- **Code Audit (`scan --changed`):** 0 achados.
- **git-meta (`origin/main..HEAD`):** 0 achados.
- **CI:** ganhou o job de Code Audit e git-meta (gtaudit v1.1.0, histórico completo, `.gtaudit-policy.json`), além de `timeout-minutes` nos jobs.

### Matriz CI

| Execução | SHA | Resultado |
|---|---|---|
| 51394825541 | `59d38c8` | 11/12. A integração falhou só na sonda de candidato bloqueado no MySQL: espera por trava de intervalo do REPEATABLE READ. |
| 51396238563 | `31da631` (funcional) | **12/12**: qualidade em PHP 8.1 a 8.5 × Ubuntu e Windows, integração real e Code Audit com git-meta |

## 8. Limitações reais (não são defeitos corrigíveis nesta missão)

- **Ambiente:**
  - MySQL, PostgreSQL e Redis foram provados só na CI, em Ubuntu e PHP 8.5. A máquina local só tem MariaDB 10.4, sem `SKIP LOCKED`, e não tem PostgreSQL, Redis nem a extensão redis.
  - Redis Cluster não foi testado; foi usado um nó único. O hash tag por fila foi apenas revisado no código.
- **Reconexão:** o driver não reconecta. A perda de conexão vira `QueueDriverException`, e recriar a conexão cabe ao laço do worker, que é o componente Workers e fica fora do escopo.
- **Transação compartilhada:** o DataLayer não expõe o PDO, então uma fila PDO não compartilha a transação de negócio. Para isso existe o `AfterCommitDispatcher`, que não é outbox.
- **Expiração e relógio:**
  - um ACK depois da expiração é recusado mesmo que ninguém tenha pego a mensagem, porque o prazo é rígido;
  - um relógio adiantado causa entregas extras.
- **Linhas em quarentena:** não há API de listagem; a inspeção é por SQL ou Redis.
- **Ordem:** dentro da mesma prioridade e do mesmo milissegundo de disponibilidade, o PDO desempata por criação e ID e o Redis por ID. FIFO estrito não é garantido.
- **Volume no Redis:** a recuperação trata até 1000 leases expirados por fila a cada chamada, e as chamadas seguintes continuam.
- **Proprietário NTFS** dos arquivos criados: não verificado. Não observei nenhuma anomalia de permissão.

## 9. Arquivos

**Código:**
- `src/Driver/PdoQueueDriver.php`, `src/Driver/PdoQueueSchema.php`, `src/Driver/RedisQueueDriver.php`, `src/Driver/SyncQueueDriver.php`
- `src/Contract/QueueDriverInterface.php`, `src/JobContext.php`, `src/QueueProcessor.php`
- `src/Message.php`, `src/Envelope.php`, `src/Timestamp.php`, `src/Validation/JsonData.php`, `src/Codec/EnvelopeCodec.php`

**Testes:**
- `tests/Support/DriverScenarios.php`, `tests/Support/ProcessWorkers.php`, `tests/Support/queue_worker.php`, `tests/Support/HookPdo.php`
- `tests/Sqlite/SqliteAuditTest.php`, `tests/Integration/PersistentDriversAuditTest.php`
- `tests/Unit/AuditBoundaryTest.php`, `tests/Unit/ProcessorAuditTest.php`
- Ajustados: `tests/Sqlite/PdoQueueDriverTest.php` (a corrupção agora é quarentena), `tests/Unit/QueueProcessorTest.php` e `tests/Integration/reserve_worker.php`

**CI e configuração:** `.github/workflows/ci.yml`, `.gtaudit-policy.json`, `.gitattributes`

**Documentação:** `README.md`, `SECURITY.md`, `CHANGELOG.md`, `llms.txt`, `docs/ARCHITECTURE.md`, `docs/THREAT-MODEL.md`, `docs/ai/README.md` e este relatório.

**Fora do escopo:** não houve tag, GitHub Release, Packagist, mudança em produção, outros pacotes nem Workers, Scheduler ou Notifications.

## 10. Veredito

**APROVADO PARA RELEASE.**

- Todos os defeitos corrigíveis encontrados foram reproduzidos, corrigidos e cobertos por regressões nos quatro backends.
- A matriz completa está verde no SHA funcional.
- As limitações restantes são de ambiente ou de escopo, e estão documentadas.

O próximo passo é encaminhar o pacote à etapa de publicação pública P3/P4.
