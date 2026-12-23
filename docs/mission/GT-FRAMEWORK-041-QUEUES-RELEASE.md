# GT-FRAMEWORK-041-QUEUES-RELEASE — Publicação e homologação pública do Queues 0.1.0

> **Retomada**
> Feito e provado: `v0.1.0` foi publicada (tag anotada, GitHub Release com ZIP e SHA-256, Packagist). A suíte auditada da tag passou contra o pacote baixado do Packagist: PHP 8.1–8.5 em Ubuntu e Windows, mais MySQL 8.4, PostgreSQL 17 e Redis 7.4 reais (run 51402823642, 11/11). Consumidor público: 25 verificações no núcleo e 28 com as integrações opcionais.
> Decisões fechadas: o pacote foi cadastrado no Packagist pela conta do proprietário, no formulário oficial. Nenhum arquivo funcional mudou depois de `31da631`.
> Bloqueio: a atualização do catálogo ADM depende da reserva do Capivara (missão 040) sobre o arquivo; ver a seção 9.
> Próximo passo: registrar a seção do Queues no catálogo quando a reserva for liberada e configurar o hook GitHub→Packagist (ação do proprietário).

## 1. Referências

| Item | Valor |
|---|---|
| Auditoria | GT-FRAMEWORK-039-QUEUES-AUDIT (APROVADO PARA RELEASE) |
| SHA funcional aprovado | `31da63159c9017130a54a0cf45f5be75ab904743` |
| HEAD auditado | `57185bb85d8c9898d5bb44d47197e7fc4acc3946` (CI 51397519235, 12/12) |
| Commit da tag e da release | `55edf7a01114885d0e722a3f56b789d706ac157a` (`docs(release): prepare queues v0.1.0`) |
| Objeto da tag anotada `v0.1.0` | `82297ebae3d8793ccf89b5b064b33d3abf16531f`; tagger Angelo Gouvea `<256850759+angelogouvea-lab@users.noreply.github.com>` |
| Workflow de release | `83715ac` (`.github/workflows/release.yml`) |
| Regressão do pacote distribuído | `ad4a1ba` (`.github/workflows/published.yml`) |

O preflight confirmou o seguinte:

- HEAD sincronizado com `origin/main`, árvore limpa e nenhuma tag anterior.
- `git diff 31da631 55edf7a -- composer.json composer.lock src examples tests scripts phpunit*.xml.dist phpstan.neon.dist` vazio. O workflow de release repete essa verificação antes de publicar.
- Licença MIT, PHP `>=8.1 <8.6`, dependências runtime `gouveatech/core ^0.1.0` e `psr/container ^2.0`.
- `.gitattributes` exclui do pacote testes, configurações de CI, ferramentas e `docs/mission`.
- Contratos preservados:
  - `QueueDriverInterface::renew()` e `JobContext::renewLease()`;
  - drivers Sync, PDO e Redis;
  - quarentena;
  - meta do Redis separada do JSON;
  - índice PDO e READ COMMITTED no MySQL;
  - `ON CONFLICT` no PostgreSQL;
  - retentativas;
  - semântica at-least-once, sem exactly-once;
  - afterCommit documentado como não sendo outbox (README, ARCHITECTURE, THREAT-MODEL e notas de release).

O commit de preparo alterou só `README.md` (status e instalação), `CHANGELOG.md` (data e link), `llms.txt` e o novo `docs/RELEASE-NOTES-v0.1.0.md`.

## 2. GitHub Release

| Item | Valor |
|---|---|
| Endereço | <https://github.com/gouveatech/queues/releases/tag/v0.1.0> (estável, sem draft nem prerelease) |
| Publicação | workflow oficial `Stable release`, run 51401243415, disparado pela CI verde 51400988350 (12/12) e autenticado com `GITHUB_TOKEN` |
| Pré-condições verificadas pelo workflow | tag anotada, alvo `55edf7a`, ancestral do commit testado e conteúdo funcional idêntico ao SHA aprovado |
| ZIP | `gouveatech-queues-v0.1.0.zip`, 66.030 bytes |
| SHA-256 do ZIP | `06b6a22d6486d62413d0bf10c8cf5ce65ff12424c7716d2d2f0eef2a510db11b` |
| Checksum publicado | `gouveatech-queues-v0.1.0.zip.sha256` (95 bytes), conferido com `sha256sum -c`: OK |
| Conteúdo | 67 arquivos, comparados por SHA-256 com `git archive v0.1.0`: 0 divergências e nenhum teste no pacote |

As execuções seguintes do workflow encontraram a release existente e não a alteraram (run 51403105140).

**Segurança da publicação:**
- Nenhum PAT foi usado e nenhum segredo foi exposto.
- Não houve push forçado.
- A tag e a release não foram sobrescritas.

## 3. Packagist

- **Situação inicial:** o pacote não existia. `packages/gouveatech/queues.json` e `p2` respondiam 404.
- **Cadastro:** feito pelo formulário oficial `packagist.org/packages/submit`, com a sessão da conta do proprietário (`angelogouvea`) e a URL `https://github.com/gouveatech/queues`. O Packagist reconheceu o nome `gouveatech/queues`, a partir do `composer.json`. Os nomes parecidos que ele listou (`*/queues`) são pacotes de terceiros, não forks deste.
- **Indexação:** `https://repo.packagist.org/p2/gouveatech/queues.json` publica `v0.1.0`, com `require` igual ao do repositório.
  - `source.reference`: `55edf7a01114885d0e722a3f56b789d706ac157a`
  - `dist.reference`: `55edf7a01114885d0e722a3f56b789d706ac157a`
  - `dist.url`: `https://api.github.com/repos/gouveatech/queues/zipball/55edf7a01114885d0e722a3f56b789d706ac157a`
- **Atualização automática:** o Packagist avisa que o pacote não tem atualização automática, porque o hook GitHub→Packagist não está configurado. Isso não afeta a v0.1.0, que já está indexada. Configurar o hook é uma ação do proprietário, na integração GitHub do Packagist, e fica para as próximas versões.

## 4. Consumidor público

**Projeto descartável:** só `"require": {"gouveatech/queues": "0.1.0"}`, sem repositórios path, aliases, VCS nem versões dev.

- **Resolução:** `core` v0.1.0, `queues` v0.1.0 e `psr/container` 2.0.2. Não há pacotes dev nem dependência circular.
- **Lock:** `source.reference` e `dist.reference` do `queues` são `55edf7a` (o commit da tag).
- **ZIP dist baixado pelo Composer do Packagist:** 66.204 bytes, SHA-256 `ab71d9fae849148dd57985e771e1e7738d8981fcbed4ab86308a8a74de7243dc`. É o zipball do GitHub e, por isso, difere em bytes do ZIP da Release.
- **Integridade:** os 67 arquivos instalados em `vendor/gouveatech/queues` são idênticos aos da tag por SHA-256.
- **Validação e auditoria:** `composer validate --strict` aprovado no consumidor e no `composer.json` instalado. `composer audit` online sem advisories.

**Smoke do pacote instalado**, com dados sintéticos:

- **Núcleo:** 25 verificações, aprovadas com o autoload padrão e com `--classmap-authoritative`.
  - mensagem imutável; objetos e nomes de fila hostis recusados; round trip exato do envelope;
  - dispatch pelo provider com Sync;
  - retry com backoff; dead letter;
  - `renewLease` mantendo vivo um job de 24 s com lease de 10 s;
  - tenant sem middleware falhando fechado; idempotência por tipo de tenant.
  - No PDO SQLite:
    - reserva, posse e ACK com token errado recusado;
    - `renew` adiando a recuperação; release respeitando o backoff;
    - recuperação para dead letter, `retryFailed` e ACK;
    - quarentena de linha corrompida sem travar a fila;
    - duplicata idempotente;
    - reserva recusando a transação do chamador e mantendo-a aberta;
    - números exatos (PHP_INT_MAX, 1e300).
- **Com as integrações opcionais** (`gouveatech/multitenant` 0.1.0 e `gouveatech/persistence` 0.2.0, também do Packagist): 28 verificações, em PHP 8.5 nos dois modos de autoload e em PHP 8.1. As três extras são:
  - isolamento de tenant em Fibers intercaladas;
  - afterCommit despachando só trabalho confirmado;
  - afterCommit não sendo outbox: o commit permanece e a falha é relatada.

## 5. Regressão dos drivers sobre o código distribuído

O workflow `Published package regression` (`.github/workflows/published.yml`) faz o seguinte, sem reimplementar nenhum cenário:

1. Faz checkout da tag `v0.1.0`, usada só para os testes e configurações.
2. Instala `gouveatech/queues:0.1.0` do Packagist num consumidor limpo.
3. Confere que a versão e as referências são `55edf7a` e que `vendor/gouveatech/queues/src` é idêntico ao `src` da tag.
4. Roda a suíte auditada na missão 039 contra o pacote em `vendor/`, com `--fail-on-skipped`.

| Run | Jobs | Escopo |
|---|---|---|
| 51402823642 | **11/11** | Unit + SQLite (incluindo processos reais e workers mortos) em PHP 8.1–8.5 × Ubuntu e Windows, com o autoload padrão e com o autoritativo; MySQL 8.4, PostgreSQL 17 e Redis 7.4 reais com a suíte de integração completa |

Ficaram cobertos:

- concorrência com vários processos;
- morte de worker com lease e dentro da transação;
- recuperação de leases e ausência de perda;
- integridade de payload em todas as transições;
- posse do lease, retries, dead letter e quarentena;
- `renew()` nos quatro backends;
- reprodução do índice legado no MySQL;
- `ON CONFLICT` no PostgreSQL;
- órfãos e registro de filas no Redis.

Localmente, a mesma montagem (testes da tag contra o pacote do Packagist, em PHP 8.5) deu 45 testes e 310 asserções.

## 6. CI e qualidade do código publicado

- **CI da release (51400988350, 12/12):**
  - PHP 8.1–8.5 em Ubuntu e Windows: `composer validate --strict`, lint de todos os arquivos PHP, PHPUnit, PHPStan no nível máximo sem baseline, `composer audit` e exemplo;
  - integração real com MySQL, PostgreSQL e Redis;
  - Code Audit com git-meta.
- **CI do HEAD do workflow de regressão (51402823686):** 12/12.
- **Code Audit local** (`scan --changed`) e **git-meta** (`origin/main..HEAD`) antes de cada push: 0 achados.
- Nenhum teste obrigatório foi pulado.

## 7. Inventário dos artefatos

| Artefato | Localização | Integridade |
|---|---|---|
| Tag anotada | `refs/tags/v0.1.0` → objeto `82297eb` → `55edf7a` | assinatura do tagger autorizada |
| ZIP da Release | `releases/download/v0.1.0/gouveatech-queues-v0.1.0.zip` | SHA-256 `06b6a22d…db11b`, 67 arquivos iguais à tag |
| Checksum | `releases/download/v0.1.0/gouveatech-queues-v0.1.0.zip.sha256` | confere com o ZIP |
| Dist do Packagist | zipball `55edf7a` | SHA-256 `ab71d9fa…243dc`, 67 arquivos iguais à tag |
| Notas de release | `docs/RELEASE-NOTES-v0.1.0.md` na tag | publicadas como corpo da Release |

## 8. Limitações

- **Bancos em CI:** MySQL, PostgreSQL e Redis foram provados só na CI (Ubuntu, PHP 8.5). A máquina local não tem esses serviços; só MariaDB 10.4, sem `SKIP LOCKED`.
- **Redis Cluster:** não testado.
- **Ferramenta local:** o Composer local avisa que está desatualizado. Isso não interferiu na resolução pública nem na auditoria online.
- **Packagist:** sem hook de atualização automática (seção 3).
- **Limitações funcionais da auditoria 039, que continuam valendo:**
  - entrega at-least-once, sem exactly-once;
  - afterCommit não é outbox;
  - o driver não reconecta;
  - a quarentena não tem API de listagem;
  - um relógio adiantado causa entregas extras.
- **Proprietário NTFS** dos arquivos criados: não verificado. Não observei nenhuma anomalia de permissão.

## 9. Catálogo ADM

O arquivo `docs/inventario/CATALOGO-APLICATIVOS-GOUVEATECH.md` estava reservado pelo Capivara (missão GT-FRAMEWORK-040-UI-LIVE-RELEASE, de 23/12 15:00 até 24/12 03:00). Pelo protocolo, não editei por cima. O registro do Queues entra no catálogo em commit próprio do ADM, depois que a reserva for liberada.

## 10. Veredito

**Queues 0.1.0 PUBLICADO E HOMOLOGADO PELO PACKAGIST.** A tag, a Release, o Packagist e a regressão completa sobre o código distribuído correspondem exatamente ao candidato auditado.
