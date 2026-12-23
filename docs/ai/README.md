# Guidance for AI coding agents

Read the root `AGENTS.md` and GouveaTech's operational protocol before making changes. Confirm the actual repository, branch, remote state, dirty paths and active reservations. Never stage or commit unrelated changes.

Keep changes inside the authorized mission scope. Use explicit handler registry names; never add payload-driven class creation or PHP object deserialization. Preserve Core's independence from Queues. Optional package bridges belong under `src/Integration/` and must not become required runtime dependencies.

For driver changes, keep enqueue, reserve, ownership checks, ack, retry and dead-letter transitions atomic for each backend. Test with the real backend in CI; mocks alone do not prove database or Redis semantics. State at-least-once behavior plainly and never claim exactly-once delivery. Lua must never decode or re-encode payload JSON, and no transition except reservation may decode a stored payload. Add every new behavior to `tests/Support/DriverScenarios.php` so it runs on SQLite, MySQL, PostgreSQL and Redis.

For tenancy, resolve the typed identity through the configured registry on every delivery and use Fiber-local scope APIs. Test cleanup on success, exception and concurrent Fiber execution. A tenant ID is not authorization.

Before finishing, run Composer validation, lint, PHPUnit, PHPStan at max level, Composer audit, and executable examples. Review the complete diff once. Run the official GouveaTech Code Audit and Git metadata checks before commit and push. Report service limits and tests that could not run locally; rely on green real-service CI before claiming those integrations are verified.
