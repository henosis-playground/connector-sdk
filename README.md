# connector-sdk

Shared runtime for Henosis connectors. Connector crates implement typed target
semantics—decode, observe, plan, apply, and retire—while this crate owns the
Henosis push protocol, durable exact levels, report delivery, scheduling,
retries, serving, and telemetry conventions.

The SDK intentionally re-exports `henosis-proto`. It is the single Cargo
re-lock point for the current core contract; connector crates should not depend
on core directly.

```rust,ignore
#[async_trait::async_trait]
impl connector_sdk::Connector for MyConnector {
    // target domain types and lifecycle hooks
}

connector_sdk::serve(config, MyConnector::new(target)).await?;
```

Target identity, operation vocabulary, readiness, review transport, native
diagnostic detail, and retirement policy remain connector-owned. The runtime
does not define a universal resource DSL. Plans are authoritative S2 objects; the
versioned envelope and per-graph stream contract are documented in
[`docs/plan-stream-v1.md`](docs/plan-stream-v1.md).

## Layout

<!-- LINT.IfChange(layout_rules) -->
- `crates/` — library crates and reusable supporting crates
- `tests/` — workspace member crates that build integration and end-to-end test binaries
- `crates/workspace-hack/` — cargo-hakari dependency unification (auto-generated, do not edit)
- Reusable test harnesses, fixtures, and helpers belong in `crates/`, not `tests/`
- Other binary categories should live in their own top-level directories, such as `services/` or `tools/`
<!-- LINT.ThenChange(//AGENTS.md:layout_rules) -->

## Commands

Use `just` to discover and run common tasks:

<!-- LINT.IfChange(command_recipes) -->
- `just lint` — run all lints (fmt, clippy, deny, pre-commit). Always run after making changes.
- `just test` — run all tests with optimized third-party dependencies
- `just doc` — build docs
<!-- LINT.ThenChange(//AGENTS.md:command_recipes) -->
