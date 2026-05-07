# OpenSpec Instructions for AI Agents

## Project: Feature Store & Online Inference Engine

This is a **from-scratch, zero-dependency Go project** implementing a high-performance feature store with a lock-free read path, custom binary encoding, and write-ahead logging.

## Core Principles

1. **Zero third-party dependencies.** Standard library only. Any import beyond `golang.org/x/sys` (for `unix.Fsync`) must be justified in an ADR.
2. **Mechanical sympathy.** All hot-path code is written with CPU cache, memory allocation, and GC pressure in mind.
3. **Prove everything.** Every performance claim is backed by benchmarks. Every correctness claim is backed by tests.
4. **From first principles.** We implement our own binary encoding, WAL, sharded maps, and sliding windows. No frameworks.

## Spec Convention

Specs live in `openspec/spec.md`. Architecture decisions in `openspec/adr/`. Domain language in `CONTEXT.md`.

When starting work:
1. Read `CONTEXT.md` for domain vocabulary
2. Read `openspec/spec.md` for the full technical specification
3. Read relevant ADRs for architectural context
4. Check `AGENTS.md` for project-level commands and conventions

## Code Style

- Standard Go formatting (`gofmt`, `goimports`)
- No comments in production code unless the "why" is non-obvious
- Tests document behavior; benchmarks document performance
- Single-letter variable names are fine in tight scopes; use descriptive names at package boundaries
- Exported identifiers use full words; unexported can be abbreviated

## Testing Strategy

- Unit tests at package level
- Benchmarks for every hot-path function
- Property-based tests (via `testing/quick`) for encoding round-trips
- Integration tests for WAL replay and sliding window correctness
- Stress tests with `go test -race` and `-count=100` for concurrency safety

## ast-grep Patterns

Use ast-grep for structural search/refactoring across the codebase. Pattern catalog in `openspec/sg-patterns.yml`.
