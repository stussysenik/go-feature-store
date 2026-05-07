# ADR-001: Standalone Binary Architecture

**Status:** Accepted  
**Date:** 2026-05-08

## Context

The project could be structured as:
- A Go library (`go get`-able package for embedding)
- A standalone binary (deployable service)
- Both (library core + server wrapper)

## Decision

**Standalone binary.** The feature store ships as a single binary (`cmd/featurestore`) that binds to a TCP port, accepts binary frames, and serves feature vectors.

## Rationale

1. **Learning priority.** The project's primary goal is to demonstrate understanding of backend/data infrastructure concepts for technical interviews. A standalone binary is a complete system — you can point at it and say "I built that."
2. **Testability.** A binary is testable end-to-end with real network traffic. A library requires embedders to test.
3. **Production realism.** Real systems at Ramp/Anthropic/Linear deploy as services, not libraries. The interview narrative is stronger: "I designed and implemented a feature store service."
4. **Scope compression.** Building both a library API and a server binary doubles the API surface, testing matrix, and documentation. Focus wins.

## Consequences

- Internal packages (`pkg/engine`, `pkg/codec`, `pkg/wal`) remain importable as libraries, but the project's public face is the binary
- Configuration is via CLI flags, not a library API
- Integration tests exercise the full binary via `net.Dial`
- No need for a Go module consumer API contract
