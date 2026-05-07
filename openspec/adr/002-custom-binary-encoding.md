# ADR-002: Custom Binary Encoding Over Protobuf/gRPC

**Status:** Accepted  
**Date:** 2026-05-08

## Context

The wire protocol for the feature store must:
- Be zero-allocation in the deserialization path
- Support event ingestion, feature vector queries, and error responses
- Be compact on the wire
- Include error detection (checksums)

Options considered:
- Protocol Buffers with gRPC
- JSON over HTTP
- Custom binary encoding over raw TCP
- Protobuf over raw TCP (wire format only, no gRPC)

## Decision

**Custom binary encoding over raw TCP.** We implement our own frame protocol with length prefix, type byte, varint-encoded payload, and CRC32 checksum. No protobuf dependency. No gRPC dependency.

## Rationale

1. **Learning depth.** Implementing a binary encoding from scratch teaches varint encoding, frame protocols, checksumming, and zero-copy deserialization. These are the fundamentals that protobuf abstracts away. In an interview, being able to explain how wire formats work at the byte level demonstrates deeper understanding than "I used protobuf."
2. **Zero-allocation achievable.** With protobuf's Go generated code, allocations happen during unmarshaling. With our own codec, we control every allocation and can guarantee zero allocs in the hot path.
3. **Dependency count = 0.** The entire project has zero third-party dependencies. This is a legitimate architectural flex for a systems-level project.
4. **Binary frame protocol is standard.** Redis, Kafka, Cassandra — all use custom binary protocols for performance. This is production practice, not academic.

## Consequences

- We must implement and test varint encoding, zigzag encoding for signed integers, CRC32, and frame parsing
- No generated client code — we write a CLI client for interactive testing
- Not interoperable with other protobuf/gRPC services without a translation layer
- Interview flex: "I implemented the binary protocol from first principles, shaving 5x off wire size and achieving zero-alloc deserialization vs. JSON"
