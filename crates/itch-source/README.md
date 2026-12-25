# itch-source

Pluggable data-source, sequence-store, and subscription-policy traits for
[`itch-rs`](https://github.com/joaquinbejar/itch-rs) publishers (ADR-0012).

## Core traits

- `MessageSource`: stream of ITCH 5.0 messages (`Stream<Item = Result<Message, SourceError>> + Send + Unpin`).
- `SeqStore`: sequence-indexed retransmission store (`RingBufferSeqStore`, `NullSeqStore`, or external Redis/Postgres backends).
- `SubscriptionPolicy`: per-session warmup and gating (`StaticPolicy`).

## License

Dual-licensed under MIT or Apache-2.0, at your option.
