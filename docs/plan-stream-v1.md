# Connector plan stream v1

`henosis.dev/connector-plan/v1` is the authoritative durable plan contract. Git and the connector local filesystem are not records of plan approval. The SDK appends the complete JSON envelope to S2 before it checkpoints an applicable plan or calls `Connector::apply`. Local `plans/` files are caches recoverable from S2.

```json
{
  "apiVersion": "henosis.dev/connector-plan/v1",
  "planId": "blake3:<digest-of-payload-without-planId>",
  "connector": "connector-name",
  "graphId": "<32 lowercase hex>",
  "generation": "<u64 decimal>",
  "sliceSequence": "<u64 decimal>",
  "status": "apply | ready | blocked | failed",
  "unknownSlots": [{"path":"/outputs/deploymentId","reason":"provider-assigned during apply"}],
  "blockedOnInputs": [{"path":"/vars/URL","producer":"<spec hash>","output":"url"}],
  "plan": {},
  "review": {"json":{},"markdown":"..."}
}
```

The digest covers every payload field after canonical struct serialization: version, connector and level identity, status, unknown and blocked declarations, private plan, and both review projections. `plan` is null only when there is no executable target mutation (for example a blocked or failed plan). An `apply` record with null `plan` is rejected by the runtime.

The four status values are `apply`, `ready`, `blocked`, and `failed`. Identity numbers are decimal strings rather than JSON numbers so this contract preserves the complete `u64` range across JavaScript consumers. `graphId` and producer identities are lowercase hexadecimal without separators. `planId` is `blake3:` followed by 64 lowercase hexadecimal digits.

The digest input is the UTF-8 JSON serialization of the same fields in the same order, except that `planId` is omitted: `apiVersion`, `connector`, `graphId`, `generation`, `sliceSequence`, `status`, `unknownSlots`, `blockedOnInputs`, `plan`, and `review`. Consumers must reject a record whose recomputed digest does not equal `planId`.

## S2 stream and record contract

Given configured prefix `P` and graph identity `G`, the stream name is exactly:

```text
P-G
```

The production default is `henosis-plans-v1-<32-lowercase-hex-graphId>`. The prefix carries the partitioning contract version; changing partitioning or record interpretation requires a new prefix and `apiVersion`, not an in-place reinterpretation.

Each S2 data record has no application headers and contains exactly one UTF-8 JSON envelope in its body. The S2 record sequence number is not part of the envelope or digest; it is the graph-local append order. A successful append returns the immutable evidence URI `s2://<basin>/<stream>@<seq_num>`. The SDK creates the stream on first use, reads its current tail, and compare-and-appends one record with `match_seq_num`; a conflicting writer retries against the new tail.

One graph stream intentionally interleaves connectors, generations, slice sequences, and statuses. Every record therefore repeats those identities. There may be several records for one generation: target operations can complete over several passes, a level can be redelivered with a later `sliceSequence`, and a blocked plan can be appended again while its input remains unavailable. Consumers must not assume one record per generation.

## Review, presentation, and recovery

The redacted JSON and Markdown review projections ride in the same content-addressed record as the private plan. Presentation consumers need S2 read access plus the basin and stream prefix. To render generation `N`, they read the graph stream in sequence order, verify `apiVersion` and `planId`, select records whose `generation` equals decimal string `N`, and group them by `connector` and `sliceSequence`. The complete ordered set is the audit history. A single-card UI may select the greatest S2 sequence number in each connector group, but should expose the earlier records rather than imply that a generation has exactly one plan. Only `review` is presentation-safe; `plan` is connector-private and can contain executable or sensitive target material.

A connector restart may load a missing local cache from the referenced graph stream. Digest mismatch, an unsupported `apiVersion`, a missing record, or a non-executable apply plan fails closed.
