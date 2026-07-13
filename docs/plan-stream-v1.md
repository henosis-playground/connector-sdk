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

## Stream partitioning

The SDK uses one stream per graph: `<prefix>-<graphId>`. This follows the platform's one-stream-per-graph causal-order discipline: plans from different connectors and generations share one graph-local append order, while unrelated graphs cannot contend. Every record repeats connector and generation identity so consumers can project one connector or one generation without making the stream the identity. The SDK creates the graph stream on first append and uses compare-and-append at the current tail.

## Review and recovery

The redacted JSON and Markdown review projections ride in the same content-addressed record as the private plan. Presentation consumers should read S2, select records by graph/generation/connector, verify `planId`, and render only `review`. A connector restart may load a missing local cache from the referenced graph stream; digest mismatch, an unsupported `apiVersion`, a missing record, or a non-executable apply plan fails closed.
