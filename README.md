# arbiter-proto

Wire contract for the Sentio Arbiter (L3-block sequencer + admission + attestation collector + safe-state publisher). The `.proto` files and the generated Go live here; consumers import `pb "github.com/sentioxyz/arbiter-proto/gen/pb"` — the same pattern as `rewriter-go/gen/pb`.

Design source of truth: internal design doc `2026-06-30-sentio-arbiter-design` (§11 services, §4.1 Raft command alphabet).

## Layout

| Path | What |
|---|---|
| `proto/replay.proto` | Wire mirror of housegate `pkg/replay` reused types. Field names are frozen against those types' JSON tags — a conformance test in the `arbiter` repo enforces parity. |
| `proto/arbiter.proto` | Arbiter domain messages + the six gRPC services. |
| `proto/consensus.proto` | Signed consensus-parameter transitions, `ConsensusAdmin` capability/read/update RPCs, and the data-plane `ConsensusHistoryService` read that SNodes use to follow the authority set. Design: internal design doc `2026-09-17-consensus-parameter-updates`. |
| `proto/da.proto` | Payload store / DA layer: `PayloadStore` (limits, inline+chunked put with ingest lease, batch interleaved fetch, stat) + `PayloadLifecycle` (add-only pins, release-as-permission). Design: internal design doc `2026-07-14-da-payload-store-api-design`. |
| `proto/raftlog.proto` | The replicated-FSM command alphabet (Raft log entry payloads). |
| `gen/pb` | Generated Go (committed). |

## Build & regenerate

```bash
make tools    # install pinned protoc-gen-go / protoc-gen-go-grpc
make proto    # regenerate gen/pb (buf)
make lint     # buf lint
make test     # go build + go vet over generated code
```

## Releases

Run the **cut-release** workflow (Actions → cut-release → Run workflow) on `main`. It re-runs the CI gates, then pushes an annotated `vX.Y.Z` tag and publishes a GitHub release with generated notes.

The version is derived from the last `vX.Y.Z` tag:

| | |
|---|---|
| `X` | stays where the last tag left it — bump it with the `version` input |
| `Y` | +1 on the first cut of a new UTC calendar day, `Z` back to `0` |
| `Z` | +1 on every further cut within the same UTC day |

The last hand-cut tag is `v0.2.0`, so the first workflow run yields `v0.3.0`. The `version` input overrides the whole calculation; `dry_run` runs the checks and prints the version without tagging.

## License

Apache License 2.0. See [LICENSE](LICENSE).
