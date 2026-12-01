# ServiceFederator

ServiceFederator projects an exported HTTP service from one cluster into other clusters while preserving the source identity, export generation, port contract, endpoint ownership and delivery acknowledgement. Each process uses SQLite for its authoritative state. The included Compose topology starts one producer, two consumers and two real HTTP fixtures.

## What it owns

- Local services use a stable `cluster_id + service_uid` identity. A reused display name cannot continue an old service's history.
- Every export update or withdrawal receives a new epoch. One immutable record is copied into independent per-peer outboxes.
- A consumer accepts continuous per-source sequences. Receipt does not acknowledge delivery; the acknowledgement advances only after remote state, the multi-source decision, endpoint ownership, the import and its receipt commit together.
- Compatible sources can share one projected endpoint. A withdrawal removes only that source's reference and deletes the endpoint after its final reference disappears.
- Health leases include the source, service UID, export epoch, endpoint UID, instance generation and port name. An address reused by a new process cannot inherit an old result.
- The version 1 fixed-import database remains executable input. Opening it with the current server migrates source ownership and emits one migration receipt per original source.

## Run the topology

The production image is built from the repository. The fixture containers expose `/healthz` and are deliberately separate processes.

```bash
docker compose up --build -d
bash scripts/demo.sh
```

The demo registers `catalog` on the producer, exports one immutable epoch to both consumers, synchronizes their independent streams, reads both imports and probes the real fixture. Useful state endpoints are:

```text
GET  /v1/state
GET  /v1/services
GET  /v1/outbox/{peer}
GET  /v1/imports
GET  /v1/imports/{namespace}/{name}
GET  /v1/receipts
GET  /v1/maintenance
GET  /v1/audit
```

Stop the topology with `docker compose down`. Add `-v` only when the SQLite volumes should also be discarded.

## Production flows

### Publish to two consumers

Register the consumer processes as peers, register a local service, then create an export epoch:

```bash
curl -fsS -X PUT -H 'Content-Type: application/json' \
  --data '{"base_url":"http://consumer-east:8080","priority":100}' \
  http://127.0.0.1:18080/v1/peers/consumer-east

curl -fsS -X POST -H 'Content-Type: application/json' \
  --data '{"uid":"catalog-uid","namespace":"default","name":"catalog","generation":1,"ports":[{"name":"http","protocol":"http","port":80,"target_port":18081}],"endpoints":[{"uid":"catalog-east-1","host":"fixture-east","instance_generation":1}]}' \
  http://127.0.0.1:18080/v1/services

curl -fsS -X POST -H 'Content-Type: application/json' \
  --data '{"peers":["consumer-east","consumer-west"]}' \
  http://127.0.0.1:18080/v1/exports/catalog-uid
```

`POST /v1/exchange/sync/{peer}` sends pending records. The receiver normally reconciles the new inbox rows immediately. Repeating the call resends only unacknowledged records, and a duplicate sequence must carry the original digest.

### Change a port contract or withdraw

Submit the same service UID with a nondecreasing generation and its new port contract, then publish again. The new immutable export receives the next epoch. To revoke the source, call:

```bash
curl -fsS -X DELETE -H 'Content-Type: application/json' \
  --data '{"peers":["consumer-east","consumer-west"]}' \
  http://127.0.0.1:18080/v1/exports/catalog-uid
```

The consumer records a `withdrawn` receipt after recalculating remaining sources. The import disappears only when no compatible source remains.

### Detach one instance for maintenance

A maintenance hold takes one projected instance out of local use on a single consumer cluster. The hold is stored only in that consumer's database; the producer and every other consumer keep serving the instance normally.

```bash
curl -fsS -X POST -H 'Content-Type: application/json' \
  --data '{"endpoint_uid":"catalog-east-1","instance_generation":1,"duration_seconds":3600,"reason":"rolling restart"}' \
  http://127.0.0.1:18090/v1/imports/default/catalog/maintenance

curl -fsS -X DELETE \
  http://127.0.0.1:18090/v1/imports/default/catalog/maintenance/catalog-east-1/1

curl -fsS http://127.0.0.1:18090/v1/maintenance
```

The hold binds to the exact projected instance `(endpoint_uid, instance_generation)` and can only be placed on an instance that is in the current projection. A new process that reuses the same address arrives with a new instance generation, so it never inherits the hold. The instance stays in the import and keeps being probed, but its `usable` field stays false while the hold is active even if the probe is healthy. After expiry (`until`) or an explicit revoke, the instance becomes usable again only if it is still projected and holds a live healthy probe lease at that moment. The deadline is persisted in SQLite, so a restart neither ends the window early nor clears it, and a second start may extend the deadline but can never shorten it. Imports expose this as `maintenance` and `usable` on each endpoint.

### Recover from an interrupted projection

`scripts/failure-demo.sh` enables the `projection-failure` control on one consumer. The message reaches its durable inbox, but its acknowledgement remains behind and the producer retains the outbox row. Clearing the fault, running `POST /v1/reconcile`, and syncing again completes the original sequence without adding a second endpoint.

Other deterministic controls are `partition-outbound`, `reject-receive`, `hold-reconcile` and `probe-timeout`. Set them with `PUT /v1/faults`. These controls change only this process and are intended for local failure validation.

## Version 1 stock data

Generate the original two-source fixed-import database:

```bash
mkdir -p var
go run ./cmd/legacy-fixture -db var/legacy-v1.db -cluster consumer-legacy
go run ./cmd/servicefederator -db var/legacy-v1.db -cluster consumer-legacy -listen :18095
```

The server upgrades the file in place to schema version 4, creates remote source records and endpoint reference rows, and retains a `legacy_migrated` receipt for each source. Opening the file with another cluster ID is rejected.

## Verification

Run validation in Linux Docker:

```bash
go test ./...
go vet ./...
docker build -t servicefederator:local .
```

The native tests cover independent fanout streams, sequence gaps, projection acknowledgement boundaries, shared endpoint withdrawal, generation-bound probes, cluster identity, the real v1 migration and consumer-local maintenance holds. `/v1/audit` cross-checks watermarks, imports, source references, decision heads, record digests, live probe ownership, maintenance bindings and duplicate receipts from one read transaction.

## Directory map

```text
cmd/servicefederator  HTTP process
cmd/fixture-service   real probe target
cmd/legacy-fixture    original v1 stock-data writer
internal/discovery    local service and endpoint snapshots
internal/exporter     immutable export epochs and fanout
internal/exchange     HTTP delivery and receive streams
internal/reconcile    pending-message controller
internal/projection   imported service read model
internal/probe        generation-bound HTTP leases
internal/store        SQLite schema, transactions and migration
internal/audit        cross-table consistency report
scripts               repeatable normal and failure demonstrations
```
