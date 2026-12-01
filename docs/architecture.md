# Architecture and state transitions

## Identity layers

A display key such as `default/catalog` selects competing exports; it is not an identity. The local service identity is `(cluster_id, service_uid)`. Each mutation produces a higher export epoch, while each endpoint carries its own instance generation. This separation allows an operator to withdraw and recreate a display name without a delayed message reviving the old service or an old health lease certifying a new process.

## Delivery boundary

The producer writes the same serialized export record into one outbox per peer. Sequences are allocated independently because one consumer can be partitioned while another remains current. The consumer first persists an inbox row. Its contiguous acknowledgement stays unchanged until the row has updated the remote export view, created a decision revision, replaced the import and endpoint references, written a receipt and changed the inbox status within one SQLite transaction.

This order makes a receive-only success safe to retry. A producer that loses the HTTP response sends the same sequence and digest again. A different digest for an existing sequence is corruption and stops the stream. A sequence gap also stops the source, preventing an old contract from arriving after and overwriting a newer contract.

## Multi-source decisions

Peer priority and cluster ID give a deterministic first source. Other sources join only when their canonical port contract matches. Compatible endpoints with the same UID, address and instance generation are coalesced, while their source references remain separate. An incompatible reuse of an endpoint UID is rejected for that source. Every decision is stored as an immutable revision before the import head moves.

## Projection and cleanup

The import is a read model for a namespace/name key. `endpoint_sources` records which source service and export epoch keep each endpoint alive. A withdrawal updates the source record and recalculates the entire key. Deleting one source therefore preserves an endpoint used by another source, and deleting the final source removes the import. The receipt is part of the same transaction, so a visible withdrawal receipt always corresponds to the projected result.

## Probes

An HTTP probe is keyed by source cluster, service UID, export epoch, endpoint UID, endpoint instance generation and port name. The tuple is intentionally more specific than an address. A new contract, source or process gets no health status until it is checked. The `/healthz` request goes to the selected target port and stores its bounded lease; consumers expose the result beside the imported endpoint.

## Maintenance holds

A maintenance hold is consumer-local operator state, keyed by import key plus endpoint UID and instance generation — the same projected instance identity that endpoint coalescing and probe leases already use. Because the binding carries the instance generation, a new process that reuses the same address cannot inherit an old hold. A hold can only be placed on an instance that is present in the current projection, so it cannot be bound to a typo or to an instance that has already been withdrawn.

The hold only changes local use, never the projection and never the source export. The endpoint stays in the import and stays in `ProbeTargets`, so probing continues for the whole window. While the hold is active, the endpoint's `usable` flag is false even when the latest probe is healthy: health evidence cannot shorten a maintenance window. Expiry is computed from the persisted `until` timestamp against the wall clock, so a process restart neither clears the hold nor ends it early, and extending a hold requires a later deadline.

When the hold expires or is revoked, no recorded state grants use by itself. The read path re-evaluates both conditions at that moment: the instance must still belong to the current projection, and it must hold a live healthy lease from a source that still owns it in that projection. A probe recorded for another incarnation, or a lease that ran out while the process was held, grants nothing. `/v1/audit` reports holds that are no longer projected, generation mismatches left behind by address reuse, and expired holds that were never explicitly revoked.

## Migration

Schema version 1 recorded fixed imported rows without delivery logs, export epochs or source reference tables. Its executable writer is `cmd/legacy-fixture`. The upgrade groups the original rows by source service, creates epoch 1 source exports, reconciles each display key, projects endpoint ownership and records one receipt per source. Schema version 2 gains generation-bound probe leases in version 3, and version 4 adds the durable maintenance table without touching existing projections, leases or receipts. The database cluster identity is retained throughout and prevents accidental attachment to another cluster process.
