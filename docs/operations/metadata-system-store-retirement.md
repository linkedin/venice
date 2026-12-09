# Retiring and recovering a metadata system store

This is a per-user-store guard for the metadata system store. It does not disable DaVinci push-status stores, remove
resources, or restore deleted user data.

## Upgrade before retirement

Upgrade every relevant parent, child, standby controller, and metadata writer before relying on durable retirement.
Older binaries cannot enforce or reliably preserve the new `StoreProperties.storeMetaSystemStoreExplicitlyDisabled`
boolean. Its default is `false`; existing records remain readable. Reapply disable for previously retired stores after
the upgrade rather than inferring intent from missing topics or retained version counters.

The existing metadata-enabled flags describe observed materialization. The new boolean describes region-local operator
intent. Failed initial bootstrap remains repairable until an operator explicitly disables it. Automatic creation,
repair, retries, and queued metadata operations never clear the boolean.

## Disable scope and verification

Send `--update-store --disable-meta-store` through the parent controller:

- Without `--regions-filter`, the parent and all configured children persist the veto and false enabled flags.
- With a child-region filter, only that child changes; parent and sibling intent remains unchanged.
- With a parent-only filter, only parent coordination is disabled. Enabled children remain observable in health and
  completion checks.

Use the deployment's actual logical region identifiers, including the parent identifier. Discover child membership from
controller configuration; do not infer logical identity from a physical fabric name.

A parent HTTP acknowledgment is not proof that a child applied the update. Read the regular store and its durable admin
checkpoint in every selected region. Verify the explicit-disable boolean is `true` and both metadata-enabled flags are
`false` before separately approved resource cleanup. Parent and child checks serialize metadata mutations with the
regular store's existing normalized write lock. Queued metadata creation and creation-validation operations terminally
skip and checkpoint; real failures still retry.

Disable does not delete RT topics, version topics, versions, or Helix resources. Cleanup is a separate operator action
after regional application and in-flight work are accounted for.

## Explicit recovery

Send `--update-store --enable-meta-store` through the parent controller, using the same region-filter semantics. It
cannot be combined with `--disable-meta-store` or `--replicate-all-configs`. A direct child HTTP request cannot bypass
the parent/admin-channel recovery barrier.

If the parent's veto is set, explicitly include its logical region when recovering children. A selected recovery must
not silently enable the parent or siblings. A parent-only enable restores coordination only: the parent has no metadata
data plane, and no child is claimed recovered or allocated a topic by that request.

For child recovery, the controller:

1. Requires authoritative regular-store metadata and shared metadata schemas. Recovery during store migration is
   rejected.
2. Reasserts disable and waits for the selected durable checkpoints while still disabled. Regular-store updates and
   synthetic metadata work share the same regular-store FIFO key, including across worker cancellation and restart.
3. Clears intent through an explicitly selected `UPDATE_STORE.disableMetaStore=false`. Default, absent, unrelated, and
   replicate-all false values cannot act as recovery.
4. Creates a fresh empty-push version above retained allocation history and rebuilds snapshots. The source must be a
   known enabled selected child, not an intentionally disabled default source.
5. Waits for child creation checkpoints and verifies each selected child has the ONLINE current version, version and RT
   topics, and a fresh heartbeat read backed by current `STORE_PROPERTIES` from the metadata data plane.

Retries reuse the persisted recovery version's push ID and can re-emit its idempotent creation message after
interruption. They do not allocate a new version unconditionally. A failed recovery push remains a failure; resolve its
cause and explicitly disable/clean up before starting a fresh recovery cycle.

## Partial or failed recovery

Unknown or unavailable authoritative region state is an error, not intentional retirement or successful completion.
Pending checkpoints, partial application, failed pushes, missing topics, and stale or missing metadata reads prevent a
successful recovery response.

Some selected markers may already be cleared when a later phase fails. Do not report the store recovered from marker
clearing alone. Retain the reported scope and push identity, investigate the failure, and retry that scope to resume. A
subsequent explicit disable restores the veto in its selected targets.

## Local regression proof and rollout

The regression tests exercise CLI parsing and controller transport, real disable/cleanup/recovery, queued terminal skips
followed by ordinary work, controller restart/failover and old opposite-control replay, completed repair rounds with
resources absent, mixed-region scope, and request-based DaVinci subscription/read/version swap without metadata
resources.

Before a production retirement, obtain separate approval for the rollout, canary, disable, and cleanup. A pre-production
canary should verify at least three completed repair rounds and a restart/replay with no recreated resources, alongside
an enabled metadata and DaVinci push-status control. No deployment, live administration, cleanup, or canary is performed
by this implementation.
