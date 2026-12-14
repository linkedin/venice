# Retiring and recovering a metadata system store

This is a per-user-store guard for the metadata system store. It does not disable DaVinci push-status stores, remove
resources, or restore deleted user data.

## Upgrade before retirement

Upgrade every relevant parent, child, standby controller, and metadata writer before relying on durable retirement.
Older binaries cannot enforce or reliably preserve the new `StoreProperties.storeMetaSystemStoreExplicitlyDisabled`
boolean. Its default is `false`; existing records remain readable, but missing topics and retained version counters do
not identify prior operator intent.

For clusters with previously retired metadata stores, pause parent repair
(`controller.parent.system.store.repair.service.enabled`) and metadata auto-materialization
(`controller.auto.materialize.meta.system.store`) before upgrading. Let already-issued metadata creation work finish and
verify its admin checkpoints. After upgrading all relevant controllers and writers, reapply disable and verify it in
every affected region before restoring those settings. Otherwise the first repair round can recreate a previously
retired store before the new marker is set.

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
after regional application and in-flight work are accounted for. Storage nodes stop recording in-use schemas once their
local store metadata observes disable. Before cleanup, verify that those writers have observed the marker and that
outstanding topic and producer requests have settled. The admin checkpoint proves neither condition. After a parent
leadership change, also verify the former leader is no longer issuing source writes. Defer cleanup if any of these
conditions cannot be verified.

## Explicit recovery

Send `--update-store --enable-meta-store` through the parent controller, using the same region filter as disable. It
cannot be combined with `--disable-meta-store` or `--replicate-all-configs`, and is rejected for a migrating store.

The parent sends one ordered admin update. When it is consumed in a selected region, it clears only explicit disable
intent. Older regular-store and synthetic metadata operations share the same queue, so work ahead of the enable still
sees the veto. A direct child request cannot bypass that queue. Omitted or default false values, including from
full-config replication, do not clear intent.

If the parent is disabled, include its logical region when enabling children. A parent-only enable removes the
parent-side veto without changing child intent. Repair may refresh already-enabled children, but it will not materialize
a store in a child that remains explicitly disabled.

Enable does not create a version or wait for a rebuild. The normal system-store repair service rebuilds eligible stores
asynchronously. It needs a permitted source child and, for missing metadata, auto-materialization enabled. The normal
age and migration checks still apply.

In a single-region deployment with no parent, send enable to the local controller. It clears the local veto. If the
metadata store needs rebuilding, use the existing empty-push operation; there is no parent repair service.

Verify that each targeted child consumed the update. To confirm recovery, check that it serves an ONLINE metadata
version, has its version and RT topics, and returns current metadata through the router. If repair has not finished or a
child is unavailable, report that region as pending or unverified, not recovered. A subsequent disable restores the veto
in its selected regions.

## Local regression proof and rollout

The regression tests cover queued work ahead of enable, ordinary repair restoring readable metadata, and a second
disable surviving restart, replay, and completed repair rounds. They also cover mixed-region intent and request-based
DaVinci subscription, reads, and version swaps without metadata resources.

Before a production retirement, obtain separate approval for the rollout, canary, disable, and cleanup. A pre-production
canary should verify at least three completed repair rounds and a restart/replay with no recreated resources, alongside
an enabled metadata and DaVinci push-status control. No deployment, live administration, cleanup, or canary is performed
by this implementation.
