
## [v2.0.1] - 22.12.2026

### Features

- [[GL-65](https://git.picodata.io/core/drivers/picodata-go/-/issues/65)] feat: add debug logging for query routing. 

## [v2.0.0] - 21.12.2026

This release introduces shard-aware routing through
`Client.ExecShardAware` and extends cluster topology management.

### ⚠ BREAKING CHANGES

- The Go module path is now with `/v2` suffix.

- `Pool` has been replaced by `Client`. Both `New` and
  `NewWithConfig` now return `*Client`.

- Logging now uses the standard `log/slog` package.
  `WithLogger` accepts `*slog.Logger`.

### Features

- [[GL-13](https://git.picodata.io/core/drivers/picodata-go/-/issues/13)] feat: add forbidden tiers filter. 

- [[GL-53](https://git.picodata.io/core/drivers/picodata-go/-/issues/53)] feat: support configurable topology poll interval. 

- [[GL-47](https://git.picodata.io/core/drivers/picodata-go/-/issues/47)] feat: track replicaset and tier changes in topology. Previously, topology updates were detected only when instance data changed.
The topology manager can now detect changes to replicasets and tiers, even when instance data remains the same.
Built-in topology discovery and query routing remain unchanged.

- [[GL-47](https://git.picodata.io/core/drivers/picodata-go/-/issues/47)] feat: discover replicaset and tier metadata. Previously, the built-in topology source only discovered instances, so changes to replicaset masters could go unnoticed when instances remained the same.
Topology polling now also retrieves replicaset and tier metadata, allowing the driver to detect these changes and notify listeners.
This provides the cluster topology information needed for future shard-aware routing.

- [[GL-48](https://git.picodata.io/core/drivers/picodata-go/-/issues/48)] feat: add bucket map to topology. Previously, driver knew how many buckets each tier had, but not which replicaset owned them.&#x20;
Now driver tracks bucket ownership and notifies topology listeners when it changes.
Query routing remains unchanged. The bucket map will be used for future shard-aware routing.

- [[GL-49](https://git.picodata.io/core/drivers/picodata-go/-/issues/49)] feat: capture query metadata. Collect query distribution-key metadata from server notices during ordinary query execution and store it in a bounded, concurrency-safe cache.
Evict cached metadata on statement invalidation errors (SQLSTATE 42999) returned directly by Exec and Query.
Metadata collection does not require additional connections or queries. Missing or invalid metadata does not prevent ordinary query execution.

- [[GL-60](https://git.picodata.io/core/drivers/picodata-go/-/issues/60)] feat: bump pgx to 5.8.0. 

- [[GL-50](https://git.picodata.io/core/drivers/picodata-go/-/issues/50)] feat: calculate bucket id from query metadata. Calculate bucket IDs from bind arguments in distribution-key order
using Picodata's encoding rules and MurmurHash3.

- [[GL-51](https://git.picodata.io/core/drivers/picodata-go/-/issues/51)] feat: support pool selection by instance uuid. 

- [[GL-52](https://git.picodata.io/core/drivers/picodata-go/-/issues/52)] feat: add bucket-to-master mapping. 

- [[GL-8](https://git.picodata.io/core/drivers/picodata-go/-/issues/8)] feat: support shard-aware query routing. Add ExecShardAware to route parameterized single-row INSERTs directly to the master of the target bucket using cached query metadata and cluster topology.

Use ordinary balancing when the target pool cannot be determined or the query uses unsupported pgx options.

### Fixed

- [[GL-21](https://git.picodata.io/core/drivers/picodata-go/-/issues/21)] fix: unlock nextconnection on empty pool. 

- [[GL-22](https://git.picodata.io/core/drivers/picodata-go/-/issues/22)] fix: guard pool methods on nil connection. 

- [[GL-24](https://git.picodata.io/core/drivers/picodata-go/-/issues/24)] fix: avoid rows.scan index panic. 

- [[GL-23](https://git.picodata.io/core/drivers/picodata-go/-/issues/23)] fix: ignore unknown removeconn address. 

- [[GL-27](https://git.picodata.io/core/drivers/picodata-go/-/issues/27)] fix: return mutable internal slice from conns. 

- [[GL-42](https://git.picodata.io/core/drivers/picodata-go/-/issues/42)] fix: strings.split replaced with  net.splithostport. 

- [[GL-43](https://git.picodata.io/core/drivers/picodata-go/-/issues/43)] fix: removepool drops the pool without closing it. 

### Changes

-  remove testcontainer-go library from project. 

- [[GL-35](https://git.picodata.io/core/drivers/picodata-go/-/issues/35)] refactor: rewrite topology manager. 

- [[GL-36](https://git.picodata.io/core/drivers/picodata-go/-/issues/36)] refactor: remove op constant from error and logs. 

- [[GL-25](https://git.picodata.io/core/drivers/picodata-go/-/issues/25)] refactor: add deref function to unlock mutex where it possible. 

- [[GL-32](https://git.picodata.io/core/drivers/picodata-go/-/issues/32)] refactor: extract magic number to constant. 

- [[GL-28](https://git.picodata.io/core/drivers/picodata-go/-/issues/28)] refactor: replace connsmap to poolsize. Method `connsMap`` used in test only and doesn't use in any logic.
Method `PoolSize` may be more useful, as I think. For example it may metrics.

- [[GL-26](https://git.picodata.io/core/drivers/picodata-go/-/issues/26)] refactor: replace logger interface with log/slog. 

- [[GL-37](https://git.picodata.io/core/drivers/picodata-go/-/issues/37)] refactor: pool management separated from routing logic. 

- [[GL-44](https://git.picodata.io/core/drivers/picodata-go/-/issues/44)] refactor: use uuid instead of address as the pool key. 

- [[GL-45](https://git.picodata.io/core/drivers/picodata-go/-/issues/45)] refactor: reconcile pools against a full topology snapshot. 

- [[GL-57](https://git.picodata.io/core/drivers/picodata-go/-/issues/57)] refactor: move topology filtering to the router. Topology listeners now receive the full cluster topology, including changes to excluded nodes.
Filtering applies only to connection pool selection, preserving replicaset and tier information for future routing.

- [[GL-8](https://git.picodata.io/core/drivers/picodata-go/-/issues/8)] refactor: move query metadata to the client. 

### Docs

- [[GL-9](https://git.picodata.io/core/drivers/picodata-go/-/issues/9)] docs: add comments and enforce via lint. 

### More

-  chrone: migrate driver to picodata repo. 

-  ci: simplfy ci script. 

- [[GL-46](https://git.picodata.io/core/drivers/picodata-go/-/issues/46)] test: move to picodata 26.1.6. 

- [[GL-54](https://git.picodata.io/core/drivers/picodata-go/-/issues/54)] test: add mutation testing for topology code. Add make test-mutation to find faults in topology code that existing
tests miss. Run without a cluster, skipping integration tests.
