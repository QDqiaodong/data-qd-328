# Readiness-gated service group startup

`Group.start` validates dependencies, then starts foreground subprocesses in dependency order. Each process receives a JSON map of dependency loopback ports as its final argument. It must emit its own decimal TCP port followed by a newline in one short write, then respond to `/ready` with status 200 and `ready` bytes. Standard output is reserved for this announcement. Failed readiness rolls back the children started in this group. Successful startup returns the published port map. Call `close()` to reap the direct children. The controller checks readiness at startup. Use trusted processes and one controlling thread per instance.

## Shared deployment pool

`DeploymentPool(max_children)` runs many deployment groups from one POSIX controller process and is safe across threads. `start(group, services, *, shared=())` blocks until every service of that group is ready and returns its `dict[service name, port]`; ready ports are only handed back after the whole group succeeds. `status(group)` is `starting`, `ready` or `None`; the full dependency requirement of a group is registered before it becomes visible. `close(group)` stops a ready group or cancels a starting one, making its `start` raise `StartupCancelled` (a subclass of `StartupFailed`); closing an unknown group has no effect.

Services named in `shared` may be reused by later groups, but only when name, `argv`, `requires` and the recursively resolved dependency instances are identical. Every dependency of a shared service must be shared too. Each child still receives only its own group's dependency ports. Unshared services stay private to their group. Shared instances keep running while any starting or running group needs them; processes that lose their last user are reaped in reverse dependency order before `close` returns.

The total number of children, including processes starting up or exiting and outstanding capacity reservations, never exceeds `max_children` (1–32). A group that fits alone but not alongside current load waits for capacity without that wait being reported as a failure; at most 16 groups of 1–16 distinct services each are active at once. Invalid groups raise `ValueError` before any process is spawned. `peak_children` reports the highest live child count seen by the pool. This layer only manages startup readiness and process ownership; health monitoring after hand-off is the caller's responsibility.

### Post-deployment repair

`DeploymentPool(max_children, repairable=True)` additionally publishes a stable loopback HTTP entry per service. `start` returns those entry ports instead of the children's announcement ports, so callers may cache them across a backend replacement. Each entry forwards `GET` (path and query) to its bound instance and passes the backend status and body through.

If a published instance actually exits, its own entry and every entry that directly or indirectly depends on that *instance* answer `503` immediately for new requests, even when a front-end process is still alive. Unrelated live services, including ones in the same group, keep serving. Isolation follows the bound instance, not the service name or group.

`repair(group, service)` replaces that exited instance using the name in the published group and returns `None` on success. It raises `ValueError` for an unknown group, unknown service, a still-healthy target or a pool without repair mode. Published entry ports never change. While repairing, affected entries stay at `503`; a candidate that does not become ready raises `StartupFailed`, its freshly started processes are reaped, and the entry stays at `503` so the same `group`/`service` can be retried. Repair never restarts, rebinds or blocks unaffected services, and the child cap holds throughout. In this mode the caller does not add groups while a fault is being repaired or abandoned, and `start`, `close` and `repair` do not overlap.

### In-place configuration rollout

`DeploymentPool(max_children, repairable=True, rollouts=True)` adds `rollout(group, service, argv, *, observe=None)`, which swaps the start command of one healthy *private* service in an already published group while every published entry port stays the same. The constructor rejects a pool that enables `rollouts` without `repairable`, or enables `rollouts` together with `downloads`. The service name, its declared dependencies and its shared relationships never change; only the command changes, and the replacement affects the target plus every private service that directly or indirectly depends on it — shared services and unrelated processes keep serving without interruption.

A rollout starts a full extra generation of the affected services: each candidate follows the same announcement, `/ready` and trailing dependency-port-JSON protocol as a normal `start`, and is launched with the per-generation internal dependency ports so an old chain can never read a new backend. Until every candidate is ready, clients keep reaching the healthy old generation through the original public ports. A candidate that never becomes ready raises `StartupFailed`; all candidates are reaped, the old processes and entries keep serving and the same call may be retried. The extra generation counts toward `max_children` for the whole lifetime of its processes, including startup, the cutover and exit. A rollout that needs more free slots than remain raises `StartupFailed` without spawning anything when there is no room for the parallel generation, and the old chain is never disturbed.

Once the candidates are ready, the pool fixes the boundary between old and new requests and calls an optional `observe('switching')` once, synchronously, even if requests of the previous generation are still in flight; an exception raised by the callback is ignored. Third parties may start requests as soon as that signal is observed. A normal `GET` admitted to an old public entry before the boundary follows one configuration generation through the whole dependency chain, including inner dependency `GET`s that only happen after the boundary; the processes in the chain are trusted and a dependency `GET` completes within the request that initiated it. A new `GET` reaching an affected public entry after the boundary can only reach the new configuration, waiting a bounded time for the swap if it races the cutover; a single request that waits more than five seconds for the switch answers `503`. Plain `GET`s still pass the backend status, body and original path and query through unchanged. On success the rollout waits for every request already forwarded to the old generation to finish, reaps the replaced processes and returns `None`. A later `repair` launches the replacement with the configuration that became effective. While a rollout runs, `status(group)` stays `ready`; `start`, `close`, `repair` and `rollout` are serial and overlap attempts on the rolling group raise `ValueError`.

### Rate-limited object downloads

`DeploymentPool(max_children, repairable=True, downloads=True)` adds coalesced object downloads to every published entry. Only `GET` whose path begins with `/download/` uses this path; every other path (and every pool without `downloads`) keeps the whole-body forwarding behavior. A pool constructed with `downloads=True` but not `repairable=True` is rejected with `ValueError`.

The origin must answer `HEAD` with `200`, a strong `ETag` and a definite `Content-Length` for an object no larger than 16 MiB. Each admitted downstream GET is pinned to the instance's current `ETag` at admission time: the full path and query string, the real bound instance and that tag distinguish a transfer. A single strong `If-Match` tag is honored and a mismatch answers `412` without sending object bytes; anything else in the header is rejected. An unavailable instance or dependency answers `503` even while the proxy still holds old bytes. A protocol error discovered before the response starts answers `502`; once bytes flow, a broken response is simply disconnected. Normal responses keep `200`, the `ETag`, the length and the complete body, and delivery may begin while the origin is still sending. Bytes from different versions are never joined in one response: after a version change or repair, new requests are admitted against the new instance and tag, while an old connection keeps serving the original version for as long as it is obtainable and is dropped — never topped up from the new version — otherwise.

Concurrent GETs for the same real instance, path/query and tag share one complete upstream GET. Readers that join late or fall behind catch up from the already captured original data, or re-read the missed suffix with one closed-interval `Range` GET whose `206` status, `Content-Range` and strong `ETag` are all validated. One blocked connection never stalls the other writable connections in its batch, and neither upstream work nor temporary data survives after it leaves. A batch holds at most eight downstream connections and at most two upstream body connections at once; the body bytes a batch holds in the proxy process (queues and pending write buffers, excluding kernel socket buffers) never exceed 256 KiB. At most four batches are active pool-wide and a ninth downstream connection, a fifth batch, or an exhausted 64 MiB temporary-spool budget answers `429`. The temporary on-disk body of a batch is released when its last reader leaves.

`download_stats()` returns `active_transfers` (the number of live batches), `peak_body_bytes` (the highest in-memory body total any single batch ever held) and `peak_spool_bytes` (the highest pool-wide temporary spool total ever held). Calling it on a pool without download mode raises `ValueError`. The existing `max_children` cap is unchanged.

## Run locally

Python 3.9+ with the standard library. The included synthetic fixture starts real loopback HTTP servers on POSIX.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
failed_group=rolled_back dependency=ready restarted_front=serving
```
