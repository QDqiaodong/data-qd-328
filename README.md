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
