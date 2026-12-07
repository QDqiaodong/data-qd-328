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
