# Readiness-gated service group startup

`Group.start` validates dependencies, then starts foreground subprocesses in dependency order. Each process receives a JSON map of dependency loopback ports as its final argument. It must emit its own decimal TCP port followed by a newline in one short write, then respond to `/ready` with status 200 and `ready` bytes. Standard output is reserved for this announcement. Failed readiness rolls back the children started in this group. Successful startup returns the published port map. Call `close()` to reap the direct children. The controller checks readiness at startup. Use trusted processes and one controlling thread per instance.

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
