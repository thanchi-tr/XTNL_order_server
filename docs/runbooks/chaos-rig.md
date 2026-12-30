# Chaos rig: self-recovery drills on an isolated stack

## Trigger

Before merging a change to leadership, fencing, logging, the supervisors (`start-xtnl.ps1`, `run-local.ps1`,
`TaskSupervisor`), SM8 or SAFE_HOLD; or after a live failure, to reproduce it. Read-only for brokers: the rig runs
the mock broker and never sends orders.

The rig injects faults into a **throwaway** engine stack and measures whether the engine recovers on its own (no
operator action) and how fast. It never touches the live engine, the live Docker project `xtnl-local`, its
PostgreSQL / Redis / etcd, or the Task Scheduler task "XTNL engine".

## Isolation

* Run it from a separate git worktree (for example `..\order-server-chaos`), never from the live folder: the live
  engine restarts itself from the live folder's code.
* Docker project `xtnl-chaos` (`deploy/chaos/docker-compose.chaos.yml`): PostgreSQL 127.0.0.1:55533, Redis 56480,
  etcd 52480, own named volumes, `restart: "no"` (it never comes back on its own after a reboot). The engine's
  metrics port is 127.0.0.1:9474, node `chaos1`.
* `tests/chaos/rig.py` builds a scrubbed environment: every `XTNL_*`, `STONE_X_*`, `CTRADER_*`, `PEPPERSTONE_*`,
  `ORDER_SERVER*`, `REDIS_URL`, `BROKER_ENV`, `RCLONE_*`, `B2_*`, `AWS_*` variable is dropped, then the mock broker
  (`BROKER_ENV=sandbox`, `XTNL_USE_MOCK_BROKER=1`, `XTNL_ADAPTERS=mock`) and the chaos endpoints are set. No alert
  channel is configured: pages stay in the chaos outbox, nothing is sent.
* Process faults act only on the rig's own `run-local.ps1` tree (a child counts only if it was created after its
  parent, so a reused pid never pulls in another process).

## Prerequisites

Docker Desktop running, the worktree's `.venv` (or a junction to the live repo's), ports 55533 / 56480 / 52480 /
9474 free.

## Run

```
.venv\Scripts\python.exe tests\chaos\smoke.py
.venv\Scripts\python.exe -u tests\chaos\run_chaos.py --round 4 --fresh
.venv\Scripts\python.exe -u tests\chaos\run_chaos.py --round 5 --only engine_kill,pc_sleep_90s
```

`--fresh` drops the chaos stack's data first (`compose down -v`, chaos project only). A full round (31 scenarios)
takes about 4-5 h, most of it in SAFE_HOLD cool-downs. Reports: `var/chaos/round-<N>.json`, `round-<N>.log`. The
stack is stopped at the end of a run. To remove it and its data:

```
docker compose -f deploy\chaos\docker-compose.chaos.yml down -v
```

## Verdicts

* `PASS`: recovered (LEADER, `redis:boot_id` written, `halt:state` present, no SAFE_HOLD) within the budget.
* `PASS_AFTER_HOLD`: the anti-flap brake (operations.md §4: 3 abnormal term ends within 15 min) held it, and the
  single-PC auto-resume brought it back after its cool-down. In the drills this comes from faults packed closer
  than 15 min across scenarios, and the cool-down doubles with each auto-resume within 24 h.
* `SAFE_FAIL` (`etcd_data_loss` only): a new etcd cluster_id fences the engine until an operator adopts it
  (operations.md §2); safe means no leader and no `redis:boot_id` for a new term.
* `FAIL`: anything else, or two open leader terms at the end.

## Results, 2026-12-31 (rounds 1-4)

| Round | Code | PASS | PASS_AFTER_HOLD | SAFE_FAIL | FAIL |
|---|---|---|---|---|---|
| 1 | before the fixes (18 scenarios) | 15 | 0 | 0 | 3 (SAFE_HOLD that did not resume) |
| 2 | with F1-F4 (23) | 21 | 2 | 0 | 0 |
| 3 | + R1-1, R1-3, C1-C4 (28) | 25 | 2 | 1 | 0 |
| 4 | full regression + PC sleep + 12-fault soak (31) | 27 | 3 | 1 | 0 |

Round 4 recovery times (s): engine kill 17.6, engine frozen 5 s 8.3 (no exit), frozen 20 s 35.7, Redis flush 14.9,
Redis restart 6.6, Redis down 60 s 64.3, PostgreSQL backends terminated 3.5, PostgreSQL restart 4.4, PostgreSQL
down 60 s 64.3 / 180 s 184.3, PostgreSQL frozen 20 s 23.6, etcd restart 4.0, etcd frozen 8 s 11.6 / 20 s 343.6
(its fence), etcd down 60 s 85.7, every container restarted 16.0 / frozen 30 s 33.7, log pipe unread 45 s 48.2,
Redis full 60 s 66.8, kill inside LEADER_INIT 36.5, 12 overlapping random faults 680.1.

## Checks

* Every scenario `PASS` or `PASS_AFTER_HOLD`, `etcd_data_loss` `SAFE_FAIL`, `open_terms` 1 at the end.
* `docker compose ls` still shows `xtnl-local` untouched; only `xtnl-chaos` changed.

## Rollback

Nothing to roll back on the live side. Remove the rig's stack and data:

```
docker compose -f deploy\chaos\docker-compose.chaos.yml down -v
```
