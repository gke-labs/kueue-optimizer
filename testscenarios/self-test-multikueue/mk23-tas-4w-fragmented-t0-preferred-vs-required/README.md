# MK23: 4-Worker Fragmented `t0` TAS: `required` Lands on Intact Rack (`worker-04`) While `preferred` Falls Back

- **Category:** 5. TAS vs. No-TAS in MultiKueue
- **Cluster Topology:** `1` Management (`management/`) + `4` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md), [`worker-04`](worker-04/README.md))
- **Feature Focus:** With `worker-01..03` rack-fragmented and only `worker-04` holding an intact `4`-node rack at `t0`, `arr-req-rack` targets `worker-04` immediately (`< 3s`) and `arr-pref-rack` (`podset-preferred-topology`) degrades gracefully to split-rack on `worker-01..03`

## Scenario Setup

4 TAS workers (`8n × 4 TPU` each = `128 TPUs`). `t0`: `worker-01..03` each hold `1` node in Rack 0 + `1` node in Rack 1; `worker-04` holds Rack 0 (`4` nodes) leaving Rack 1 free (`14s`). Arrivals: `arr-req-rack` (`podset-required-topology: 2x2x4`, `t=1s`) and `arr-pref-rack` (`podset-preferred-topology: 2x2x4`, `t=2s`).

## Expected Behavior

`arr-req-rack` immediately finds `worker-04` Rack 1 (`wait < 3s`), and `arr-pref-rack` falls back to `3+1` cross-rack placement on one of `worker-01..03` without waiting `14s` (`9/9` complete).

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk23-tas-4w-fragmented-t0-preferred-vs-required
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
- [`worker-03/README.md`](worker-03/README.md)
- [`worker-04/README.md`](worker-04/README.md)
