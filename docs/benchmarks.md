# Benchmarks

How tenure is measured against Ringpop, the membership and placement library Temporal uses, and
where to find the results. This is the only page of the repository that states performance numbers,
apart from the routing measurements in the [routing guide](routing.md#measurements).

**No result set is published yet.** The benchmarks, the commands and the runbooks below exist and
anyone can run them. Numbers appear here once they come from the machines described under
[Where results come from](#where-results-come-from).

## What is measured

| Environment | What runs | Compared with |
|---|---|---|
| E1 | Go benchmarks of placement and runtime calls, in one process | Ringpop's hash ring, built as Temporal builds it |
| E2 | placement statistics: how evenly shards and keys spread, and how many move when members change | the same hash ring |
| E3 | a small sharded service on Kubernetes through rolling deploys, crashes and scaling | variants of tenure: with slots, without them, and as a StatefulSet |
| E4 | a Temporal cluster under a constant load of workflows through a rolling deploy, a crash and a scale-up | upstream Temporal on Ringpop |

Every environment gives both sides the same members, keys and load.

## Where results come from

- E1 runs on one machine with fixed hardware and the `performance` CPU governor, through the
  [bench](../.github/workflows/bench.yml) workflow. Each benchmark runs 10 times.
- E2 is computed and depends on nothing but the code, so every machine gives the same files.
- E3 and E4 run on a Kubernetes cluster of several machines. Each experiment runs 5 times on E3
  and 3 times per configuration on E4.

Runs on a laptop or on kind show that the runbooks work. They are not results, and the tools mark
them as trials.

## Result sets

Each result set is a directory under `bench/results/` with the raw output of every run, an
`env.json` that describes the machines, the versions and the commands, and a `summary.md`. The
command `benchreport` computes the summary from the raw output, and a test checks that the
committed summary is what it computes. It refuses a set that lacks a file, a setting or a
repetition.

Every summary has a section **Where tenure loses**. It lists each measure on which tenure did worse
than what it is compared with, also where the reason is a choice tenure made on purpose.

## Running the benchmarks

From the repository root:

```sh
# E1
GOWORK=off go -C bench test -run '^$' -bench . -benchmem -count 10 ./ > micro.txt
GOWORK=off go -C bench test -tags purego -run '^$' -bench . -benchmem -count 10 ./ > micro-purego.txt

# E2
GOWORK=off go -C bench run ./cmd/placement -out <dir>

# E3 and E4: each script explains its settings when it is run without arguments
bench/e3/run.sh
bench/temporal/run.sh

# the summary of a result set
GOWORK=off go -C bench run ./cmd/benchreport <dir>
```

## Regressions

Once the first E1 set is published, its raw output becomes the baseline in `bench/baseline/`. The
weekly run then fails when a benchmark is significantly slower than its budget in
`bench/budgets.json` allows, or when it allocates more. The baseline changes only together with a
new published set.
