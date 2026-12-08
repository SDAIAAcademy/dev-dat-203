# Capstone brief: the parcel lockers

Individual. AI-full: you may use an assistant for anything, and you explain every line in the
defence, generated or not. Only the course's synthetic data goes into an assistant.

## The new source

The same-day delivery company has installed parcel lockers, L-01 to L-20, in its zones. A courier
deposits a parcel in a compartment; the recipient collects it; a parcel not collected in 90
minutes expires and goes back. Each locker sends its events to the topic `locker-in`, keyed by
locker: `deposited` (with the compartment, the recipient's customer id and a coded contact the
locker uses for the pick-up message), `collected`, `expired` and `door_reopened`. As on Days 1
to 4, the events arrive late, out of order and sometimes twice, and a few cannot be used at all.

## The three requests

| | Request | From |
|---|---|---|
| C1 | Free compartments per locker on the courier app, no older than one minute | the dispatch lead |
| C2 | Parcels waiting more than 60 minutes per zone, read every hour | the dispatch lead |
| C3 | Each locker's month: deposits, collections, expiries, door reopenings and the median time to collect | the head of operations |

## What you build

Start from the starter, with the seed your trainer gives you:

    uv run --project labs labs/kit/lab.py start capstone --seed N

The folder `dd203-labs/capstone` becomes your repository: `git init` there, commit the starter as
your first commit, and push it to a public GitHub repository of your own. The kit's modules
(`labs/kit/`) are imported from the course folder; say so in your README, or copy the ones you use.

`work.py` gives you the source (`setup()`), the loader (`load_batch()` and `run_loader()`, Lab
4.2's design), the modes and the measurement harness. You write:

1. `to_row()`: what a usable record is, and which fields the table keeps. No recipient contact and
   no field the requests do not need reaches the table.
2. `open_view()` and `refresh_view()`: the live view of C1 in `serving.db`, kept up to date from
   the table's commits, so that a crash between the table and the view loses nothing and counts
   nothing twice.
3. `waiting_by_zone()` and `locker_report()`: C2 and C3, computed from the table by event time.
4. `correctness_suite()`: at least five tests that replay the topic and prove the pipeline,
   crashes at the worst moments among them. A good suite fails on a loader or view that loses or
   repeats; try it by breaking your own code on purpose.
5. `decision.md`: for C1 to C3, the choice (streaming, micro-batch or batch), the evidence with
   numbers from `measure` and your suite, what would change your mind, and who proposes and who
   approves, by role.

Run it as the defence will:

    uv run --project labs labs/kit/lab.py chaos capstone --kill-after 1.0
    uv run --project labs labs/kit/lab.py run capstone
    uv run --project labs labs/kit/lab.py run capstone status
    uv run --project labs labs/kit/lab.py run capstone reports
    uv run --project labs labs/kit/lab.py run capstone measure
    uv run --project labs labs/kit/lab.py run capstone suite
    uv run --project labs labs/kit/lab.py check capstone

If chaos reports that the process finished by itself, start again with `--discard` and a smaller
`--kill-after`. The check says whether the evidence is in place (a suite of five or more passing
tests, a kill and a restart in the run log, the measurements, no recipient contact in your outputs,
a decision record with numbers). It does not mark the capstone and holds no expected result: the
rubric does, with the trainer's own verification on your seed.

## What you submit

A public GitHub repository link, with the history kept: the code, `out/suite.json`,
`out/measures.json`, `out/runs.log` with at least one kill and its recovery, `decision.md`, and a
README that says how to run it. Commit the outputs, not `log/`, `tables/` or `serving.db`, which
the pipeline rebuilds from the seed.

## The defence

Ten minutes. Six minutes of talk, during which the assessor kills a processor and you show and
explain the recovery with counts, checksums and the run log; then four minutes of questions on
your code. The rubric and its weights are in the course README.
