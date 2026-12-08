# The labs

Sixteen labs, one per session, each a page in this folder (`D<day>_<session>_*.html`), and the
capstone starter. They all work on the same-day delivery company's synthetic events and run on
your own computer with uv; no lab needs a container, an account, a hosted service or a model.

## Starting and checking a lab

From the course folder:

    uv run --project labs labs/kit/lab.py list                    the labs and which ones you started
    uv run --project labs labs/kit/lab.py start 3.2 --seed N      a fresh folder 3.2, with your seed
    uv run --project labs labs/kit/lab.py run 3.2                 run the lab's work.py in its folder
    uv run --project labs labs/kit/lab.py chaos 4.2 --kill-after 1.5
                                                                  run it and kill the process hard
    uv run --project labs labs/kit/lab.py check 3.2               is the evidence of the lab there?
    uv run --project labs labs/kit/lab.py start 3.2 --discard     throw your 3.2 folder away, start again

The workspace is `dd203-labs` beside the course folder; set `DD203_WS` or pass `--ws` to put it
elsewhere. Every lab starts from a supplied state written by the kit (its data, generated from the
seed, and a `work.py` to complete), so a lab never depends on your result of an earlier one. The
default seed is 203; for the graded labs the trainer gives each participant a seed of their own.

Each `work.py` says at the top what to run and which parts are yours: the functions that raise
`NotImplementedError`. A run stops at the first of them with `not written yet: ...`. Checks print
one line per piece of evidence, then PASS or NOT DONE YET. They check properties of your results
against the lab's own data (every event once, per-key order, equal checksums), and print no
expected figure.

## The stand-ins

The catalog's tools are capability slots; the kit has a small stand-in for each, in plain Python,
so that you write the mechanism the real tool hides:

| Slot | In the kit | File |
|---|---|---|
| Distributed log | topics, partitions, offsets, consumer groups, retention, compaction with tombstones | `kit/eventlog.py` |
| Change data capture | a payments database (SQLite) whose change journal is kept by the database layer with its own triggers, standing in for the write-ahead log that a connector reads through a replication slot; the payments service is never touched | `kit/paydb.py` |
| Event schemas with a registry | Avro through fastavro, compatibility checked by schema resolution | `kit/registry.py` |
| Stream processor | your own operators in each lab's `work.py` | |
| Open table format | data files and a commit log, with idempotent commits, compaction and vacuum | `kit/tablefmt.py` |

The stand-ins write their files with plain writes and renames, without forcing them to disk: a
killed process leaves them whole, a power cut might not.

## What is in this folder

| Path | What it is |
|---|---|
| `D*.html` | the lab pages |
| `capstone/README.md` | the capstone brief |
| `kit/lab.py`, `kit/checks.py`, `kit/prepare.py`, `kit/common.py` | the kit: start, run, chaos, check, list |
| `kit/casegen.py` | the synthetic case data, generated from a seed |
| `kit/start/` | the files each lab starts with, and the capstone starter |
| `solutions/` | the reference work of Labs 1.1 to 4.4, and `run.py` |
| `_tools/make_starts.py` | writes each lab's starting `work.py` from its reference |
| `_tools/slide_numbers.py` | computes every number on the slides, from examples that differ from the labs' data |
| `_tools/make_bank.py` | writes `assessments/bank.json` and prints its statistics |
| `pyproject.toml`, `uv.lock` | the labs' environment: Python 3.11 or later and fastavro |

The capstone has no reference solution here: see the course README.

## Running the reference solutions

    uv run --project labs labs/solutions/run.py 2.2               one lab
    uv run --project labs labs/solutions/run.py all               all sixteen
    uv run --project labs labs/solutions/run.py all --untouched   and check each untouched start first

Each lab is started by the kit in the workspace (`DD203_WS`, or `dd203-solutions` beside the
course folder), the reference files are copied over the start, the lab's commands run as the page
gives them, and the lab's check runs. With `--untouched` the check also runs on the untouched
start, which must say NOT DONE YET. Times printed by the labs are measured on your computer.

## The data

All data is synthetic, made by `kit/casegen.py` from the seed: zones `Z01` to `Z12`, merchants
`M-001`, couriers `C-0001`, customers `K-00001`, orders `O-000001`, payments `P-000001`, events
`E-000001`, lockers `L-01` and parcels `PA-00001`. Event times are seconds from the start of the
replay. Contact fields are codes such as `PHONE-K00412` and `k00412@example.invalid`; card tokens
are `TOK-` and eight consonants and digits: with no vowel a token cannot spell an ordinary word,
though a short run of consonants can still read as an abbreviation. There are no names, no phone numbers, no card numbers and no real places. The masking key of Lab 2.3, `dd203_demo_mask_key_not_a_secret`, is a course value.
