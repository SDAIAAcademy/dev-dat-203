---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
lab: "4.4"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/labs/D4_4_views_and_cost.html"
---

# Lab 4.4 · Stream into a table and serve a low-latency view (part 2 of 2)

Keep the dispatch screen's view up to date from each commit, check it against the full SQL, measure the cost of each mode, and write a decision record for three requests

Day 4 · Session 4: Views, latency budgets and running cost

### Goal

The dispatch screen's view (deliveries and late deliveries per zone) kept up to date from each table commit and checked against the full SQL after every commit; the work and the running cost of each mode measured; and a decision record that chooses streaming, micro-batch or batch for three requests, with the evidence.

## What you need

- The three requests, in `decision.md` in the lab's folder
- The course's cost assumption, printed by the run: 20 seconds of start-up per run; a streaming process holds a core all day
- AI policy: **tutor**. Graded with Lab 4.3: start with your seed

### Start the lab and read the three requests 3 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py start 4.4 --seed N
```

R1, R2 and R3 come from the dispatch lead, finance and the head of operations: who reads the figure, how fresh it must be, how often.

### Write apply_increment() 8 min

Fold the rows of one commit into the view, in one transaction. The full recomputation is given; after every commit the run compares the two.

### Run; read the timings and the cost 6 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 4.4
```

Milliseconds per commit to keep the view up to date and to recompute it; to answer the screen from the view and with the GROUP BY; and a day's running cost of each mode in core-hours. The milliseconds are this computer's: compare them with each other.

### Write decision.md 13 min

For each request: the choice, the evidence from your runs of Labs 4.3 and 4.4 with numbers, what would change your mind, and who proposes and who approves, by role.

### Run the check 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 4.4
uv run --project labs labs/kit/lab.py check 4.4
```

### ✱ Stretch

Price R1 again with a 60-second budget: what would you change?

## Check yourself

1. Why does keeping the view up to date cost less per commit than recomputing it, and when would that stop being true?
2. Which request does a streaming process serve that no schedule can, and what does it cost a day?
3. Who should approve each choice, and why not the engineer who built the pipeline?
