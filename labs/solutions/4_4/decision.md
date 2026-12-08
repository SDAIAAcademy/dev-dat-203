# Decision record: streaming, micro-batch or batch

For each request: the choice (streaming, micro-batch or batch), the evidence from your run
(freshness, work per commit, running cost per day) and what would change your mind.
The numbers below come from one reference run with seed 203. Times in milliseconds were measured on
one computer and will differ on yours; the freshness figures are seconds of the replay and do not.

## R1: deliveries per zone in the last 15 minutes on the dispatch screen, no older than 30 seconds

- Choice: streaming into the table with short commits (5 s), and the view kept up to date per commit
- Evidence: Lab 4.3 measured freshness p95 of 4 s at a 5 s interval and 28 s at 30 s, too close to the 30 s limit once the view's own delay is added; keeping the view up to date took about 7 ms per commit against about 38 ms to recompute it, and the screen reads the view in well under 1 ms. The cost is a process that holds a core all day: 24 core-hours against 0.54 for a micro-batch every 15 minutes. The 577 small files that 5 s commits made in one hour of replay need compaction, which Lab 4.3 showed keeps the same rows.
- What would change it: if the dispatch lead accepted data up to a minute old, a 30 s micro-batch on a shared cluster would meet the need for a fraction of the cost.
- Proposed by / approved by: the data engineer who built the pipeline proposes; the dispatch lead approves the 30-second budget and the head of operations the running cost; the engineer does not approve their own change

## R2: each merchant's monthly statement of delivered orders and fees, final after the month closes

- Choice: batch, once after the month closes, from the table
- Evidence: nobody reads the statement before the month closes, so freshness buys nothing; a nightly or monthly batch costs about 0.006 core-hours a day on this run's sizes. The table's versions let the statement name the exact version it was computed from, so it can be reproduced when a merchant questions it.
- What would change it: if merchants were given a running statement during the month, that part would move to a micro-batch; the final statement would stay a batch.
- Proposed by / approved by: the data engineer who built the pipeline proposes; the head of operations approves; the payments engineer, who owns the fees, signs off the figures, and the statement run is not approved by the person who wrote it

## R3: the late-delivery rate per zone, read in the morning meeting and checked every hour at the peak

- Choice: micro-batch every 15 minutes (hourly would also meet the need)
- Evidence: the hourly check needs data no older than about an hour; a micro-batch every 15 minutes gives that for about 0.54 core-hours a day against 24 for an always-on process. The incremental view matched the full SQL after all 134 commits (0 mismatches), so the rate is the same whichever way it is computed.
- What would change it: if late deliveries had to trigger an action at once (a message to the dispatch lead within a minute), it would join R1's stream.
- Proposed by / approved by: the data engineer who built the pipeline proposes; the head of operations approves; a second engineer reviews the job before it runs on the shared schedule
