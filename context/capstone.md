---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
deck: "capstone"
day: 5
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/slides/capstone.html"
---

# Streaming and Change Data Capture

## Capstone: Capstone: the parcel lockers, defended with a live kill

For each participant: six minutes of talk, during which the assessor kills a processor and the participant shows and explains the recovery, then four minutes of questions

#### [capstone#title] Capstone: the parcel lockers, defended with a live kill

*SDAIA Academy · Streaming and Change Data Capture*

Capstone: For each participant: six minutes of talk, during which the assessor kills a processor and the participant shows and explains the recovery, then four minutes of questions

AI Engineering Track · 4 teaching days + capstone day · 6 min talk and demo · 4 min Q&A · DEV-DAT-203

#### [capstone#agenda] How the day runs

*Capstone day*

- **Opening**: the rubric and the defence format
- **Supervised check**: assistant off, on paper: window outputs and failure effects from timelines
- **Final preparation**: finish the pipeline, run the suite, push
- **Defences**: six minutes with a live kill, then four of questions
- **Reviews and next steps**: peer review, the trainer's review, the follow-up task

#### [capstone#rubric] The rubric

*How the capstone is scored · 50% of the course*

| Item | Value |
| --- | --- |
| Correctness suite: replays, crashes at the worst moments | 30% |
| Recovery: after the assessor's kill, shown and explained | 25% |
| Decision record: C1 to C3 backed by measured numbers | 20% |
| Latency and cost: measured, with assumptions | 15% |
| Responsible handling: no recipient contact anywhere | 10% |

#### [capstone#format] Six minutes of talk with a live kill, then four minutes of questions

*The defence*

- **1 · The pipeline.** Your design for C1 to C3, and what your suite proves, from its last run.
- **2 · The kill.** The assessor kills your loader while it runs. You restart it and show, with counts, checksums and the run log, that nothing was lost or counted twice.
- **3 · The decision.** Your choice for each request and the numbers behind it.

> **Then four minutes of questions** on your code, including any line an assistant generated: what it does and why it is there.

#### [capstone#supervised-check] 40 minutes, on paper

*Supervised check · assistant off*

Predict window outputs and failure effects from event timelines.

#### [capstone#final-prep] Final preparation · 150 minutes

*Before the first defence*

Run your suite on your seed, run chaos and a restart yourself, and push: the repository as it stands at the end of this block is what is marked.

#### [capstone#running-order] Who defends when

*Running order*

| # | Participant | Seed | # | Participant | Seed |
| --- | --- | --- | --- | --- | --- |
| 1 |  |  | 9 |  |  |
| 2 |  |  | 10 |  |  |
| 3 |  |  | 11 |  |  |
| 4 |  |  | 12 |  |  |
| 5 |  |  | 13 |  |  |
| 6 |  |  | 14 |  |  |
| 7 |  |  | 15 |  |  |
| 8 |  |  | 16 |  |  |

#### [capstone#now-presenting] Talk, with the kill

*Now defending*

##### Questions

#### [capstone#peer-review] Run a classmate's pipeline on a fresh clone, and try to break it

*Peer review · 45 minutes*

- Clone the repository of the participant after you in the running order
- Follow its README unaided: start, load, kill it with chaos at a moment you choose, restart
- Run its suite; read its decision record against its measurements
- Write one strength, one question and one suggestion as an issue on their repository

#### [capstone#review] What the pipelines showed

*Trainer review*

- **Strongest patterns.** What several pipelines got right.
- **Common gaps.** What most pipelines would fix next.
- **One surprise.** Something nobody expected.

#### [capstone#follow-up] One new event type, and a pipeline that still holds

*Follow-up task · within two weeks*

- The trainer opens an issue on your repository: the lockers start sending a new event type
- You register the change compatibly, handle it in the loader and the views, and extend your suite
- You run the suite and one chaos kill again, and update the decision record if a number moved
- About an hour; the issue, the commits and `out/suite.json` are the record

#### [capstone#what-next] Keep going

*After the course*

- **Your repository stays yours:** the suite is the proof; keep it passing
- **Next Academy course:** DEV-DAT-204 Data Quality, Contracts and Observability: contracts between producer and consumer teams, and monitoring for the pipelines you now build

#### [capstone#thanks] Thank you

*SDAIA Academy*

Streaming and Change Data Capture
