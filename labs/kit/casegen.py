"""The case data of the same-day delivery company, generated from a seed.

All of it is synthetic and coded: zones Z01 to Z12, merchants M-001, couriers C-0001, customers
K-00001, orders O-000001, payments P-000001, lockers L-01. There are no names, no phone numbers, no
card numbers and no real places. Times are seconds from the start of the replay ("event_time"),
never clock times.

What the replay plants, so that each lab has something to find:
- most events arrive within 5 seconds of their event time; some 6 to 90 seconds late (out of
  order); a few 120 to 400 seconds late; a handful 900 to 1,500 seconds late;
- about 1.5% of events are delivered twice (same event_id, same content);
- the payments workload authorises and captures within a few steps (a poller misses the first
  state), deletes failed attempts soon after inserting them, adds a column half way through, and
  carries one erasure request for a customer's contact details.
"""
from __future__ import annotations

import random

ZONES = [f"Z{i:02d}" for i in range(1, 13)]
REPLAY_SECONDS = 3600


def merchants(rng: random.Random, n: int = 24) -> dict[str, str]:
    return {f"M-{i:03d}": rng.choice(ZONES) for i in range(1, n + 1)}


def order_events(seed: int, n_orders: int = 1200, n_couriers: int = 60) -> list[dict]:
    """Every event of the replay, in event-time order, each once."""
    rng = random.Random(seed * 7919 + 1)
    shops = merchants(rng)
    couriers = [f"C-{i:04d}" for i in range(1, n_couriers + 1)]
    events: list[dict] = []
    # courier shifts and zone changes
    for c in couriers:
        t = rng.randint(0, 300)
        zone = rng.choice(ZONES)
        events.append({"type": "shift_started", "courier_id": c, "zone": zone, "event_time": t})
        while True:
            t += rng.randint(120, 300)
            if t >= REPLAY_SECONDS - 60:
                break
            zone = rng.choice(ZONES)
            events.append({"type": "zone_changed", "courier_id": c, "zone": zone, "event_time": t})
        events.append({"type": "shift_ended", "courier_id": c, "zone": zone,
                       "event_time": REPLAY_SECONDS - rng.randint(0, 60)})
    # orders
    for i in range(1, n_orders + 1):
        oid = f"O-{i:06d}"
        m = rng.choice(list(shops))
        zone = shops[m]
        cust = f"K-{rng.randint(1, 900):05d}"
        t0 = rng.randint(0, REPLAY_SECONDS - 600)
        fee = rng.randrange(1500, 4550, 50)
        base = {"order_id": oid, "zone": zone, "merchant_id": m}
        events.append({**base, "type": "order_created", "customer_id": cust, "fee": fee, "event_time": t0})
        courier = rng.choice(couriers)
        if rng.random() < 0.04:
            events.append({**base, "type": "order_cancelled", "event_time": t0 + rng.randint(30, 300)})
            continue
        t1 = t0 + rng.randint(20, 120)
        t2 = t1 + rng.randint(100, 480)
        t3 = t2 + rng.randint(300, 1200)
        events.append({**base, "type": "courier_assigned", "courier_id": courier, "event_time": t1})
        events.append({**base, "type": "picked_up", "courier_id": courier, "event_time": t2})
        events.append({**base, "type": "delivered", "courier_id": courier, "event_time": t3,
                       "late": t3 - t0 > 1500})
    events.sort(key=lambda e: (e["event_time"], e.get("order_id", ""), e.get("courier_id", ""), e["type"]))
    for n, e in enumerate(events, start=1):
        e["event_id"] = f"E-{n:06d}"
    return events


def arrivals(seed: int, events: list[dict] | None = None, duplicates: bool = True) -> list[dict]:
    """The events as the platform receives them: {"arrival": seconds, "event": {...}}, in arrival order.

    The delay distribution is the planted disorder; duplicates are redeliveries of the same event.
    """
    rng = random.Random(seed * 104729 + 3)
    events = events if events is not None else order_events(seed)
    out = []
    for e in events:
        r = rng.random()
        if r < 0.85:
            delay = rng.randint(0, 5)
        elif r < 0.97:
            delay = rng.randint(6, 90)
        elif r < 0.995:
            delay = rng.randint(120, 400)
        else:
            delay = rng.randint(900, 1500)
        arr = e["event_time"] + delay
        out.append({"arrival": arr, "event": e})
        if duplicates and rng.random() < 0.015:
            out.append({"arrival": arr + rng.randint(5, 60), "event": dict(e)})
    out.sort(key=lambda a: (a["arrival"], a["event"]["event_id"]))
    return out


# ---------------------------------------------------------------- payments workload

_NO_VOWELS = str.maketrans("AEUY", "2468")


def _token(rng: random.Random) -> str:
    """A coded card token. The vowels drawn (A, E, U, Y) are written as digits, so that a token has
    no vowel and cannot spell an ordinary word; a short run of consonants can still read as an
    abbreviation. The draws themselves are unchanged, so every other value of a seed stays the same."""
    return "TOK-" + "".join(rng.choice("ABCDEFGHJKMNPQRSTUVWXYZ") for _ in range(8)).translate(_NO_VOWELS)


def payments_workload(seed: int, n_initial: int = 300, n_steps: int = 600) -> dict:
    """The payments service's writes as a list of transactions.

    Returns {"initial": [rows], "steps": [{"t": seconds, "ops": [...]}, ...], "erased_customer": id,
    "ddl_step": index}. An op is ["insert", row], ["update", payment_id, {col: value}],
    ["delete", payment_id] or ["ddl", "ALTER TABLE ..."].
    """
    rng = random.Random(seed * 15485863 + 5)
    customers = [f"K-{i:05d}" for i in range(1, 401)]
    next_id = [1]

    def new_row(t: int, status: str) -> dict:
        pid = f"P-{next_id[0]:06d}"
        next_id[0] += 1
        cust = rng.choice(customers)
        method = rng.choices(["card", "wallet", "cash"], weights=[6, 3, 1])[0]
        return {
            "payment_id": pid,
            "order_id": f"O-{rng.randint(1, 1200):06d}",
            "customer_id": cust,
            "method": method,
            "card_token": _token(rng) if method == "card" else None,
            "payer_phone": "PHONE-" + cust.replace("-", ""),
            "payer_email": cust.replace("-", "").lower() + "@example.invalid",
            "amount": rng.randrange(1500, 9000, 25),
            "status": status,
            "updated_at": t,
        }

    initial = []
    for _ in range(n_initial):
        r = new_row(0, rng.choice(["captured", "captured", "captured", "refunded"]))
        initial.append(r)
    live = {r["payment_id"]: r["status"] for r in initial}
    steps: list[dict] = []
    pending_capture: list[tuple[int, str]] = []
    pending_delete: list[tuple[int, str]] = []
    ddl_step = n_steps // 2
    erasure_step = int(n_steps * 0.8)
    erased_customer = rng.choice(sorted({r["customer_id"] for r in initial}))
    have_channel = False
    for i in range(n_steps):
        t = 10 + i * 5
        ops: list = []
        if i == ddl_step:
            ops.append(["ddl", "ALTER TABLE payments ADD COLUMN channel TEXT"])
            have_channel = True
        elif i == erasure_step:
            for pid, row_cust in [(r["payment_id"], r["customer_id"]) for r in initial]:
                if row_cust == erased_customer and pid in live:
                    ops.append(["update", pid, {"payer_phone": None, "payer_email": None, "updated_at": t}])
        else:
            # captures due now (authorised a few steps ago: the poller rarely sees "authorised")
            for due, pid in [p for p in pending_capture if p[0] <= i]:
                pending_capture.remove((due, pid))
                if pid in live:
                    ops.append(["update", pid, {"status": "captured", "updated_at": t}])
                    live[pid] = "captured"
            for due, pid in [p for p in pending_delete if p[0] <= i]:
                pending_delete.remove((due, pid))
                if pid in live:
                    ops.append(["delete", pid])
                    del live[pid]
            r = rng.random()
            if r < 0.55:
                row = new_row(t, "authorised")
                if have_channel:
                    row["channel"] = rng.choice(["app", "web"])
                if row["customer_id"] == erased_customer:
                    row["customer_id"] = customers[-1]
                    row["payer_phone"] = "PHONE-" + customers[-1].replace("-", "")
                    row["payer_email"] = customers[-1].replace("-", "").lower() + "@example.invalid"
                ops.append(["insert", row])
                live[row["payment_id"]] = "authorised"
                pending_capture.append((i + rng.randint(1, 4), row["payment_id"]))
            elif r < 0.65:
                row = new_row(t, "failed")
                if have_channel:
                    row["channel"] = rng.choice(["app", "web"])
                if row["customer_id"] == erased_customer:
                    row["customer_id"] = customers[-1]
                    row["payer_phone"] = "PHONE-" + customers[-1].replace("-", "")
                    row["payer_email"] = customers[-1].replace("-", "").lower() + "@example.invalid"
                ops.append(["insert", row])
                live[row["payment_id"]] = "failed"
                pending_delete.append((i + rng.randint(2, 6), row["payment_id"]))
            elif r < 0.75:
                captured = [p for p, s in live.items() if s == "captured"]
                if captured:
                    pid = rng.choice(captured)
                    ops.append(["update", pid, {"status": "refunded", "updated_at": t}])
                    live[pid] = "refunded"
        if ops:
            steps.append({"t": t, "ops": ops})
    return {"initial": initial, "steps": steps, "erased_customer": erased_customer, "ddl_step_t": 10 + ddl_step * 5}


# ---------------------------------------------------------------- the capstone's new source

def locker_events(seed: int, n_lockers: int = 20, n_parcels: int = 900) -> list[dict]:
    """Parcel locker events (the capstone's new source), in event-time order, each once.

    A deposit carries the recipient's customer id and a coded contact ("PHONE-K00412"), which the
    locker uses to send the pick-up message; none of the capstone's requests needs either.
    """
    rng = random.Random(seed * 32452843 + 7)
    lockers = {f"L-{i:02d}": rng.choice(ZONES) for i in range(1, n_lockers + 1)}
    events = []
    for i in range(1, n_parcels + 1):
        parcel = f"PA-{i:05d}"
        locker = rng.choice(list(lockers))
        t0 = rng.randint(0, REPLAY_SECONDS * 2 - 900)
        base = {"parcel_id": parcel, "locker_id": locker, "zone": lockers[locker]}
        cust = f"K-{rng.randint(1, 900):05d}"
        events.append({**base, "type": "deposited", "compartment": rng.randint(1, 40), "event_time": t0,
                       "customer_id": cust, "recipient_phone": "PHONE-" + cust.replace("-", "")})
        r = rng.random()
        if r < 0.85:
            events.append({**base, "type": "collected", "event_time": t0 + rng.randint(60, 5400)})
        elif r < 0.95:
            events.append({**base, "type": "expired", "event_time": t0 + 5400})
        else:
            t1 = t0 + rng.randint(30, 600)
            events.append({**base, "type": "door_reopened", "event_time": t1})
            events.append({**base, "type": "collected", "event_time": t1 + rng.randint(60, 900)})
    events.sort(key=lambda e: (e["event_time"], e["parcel_id"], e["type"]))
    for n, e in enumerate(events, start=1):
        e["event_id"] = f"LE-{n:06d}"
    return events


def payment_status_changes(seed: int, arrivals_list: list[dict]) -> list[dict]:
    """The payments table as a changelog keyed by order: each status change with its event time.

    Authorised soon after the order, captured some minutes after delivery, voided after a
    cancellation; some payments fail once before they are authorised; some are refunded later.
    """
    rng = random.Random(seed * 49979687 + 11)
    first = {}
    for a in arrivals_list:
        e = a["event"]
        if "order_id" in e and (e["order_id"], e["type"]) not in first:
            first[(e["order_id"], e["type"])] = e["event_time"]
    out = []
    authorised_at = {}
    for (oid, typ), t in sorted(first.items(), key=lambda kv: (kv[0][0], kv[1])):
        if typ == "order_created":
            if rng.random() < 0.05:
                out.append({"order_id": oid, "status": "failed", "event_time": t + rng.randint(2, 10)})
                authorised_at[oid] = t + rng.randint(300, 2400)
            else:
                authorised_at[oid] = t + rng.randint(2, 20)
            out.append({"order_id": oid, "status": "authorised", "event_time": authorised_at[oid]})
        elif typ == "delivered":
            t_cap = max(t + rng.randint(30, 300), authorised_at.get(oid, t) + 30)
            out.append({"order_id": oid, "status": "captured", "event_time": t_cap})
            if rng.random() < 0.08:
                out.append({"order_id": oid, "status": "refunded", "event_time": t_cap + rng.randint(600, 2400)})
        elif typ == "order_cancelled":
            out.append({"order_id": oid, "status": "voided", "event_time": t + 5})
    out.sort(key=lambda c: (c["event_time"], c["order_id"]))
    for n, c in enumerate(out, start=1):
        c["change_id"] = f"PC-{n:06d}"
    return out
