"""Simulates the SaaS application writing to its operational Postgres database.

Every INSERT / UPDATE / DELETE here becomes a change event via Debezium (logical replication),
so this is what drives the CDC half of the pipeline: new tickets, first responses (some of them
breaching SLA), resolutions, invoices issued and paid, plan upgrades, cancellations and a few
deletes of tickets opened by mistake.
"""

from __future__ import annotations

import argparse
import csv
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg

PLANS = {"Starter": 25, "Growth": 60, "Enterprise": 110}
# first-response target (minutes) by plan and priority - used to make ~25% of responses breach
TARGET = {
    "Enterprise": {"P1": 15, "P2": 60, "P3": 240, "P4": 480},
    "Growth": {"P1": 30, "P2": 120, "P3": 480, "P4": 1440},
    "Starter": {"P1": 60, "P2": 240, "P3": 1440, "P4": 2880},
}


SEED_CSV = Path(__file__).resolve().parents[3] / "oltp" / "seed_accounts.csv"


def load_seed_accounts(path: Path = SEED_CSV) -> list[dict]:
    """The same customers as the analytics warehouse (exported from enterprise-data-ai-assistant),
    so streamed usage, tickets and SLA breaches join to account names, segments and CSMs there."""
    with Path(path).open() as f:
        return list(csv.DictReader(f))


def seed(con: psycopg.Connection, rng: random.Random) -> None:
    now = datetime.now(UTC)
    with con.cursor() as cur:
        cur.execute("SELECT count(*) FROM app.accounts")
        if cur.fetchone()[0]:
            return
        for i, a in enumerate(load_seed_accounts(), start=1):
            cur.execute(
                "INSERT INTO app.accounts VALUES (%s, %s, %s, %s, %s)",
                (
                    a["account_id"],
                    a["account_name"],
                    a["segment"],
                    a["region"],
                    now - timedelta(days=rng.randint(60, 700)),
                ),
            )
            cur.execute(
                "INSERT INTO app.subscriptions VALUES (%s, %s, %s, %s, %s, 'active', %s, now())",
                (
                    f"SUB-{i:04d}",
                    a["account_id"],
                    a["plan_name"],
                    int(a["seats"]),
                    a["mrr"],
                    now - timedelta(days=rng.randint(30, 600)),
                ),
            )
    con.commit()


def simulate(con: psycopg.Connection, rng: random.Random, n_ops: int) -> dict[str, int]:
    counts = dict.fromkeys(
        [
            "ticket_created",
            "ticket_responded",
            "ticket_resolved",
            "ticket_deleted",
            "invoice_issued",
            "invoice_paid",
            "upgrade",
            "cancel",
        ],
        0,
    )
    now = datetime.now(UTC)
    with con.cursor() as cur:
        cur.execute("SELECT a.account_id, s.plan_name FROM app.accounts a JOIN app.subscriptions s USING (account_id)")
        plan_of = dict(cur.fetchall())
        accounts = sorted(plan_of)
        t_seq = inv_seq = 0
        cur.execute("SELECT coalesce(max(substr(ticket_id, 5)::int), 0) FROM app.support_tickets")
        t_seq = cur.fetchone()[0]
        cur.execute("SELECT coalesce(max(substr(invoice_id, 5)::int), 0) FROM app.invoices")
        inv_seq = cur.fetchone()[0]
        for _ in range(n_ops):
            op = rng.choices(
                ["ticket", "respond", "resolve", "invoice", "pay", "upgrade", "cancel", "delete"],
                [30, 25, 12, 12, 10, 5, 2, 2],
            )[0]
            acct = rng.choice(accounts)
            if op == "ticket":
                t_seq += 1
                cur.execute(
                    "INSERT INTO app.support_tickets (ticket_id, account_id, priority, status, created_at) "
                    "VALUES (%s, %s, %s, 'open', %s)",
                    (
                        f"TKT-{t_seq:06d}",
                        acct,
                        rng.choices(["P1", "P2", "P3", "P4"], [10, 20, 45, 25])[0],
                        now - timedelta(minutes=rng.randint(30, 3000)),
                    ),
                )
                counts["ticket_created"] += 1
            elif op == "respond":
                cur.execute(
                    "SELECT t.ticket_id, t.priority, t.created_at, s.plan_name FROM app.support_tickets t "
                    "JOIN app.subscriptions s USING (account_id) WHERE t.status = 'open' "
                    "ORDER BY t.ticket_id LIMIT 1 OFFSET %s",
                    (rng.randint(0, 5),),
                )
                row = cur.fetchone()
                if row:
                    tid, prio, created, plan = row
                    target = TARGET[plan][prio]
                    minutes = target * (rng.uniform(1.1, 3.0) if rng.random() < 0.25 else rng.uniform(0.1, 0.95))
                    cur.execute(
                        "UPDATE app.support_tickets SET status = 'responded', first_response_at = %s, "
                        "updated_at = now() WHERE ticket_id = %s",
                        (created + timedelta(minutes=minutes), tid),
                    )
                    counts["ticket_responded"] += 1
            elif op == "resolve":
                cur.execute(
                    "UPDATE app.support_tickets SET status = 'resolved', resolved_at = now(), updated_at = now() "
                    "WHERE ticket_id = (SELECT ticket_id FROM app.support_tickets WHERE status = 'responded' "
                    "ORDER BY ticket_id LIMIT 1)"
                )
                counts["ticket_resolved"] += cur.rowcount
            elif op == "delete":
                cur.execute(
                    "DELETE FROM app.support_tickets WHERE ticket_id = (SELECT ticket_id FROM "
                    "app.support_tickets WHERE status = 'open' ORDER BY ticket_id DESC LIMIT 1)"
                )
                counts["ticket_deleted"] += cur.rowcount
            elif op == "invoice":
                inv_seq += 1
                cur.execute("SELECT mrr FROM app.subscriptions WHERE account_id = %s", (acct,))
                cur.execute(
                    "INSERT INTO app.invoices (invoice_id, account_id, amount, status, issued_at) "
                    "VALUES (%s, %s, %s, 'open', now())",
                    (f"INV-{inv_seq:06d}", acct, cur.fetchone()[0]),
                )
                counts["invoice_issued"] += 1
            elif op == "pay":
                cur.execute(
                    "UPDATE app.invoices SET status = 'paid', paid_at = now(), updated_at = now() "
                    "WHERE invoice_id = (SELECT invoice_id FROM app.invoices WHERE status = 'open' "
                    "ORDER BY invoice_id LIMIT 1)"
                )
                counts["invoice_paid"] += cur.rowcount
            elif op == "upgrade" and plan_of[acct] != "Enterprise":
                new = "Growth" if plan_of[acct] == "Starter" else "Enterprise"
                cur.execute(
                    "UPDATE app.subscriptions SET plan_name = %s, seats = seats + 10, "
                    "mrr = (seats + 10) * %s, updated_at = now() WHERE account_id = %s",
                    (new, PLANS[new], acct),
                )
                plan_of[acct] = new
                counts["upgrade"] += 1
            elif op == "cancel":
                cur.execute(
                    "UPDATE app.subscriptions SET status = 'cancelled', updated_at = now() "
                    "WHERE account_id = %s AND status = 'active'",
                    (acct,),
                )
                counts["cancel"] += cur.rowcount
            con.commit()  # one transaction per business operation, like the real app
    return counts


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ops", type=int, default=400)
    ap.add_argument("--seed", type=int, default=11)
    ap.add_argument("--url", default=None)
    a = ap.parse_args()
    from pipeline.config import Config

    rng = random.Random(a.seed)
    with psycopg.connect(a.url or Config().oltp_url) as con:
        seed(con, rng)
        print(simulate(con, rng, a.ops))


if __name__ == "__main__":
    main()
