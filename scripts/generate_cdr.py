"""
TeleFlow CDR Generator
Generates realistic Call Detail Records for Egyptian telecom simulation.
Produces 500K rows per day, or 3.5M across the seven-day default backfill.
"""

import argparse
import csv
import os
import random
import uuid
from datetime import datetime, timedelta
from pathlib import Path

# ── Config ────────────────────────────────────────────────────────────────────
NUM_DAYS = 7
RECORDS_PER_DAY = 500_000          # 3.5M across seven default days
OUTPUT_DIR = Path("/opt/airflow/data/raw")
SEED = 42

random.seed(SEED)

# ── Reference data ────────────────────────────────────────────────────────────
# Egyptian mobile prefixes (Vodafone, Orange, Etisalat, WE)
VODAFONE_PREFIXES = ["010"]
ORANGE_PREFIXES   = ["012"]
ETISALAT_PREFIXES = ["011"]
WE_PREFIXES       = ["015"]
ALL_PREFIXES      = VODAFONE_PREFIXES + ORANGE_PREFIXES + ETISALAT_PREFIXES + WE_PREFIXES

# Cairo + Giza cell towers (realistic IDs)
CELL_TOWERS = (
    [f"CAI-MAADI-{i:03d}"    for i in range(1, 11)] +
    [f"CAI-NASR-{i:03d}"     for i in range(1, 9)]  +
    [f"CAI-DOWNTOWN-{i:03d}" for i in range(1, 7)]  +
    [f"GIZ-6OCT-{i:03d}"     for i in range(1, 8)]  +
    [f"GIZ-HARAM-{i:03d}"    for i in range(1, 6)]  +
    [f"ALX-SMOUHA-{i:03d}"   for i in range(1, 6)]
)

CALL_TYPES   = ["VOICE", "SMS", "DATA"]
CALL_WEIGHTS = [0.55,     0.25,  0.20]   # realistic distribution

CALL_STATUSES   = ["CONNECTED", "DROPPED", "BUSY", "NO_ANSWER"]
STATUS_WEIGHTS  = [0.78,         0.08,      0.07,   0.07]

# Subscriber pool — fixed set so we get real usage patterns
NUM_SUBSCRIBERS = 5_000

def random_msisdn(prefix_list=ALL_PREFIXES):
    prefix = random.choice(prefix_list)
    number = "".join([str(random.randint(0, 9)) for _ in range(8)])
    return f"+2{prefix}{number}"

SUBSCRIBER_POOL = [random_msisdn() for _ in range(NUM_SUBSCRIBERS)]

# Small fraud cluster — a handful of numbers with abnormally high call volume
FRAUD_CANDIDATES = random.sample(SUBSCRIBER_POOL, 30)


def generate_duration(call_type: str, status: str) -> int:
    if status in ("BUSY", "NO_ANSWER"):
        return 0
    if call_type == "SMS":
        return 0
    if call_type == "DATA":
        return random.randint(30, 3600)
    # VOICE
    return random.randint(10, 1800)


def generate_day(date: datetime, n_records: int) -> list[dict]:
    rows = []
    # Boost fraud candidates to ~3x normal call frequency
    weighted_pool = SUBSCRIBER_POOL + FRAUD_CANDIDATES * 2

    for _ in range(n_records):
        caller = random.choice(weighted_pool)
        callee = random.choice(SUBSCRIBER_POOL)
        while callee == caller:
            callee = random.choice(SUBSCRIBER_POOL)

        call_type  = random.choices(CALL_TYPES,   CALL_WEIGHTS)[0]
        status     = random.choices(CALL_STATUSES, STATUS_WEIGHTS)[0]
        duration   = generate_duration(call_type, status)
        tower      = random.choice(CELL_TOWERS)
        roaming    = random.random() < 0.04        # 4% roaming rate

        # Timestamp — skewed toward business hours + evening peak
        hour_weights = (
            [0.5]*6 +    # 00-05 low
            [1.5]*3 +    # 06-08 morning rise
            [3.0]*4 +    # 09-12 business
            [2.5]*3 +    # 13-15 afternoon
            [2.0]*3 +    # 16-18 late afternoon
            [4.0]*3 +    # 19-21 evening peak
            [2.0]*2      # 22-23 wind down
        )
        hour   = random.choices(range(24), hour_weights)[0]
        minute = random.randint(0, 59)
        second = random.randint(0, 59)
        ts     = date.replace(hour=hour, minute=minute, second=second)

        rows.append({
            "cdr_id":           str(uuid.uuid4()),
            "caller_msisdn":    caller,
            "callee_msisdn":    callee,
            "call_start_ts":    ts.strftime("%Y-%m-%d %H:%M:%S"),
            "duration_seconds": duration,
            "call_type":        call_type,
            "cell_tower_id":    tower,
            "roaming_flag":     int(roaming),
            "call_status":      status,
            "ingestion_date":   date.strftime("%Y-%m-%d"),
        })

    return rows


def main():
    parser = argparse.ArgumentParser(description="Generate simulated Egyptian CDRs.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--date", help="Generate one daily file for YYYY-MM-DD.")
    mode.add_argument(
        "--start-date",
        default="2024-01-01",
        help="Start date for a multi-day backfill (default: 2024-01-01).",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=NUM_DAYS,
        help=f"Number of days in the backfill when --date is not set (default: {NUM_DAYS}).",
    )
    args = parser.parse_args()

    if args.days < 1:
        parser.error("--days must be a positive integer")

    date_value = args.date or args.start_date
    try:
        start_date = datetime.strptime(date_value, "%Y-%m-%d")
    except ValueError:
        parser.error("date values must use YYYY-MM-DD format")

    day_count = 1 if args.date else args.days
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    total = 0
    for day_offset in range(day_count):
        date = start_date + timedelta(days=day_offset)
        date_str = date.strftime("%Y-%m-%d")
        filepath = OUTPUT_DIR / f"cdr_{date_str}.csv"

        rows = generate_day(date, RECORDS_PER_DAY)
        # Shuffle so records aren't time-ordered (realistic raw dump)
        random.shuffle(rows)

        with open(filepath, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=rows[0].keys())
            writer.writeheader()
            writer.writerows(rows)

        total += len(rows)
        print(f"  ✓ {filepath.name}  ({len(rows):,} records)")

    print(f"\nTotal CDR records generated: {total:,}")
    print(f"Output directory: {OUTPUT_DIR}")


if __name__ == "__main__":
    print("TeleFlow CDR Generator — starting...\n")
    main()
