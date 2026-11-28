"""Generates fake seller signup data and writes it as a raw CSV file.

The data is messy on purpose, the way real upstream data usually is:
extra spaces, mixed case emails, phone numbers in different formats,
and some rows sent twice. The silver layer cleans all of this up.
"""

import argparse
import csv
import random
from datetime import datetime, timedelta

from faker import Faker

from src.config import LANDING_DIR

COUNTRIES = ["US", "GB", "DE", "IN", "JP", "CA", "MX"]
COUNTRY_WEIGHTS = [40, 12, 10, 15, 8, 8, 7]

COLUMNS = [
    "seller_id",
    "business_name",
    "full_name",
    "email",
    "phone",
    "street",
    "city",
    "state",
    "country",
    "bank_account",
    "signup_ts",
]


def messy_phone(digits: str, rng: random.Random) -> str:
    """Returns the same 10 digit number in one of several formats."""
    a, b, c = digits[:3], digits[3:6], digits[6:]
    formats = [
        f"({a}) {b}-{c}",
        f"{a}-{b}-{c}",
        f"{a}.{b}.{c}",
        f"+1 {a} {b} {c}",
        digits,
    ]
    return rng.choice(formats)


def messy_text(value: str, rng: random.Random) -> str:
    """Sometimes adds stray spaces around a value."""
    if rng.random() < 0.15:
        return f"  {value} "
    return value


def make_seller(seller_num: int, fake: Faker, rng: random.Random, start: datetime, days: int) -> dict:
    first, last = fake.first_name(), fake.last_name()
    email = f"{first}.{last}{rng.randint(1, 999)}@{fake.free_email_domain()}"
    if rng.random() < 0.3:
        email = email.upper() if rng.random() < 0.5 else email.title()

    phone_digits = "".join(str(rng.randint(0, 9)) for _ in range(10))
    signup_ts = start + timedelta(seconds=rng.randint(0, days * 24 * 3600))

    return {
        "seller_id": f"S{seller_num:07d}",
        "business_name": messy_text(fake.company(), rng),
        "full_name": messy_text(f"{first} {last}", rng),
        "email": messy_text(email, rng),
        "phone": messy_phone(phone_digits, rng),
        "street": fake.street_address(),
        "city": fake.city(),
        "state": fake.state_abbr(),
        "country": rng.choices(COUNTRIES, weights=COUNTRY_WEIGHTS)[0],
        "bank_account": fake.bban(),
        "signup_ts": signup_ts.strftime("%Y-%m-%d %H:%M:%S"),
    }


def generate(num_sellers: int, days: int, duplicate_rate: float, seed: int) -> str:
    rng = random.Random(seed)
    fake = Faker("en_US")
    Faker.seed(seed)

    start = datetime(2026, 1, 1)
    rows = [make_seller(i, fake, rng, start, days) for i in range(1, num_sellers + 1)]

    # Upstream systems sometimes send the same record twice.
    duplicates = rng.sample(rows, int(num_sellers * duplicate_rate))
    rows.extend(dict(r) for r in duplicates)
    rng.shuffle(rows)

    LANDING_DIR.mkdir(parents=True, exist_ok=True)
    out_path = LANDING_DIR / "seller_signups.csv"
    with open(out_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(rows)

    print(f"[generate] wrote {len(rows):,} rows ({len(duplicates):,} duplicates) to {out_path}")
    return str(out_path)


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate fake seller signup data.")
    parser.add_argument("--num-sellers", type=int, default=10_000)
    parser.add_argument("--days", type=int, default=30, help="Signups spread over this many days.")
    parser.add_argument("--duplicate-rate", type=float, default=0.03)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    generate(args.num_sellers, args.days, args.duplicate_rate, args.seed)


if __name__ == "__main__":
    main()
