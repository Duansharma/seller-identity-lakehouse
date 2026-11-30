"""Generates fake seller signup data with planted fraud patterns.

The seller feed is messy on purpose, the way real upstream data usually
is: extra spaces, mixed case emails, phone numbers in different formats,
and some rows sent twice. The silver layer cleans all of this up.

On top of the normal sellers, three fraud patterns are planted:

  shared_bank_account     2 to 8 unrelated looking sellers who all get
                          paid into the same bank account
  near_duplicate_identity one person opening extra accounts with small
                          name changes (typos, nicknames, initials) at
                          the same street address
  device_farm             a burst of signups from one device and one IP
                          range within a few hours

Honest sellers overlap too: families at one address, owners with
several storefronts on one bank account, students on busy campus
networks, neighbours sharing a library computer, people who sign up
twice after a typo, and groups signing up together at onboarding events. This keeps the detection problem realistic.

About 1.5% of records are also broken on purpose (missing IDs or
emails, bad email formats, unreadable timestamps, short phone numbers,
unknown countries) so the silver quality checks have something to catch.

The truth about which sellers are fraud is written to a separate labels
file, not the seller feed. A real fraud team never gets a column that
says "this one is fraud", so the pipeline must find it from the data.
The labels are only used later to measure how well it does.
"""

import argparse
import csv
import io
import random
from datetime import datetime, timedelta

from faker import Faker

from src.config import LABELS_DIR, LANDING_DIR, VALID_COUNTRIES
from src.names import NICKNAMES
from src.storage import join, write_text

COUNTRIES = VALID_COUNTRIES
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
    "device_id",
    "ip_address",
    "signup_ts",
]


LABEL_COLUMNS = ["seller_id", "is_fraud", "fraud_pattern", "fraud_group_id"]

# ---------------------------------------------------------------- helpers

def messy_phone(digits: str, rng: random.Random) -> str:
    """Returns the same 10 digit number in one of several formats."""
    a, b, c = digits[:3], digits[3:6], digits[6:]
    formats = [f"({a}) {b}-{c}", f"{a}-{b}-{c}", f"{a}.{b}.{c}", f"+1 {a} {b} {c}", digits]
    return rng.choice(formats)


def messy_text(value: str, rng: random.Random) -> str:
    """Sometimes adds stray spaces around a value."""
    return f"  {value} " if rng.random() < 0.15 else value


def random_phone(rng: random.Random) -> str:
    return "".join(str(rng.randint(0, 9)) for _ in range(10))


def random_device(rng: random.Random) -> str:
    return f"dev_{rng.getrandbits(48):012x}"


def random_ip(rng: random.Random) -> str:
    return f"{rng.randint(11, 223)}.{rng.randint(0, 255)}.{rng.randint(0, 255)}.{rng.randint(1, 254)}"


def name_variant(first: str, last: str, rng: random.Random) -> tuple[str, str]:
    """Returns a slightly changed version of a name, like a fraudster would use."""
    options = ["typo", "initial"]
    if first in NICKNAMES:
        options.append("nickname")
    choice = rng.choice(options)

    if choice == "nickname":
        return NICKNAMES[first], last
    if choice == "initial":
        return f"{first} {rng.choice('ABCDEFGHJKLMNPRSTW')}.", last

    # Typo: swap two neighbouring letters in the last name. Short names
    # can't take a visible swap, so they get a middle initial instead.
    if len(last) <= 3:
        return f"{first} {rng.choice('ABCDEFGHJKLMNPRSTW')}.", last
    i = rng.randint(1, len(last) - 2)
    # Swapping two identical letters ("ll" in Hill) changes nothing, so use
    # the nearest pair of different letters instead, after i then before it.
    swappable = [j for j in range(1, len(last) - 1) if last[j] != last[j + 1]]
    if not swappable:
        return f"{first} {rng.choice('ABCDEFGHJKLMNPRSTW')}.", last
    if i not in swappable:
        later = [j for j in swappable if j > i]
        i = later[0] if later else swappable[-1]
    return first, last[:i] + last[i + 1] + last[i] + last[i + 2:]


class SellerFactory:
    """Builds seller rows. Every row gets a new, unique seller_id."""

    def __init__(self, fake: Faker, rng: random.Random, start: datetime, days: int):
        self.fake, self.rng, self.start, self.days = fake, rng, start, days
        self.next_id = 1

    def random_ts(self) -> datetime:
        return self.start + timedelta(seconds=self.rng.randint(0, self.days * 24 * 3600))

    def make(self, first=None, last=None, address=None, bank_account=None,
             device_id=None, ip_address=None, signup_ts=None) -> dict:
        fake, rng = self.fake, self.rng
        first = first or fake.first_name()
        last = last or fake.last_name()
        address = address or (fake.street_address(), fake.city(), fake.state_abbr())

        email = f"{first.split()[0]}.{last}{rng.randint(1, 999)}@{fake.free_email_domain()}"
        if rng.random() < 0.3:
            email = email.upper() if rng.random() < 0.5 else email.title()

        row = {
            "seller_id": f"S{self.next_id:07d}",
            "business_name": messy_text(fake.company(), rng),
            "full_name": messy_text(f"{first} {last}", rng),
            "email": messy_text(email, rng),
            "phone": messy_phone(random_phone(rng), rng),
            "street": address[0],
            "city": address[1],
            "state": address[2],
            "country": rng.choices(COUNTRIES, weights=COUNTRY_WEIGHTS)[0],
            "bank_account": bank_account or fake.bban(),
            "device_id": device_id or random_device(rng),
            "ip_address": ip_address or random_ip(rng),
            "signup_ts": (signup_ts or self.random_ts()).strftime("%Y-%m-%d %H:%M:%S"),
        }
        self.next_id += 1
        return row


# --------------------------------------------------------- fraud patterns

def shared_bank_ring(factory: SellerFactory, group_id: str) -> list[dict]:
    """2 to 8 sellers with different identities but one payout account.

    Rings of 2 are deliberately small enough to slip under the shared bank
    rule, the way careful fraudsters try to stay below detection limits.
    """
    bank = factory.fake.bban()
    return [factory.make(bank_account=bank) for _ in range(factory.rng.randint(2, 8))]


def near_duplicate_identity(factory: SellerFactory, group_id: str) -> list[dict]:
    """One real looking seller plus 1 to 3 copies with small name changes."""
    fake, rng = factory.fake, factory.rng
    first, last = fake.first_name(), fake.last_name()
    address = (fake.street_address(), fake.city(), fake.state_abbr())

    rows = [factory.make(first=first, last=last, address=address)]
    for _ in range(rng.randint(1, 3)):
        f, l = name_variant(first, last, rng)
        rows.append(factory.make(first=f, last=l, address=address))
    return rows


def device_farm(factory: SellerFactory, group_id: str) -> list[dict]:
    """10 to 25 signups from one device and one /24 IP range in a few hours.

    About 1 in 4 signups spoofs a fresh device ID, so only the IP range and
    the timing link them back to the farm.
    """
    rng = factory.rng
    device = random_device(rng)
    subnet = random_ip(rng).rsplit(".", 1)[0]
    burst_start = factory.random_ts()

    rows = []
    for _ in range(rng.randint(10, 25)):
        ts = burst_start + timedelta(minutes=rng.randint(0, 6 * 60))
        ip = f"{subnet}.{rng.randint(1, 254)}"
        dev = random_device(rng) if rng.random() < 0.25 else device
        rows.append(factory.make(device_id=dev, ip_address=ip, signup_ts=ts))
    return rows


FRAUD_PATTERNS = {
    "shared_bank_account": shared_bank_ring,
    "near_duplicate_identity": near_duplicate_identity,
    "device_farm": device_farm,
}


# ---------------------------------------------- honest overlap (not fraud)
# Real sellers share things too. Without these, every shared attribute
# would mean fraud and any detector would look perfect.

def household(factory: SellerFactory) -> list[dict]:
    """2 or 3 family members or roommates at one address, often one laptop."""
    fake, rng = factory.fake, factory.rng
    address = (fake.street_address(), fake.city(), fake.state_abbr())
    last = fake.last_name()
    device = random_device(rng) if rng.random() < 0.5 else None
    return [factory.make(last=last, address=address, device_id=device)
            for _ in range(rng.randint(2, 3))]


def family_business(factory: SellerFactory) -> list[dict]:
    """One owner running 2 to 4 storefronts paid into the same account."""
    fake, rng = factory.fake, factory.rng
    first, last, bank = fake.first_name(), fake.last_name(), fake.bban()
    return [factory.make(first=first, last=last, bank_account=bank)
            for _ in range(rng.randint(2, 4))]


def public_computer(factory: SellerFactory) -> list[dict]:
    """3 to 6 neighbours using one library or internet cafe computer over weeks."""
    device = random_device(factory.rng)
    return [factory.make(device_id=device) for _ in range(factory.rng.randint(3, 6))]


def honest_resignup(factory: SellerFactory) -> list[dict]:
    """Someone who made a typo, gave up on that account and signed up again."""
    fake, rng = factory.fake, factory.rng
    first, last = fake.first_name(), fake.last_name()
    address = (fake.street_address(), fake.city(), fake.state_abbr())
    typo_first, typo_last = name_variant(first, last, rng)
    return [factory.make(first=typo_first, last=typo_last, address=address),
            factory.make(first=first, last=last, address=address)]


def seller_workshop(factory: SellerFactory) -> list[dict]:
    """8 to 15 people signing up together at an in person onboarding event.

    Different people, addresses and laptops, but one venue Wi-Fi and a
    two hour window. On timing and IP alone this looks like a device farm
    that spoofs device IDs, which makes it the hardest honest case here.
    """
    rng = factory.rng
    subnet = random_ip(rng).rsplit(".", 1)[0]
    start = factory.random_ts()
    return [
        factory.make(ip_address=f"{subnet}.{rng.randint(1, 254)}",
                     signup_ts=start + timedelta(minutes=rng.randint(0, 120)))
        for _ in range(rng.randint(8, 15))
    ]


def campus_seller(factory: SellerFactory, subnets: list[str]) -> list[dict]:
    """A student or office worker signing up from a busy shared network."""
    ip = f"{factory.rng.choice(subnets)}.{factory.rng.randint(1, 254)}"
    return [factory.make(ip_address=ip)]


# ------------------------------------------------------- broken records
# Upstream bugs that the silver quality checks should catch.

def corrupt(row: dict, rng: random.Random) -> str:
    """Breaks one field of a row in place and returns what was broken."""
    kind = rng.choice([
        "missing_seller_id", "missing_email", "invalid_email",
        "invalid_signup_ts", "invalid_phone", "unknown_country",
    ])
    if kind == "missing_seller_id":
        row["seller_id"] = ""
    elif kind == "missing_email":
        row["email"] = ""
    elif kind == "invalid_email":
        row["email"] = row["email"].replace("@", rng.choice(["", " at ", "@@"]))
    elif kind == "invalid_signup_ts":
        row["signup_ts"] = rng.choice(["2026-13-45 99:00:00", "yesterday", "01/15/2026", "N/A"])
    elif kind == "invalid_phone":
        row["phone"] = "".join(str(rng.randint(0, 9)) for _ in range(rng.choice([6, 7, 13])))
    elif kind == "unknown_country":
        row["country"] = rng.choice(["XX", "ZZ", "United States", "??"])
    return kind


# ------------------------------------------------------------------- main

def write_csv(path, columns, rows) -> None:
    """Writes rows as CSV to a local path or an S3 URI."""
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=columns)
    writer.writeheader()
    writer.writerows(rows)
    write_text(path, buffer.getvalue())


def generate(num_sellers: int, days: int, duplicate_rate: float, fraud_rate: float,
             seed: int, bad_row_rate: float = 0.015) -> str:
    rng = random.Random(seed)
    fake = Faker("en_US")
    Faker.seed(seed)
    factory = SellerFactory(fake, rng, datetime(2026, 1, 1), days)

    target_fraud = int(num_sellers * fraud_rate)
    rows, labels = [], []

    # Fraud first. Each new group uses whichever pattern has the fewest
    # sellers so far, so the three patterns end up about the same size.
    planted = {name: 0 for name in FRAUD_PATTERNS}
    group_num = 0
    while sum(planted.values()) < target_fraud:
        pattern = min(planted, key=planted.get)
        group_id = f"G{group_num + 1:04d}"
        for row in FRAUD_PATTERNS[pattern](factory, group_id):
            rows.append(row)
            labels.append({"seller_id": row["seller_id"], "is_fraud": 1,
                           "fraud_pattern": pattern, "fraud_group_id": group_id})
            planted[pattern] += 1
        group_num += 1

    # Then honest sellers to fill up the rest. Most are on their own, but
    # some share an address, a bank account or a busy network.
    campus_subnets = [random_ip(rng).rsplit(".", 1)[0] for _ in range(4)]

    # A couple of in person onboarding events per 10,000 sellers.
    for _ in range(max(1, num_sellers // 5000)):
        for row in seller_workshop(factory):
            rows.append(row)
            labels.append({"seller_id": row["seller_id"], "is_fraud": 0,
                           "fraud_pattern": "", "fraud_group_id": ""})

    while len(rows) < num_sellers:
        roll = rng.random()
        if roll < 0.02:
            group = household(factory)
        elif roll < 0.025:
            group = family_business(factory)
        elif roll < 0.075:
            group = campus_seller(factory, campus_subnets)
        elif roll < 0.078:
            group = public_computer(factory)
        elif roll < 0.081:
            group = honest_resignup(factory)
        else:
            group = [factory.make()]
        for row in group:
            rows.append(row)
            labels.append({"seller_id": row["seller_id"], "is_fraud": 0,
                           "fraud_pattern": "", "fraud_group_id": ""})
    rows, labels = rows[:num_sellers], labels[:num_sellers]

    # Fraud was built first, so give everyone fresh IDs in random order.
    # Otherwise the lowest seller IDs would all be fraud, which is a leak.
    pairs = list(zip(rows, labels))
    rng.shuffle(pairs)
    for i, (row, label) in enumerate(pairs, start=1):
        row["seller_id"] = label["seller_id"] = f"S{i:07d}"
    rows = [r for r, _ in pairs]
    labels = sorted((l for _, l in pairs), key=lambda l: l["seller_id"])

    # Upstream bugs break a small share of records. They still go into
    # the feed, and silver has to catch them.
    broken = rng.sample(rows, int(num_sellers * bad_row_rate))
    for row in broken:
        corrupt(row, rng)

    # Upstream systems sometimes send the same record twice.
    duplicates = rng.sample(rows, int(num_sellers * duplicate_rate))
    feed = rows + [dict(r) for r in duplicates]
    rng.shuffle(feed)

    feed_path = join(LANDING_DIR, "seller_signups.csv")
    labels_path = join(LABELS_DIR, "fraud_labels.csv")
    write_csv(feed_path, COLUMNS, feed)
    write_csv(labels_path, LABEL_COLUMNS, labels)

    fraud_count = sum(planted.values())
    print(f"[generate] wrote {len(feed):,} rows ({len(duplicates):,} duplicates, "
          f"{len(broken):,} broken records) to {feed_path}")
    print(f"[generate] planted {fraud_count:,} fraud sellers in {group_num:,} groups, labels in {labels_path}")
    return str(feed_path)


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate fake seller signup data.")
    parser.add_argument("--num-sellers", type=int, default=10_000)
    parser.add_argument("--days", type=int, default=30, help="Signups spread over this many days.")
    parser.add_argument("--duplicate-rate", type=float, default=0.03)
    parser.add_argument("--fraud-rate", type=float, default=0.05)
    parser.add_argument("--bad-row-rate", type=float, default=0.015)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    generate(args.num_sellers, args.days, args.duplicate_rate, args.fraud_rate,
             args.seed, args.bad_row_rate)


if __name__ == "__main__":
    main()
