"""Local lab input delivery, independent reconciliation and atomic publication."""
import argparse
import csv
import json
from datetime import date, datetime
from pathlib import Path
from tempfile import NamedTemporaryFile

ROOT = Path("/lab/data")
FIXTURES = Path("/lab/fixtures")
FIELDS = ["event_id", "event_time", "city", "kind", "amount_kop"]


def replace_file(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        tmp.write(data)
    Path(tmp.name).replace(path)


def deliver(batch):
    for source in sorted((FIXTURES / batch).glob("*.csv")):
        dest = ROOT / "raw" / source.stem / f"{batch}.csv"
        if batch == "late" and not dest.with_name("base.csv").exists():
            raise ValueError("Сначала загрузите base.")
        replace_file(dest, source.read_bytes())
        print(dest)


def read_unique(day):
    raw = ROOT / "raw" / day
    if not (raw / "base.csv").is_file():
        raise ValueError(f"{day}: нет базовой поставки")
    events = {}
    count = 0
    for part in sorted(raw.glob("*.csv")):
        with part.open(encoding="utf-8", newline="") as src:
            reader = csv.DictReader(src)
            if reader.fieldnames != FIELDS:
                raise ValueError(f"Неверный заголовок {part}")
            for row in reader:
                count += 1
                stamp = row["event_time"]
                if not stamp.endswith("Z") or datetime.fromisoformat(stamp).date().isoformat() != day:
                    raise ValueError(f"Время операции за пределами {day}: {row}")
                if not row["event_id"] or not row["city"] or row["kind"] not in ("payment", "refund") or int(row["amount_kop"]) <= 0:
                    raise ValueError(f"Некорректная операция: {row}")
                if events.setdefault(row["event_id"], row) != row:
                    raise ValueError(f"Конфликт версий {row['event_id']}")
    print(f"day={day} raw_rows={count} unique_events={len(events)}")
    return events.values()


def publish(day):
    totals = {}
    for event in read_unique(day):
        city = event["city"]
        row = totals.setdefault(city, {"city": city, "operations": 0, "net_kop": 0})
        row["operations"] += 1
        sign = -1 if event["kind"] == "refund" else 1
        row["net_kop"] += sign * int(event["amount_kop"])
    stage = ROOT / "stage" / day
    if not (stage / "_SUCCESS").is_file():
        raise ValueError(f"Spark не закончил запись {day}")
    rows = sorted(
        (json.loads(line) for part in stage.glob("part-*.json")
         for line in part.read_text().splitlines()),
        key=lambda row: row["city"],
    )
    expected = [totals[city] for city in sorted(totals)]
    if rows != expected:
        raise ValueError(f"Сверка за {day}: Spark={rows}, контроль={expected}")
    output = json.dumps(rows, ensure_ascii=False, indent=2) + "\n"
    replace_file(ROOT / "mart" / f"{day}.json", output.encode())
    print(output)


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    sub = cli.add_subparsers(dest="action", required=True)
    sub.add_parser("deliver").add_argument("batch", choices=["base", "late"])
    for action in ("check", "publish"):
        sub.add_parser(action).add_argument("day", type=date.fromisoformat)
    args = cli.parse_args()
    if args.action == "deliver":
        deliver(args.batch)
    elif args.action == "check":
        read_unique(args.day.isoformat())
    else:
        publish(args.day.isoformat())
