"""Фиксация исходника и исторических курсов. Сами пересчёты выполняются в Spark."""

import csv
import datetime as dt
import hashlib
import json
import urllib.request
import xml.etree.ElementTree as ET
from decimal import Decimal
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]
CURRENCIES = {"USD": "R01235", "EUR": "R01239", "KZT": "R01335"}


def prepare_rates():
    directory = BASE / "baseline/fx"
    directory.mkdir(parents=True, exist_ok=True)
    sources, rows = [], []
    # В исходнике публикации 2023-12-19..2024-09-14. Запас до начала периода
    # позволяет получить действовавший курс даже в выходной/праздничный день
    for currency, code in CURRENCIES.items():
        url = f"https://www.cbr.ru/scripts/XML_dynamic.asp?date_req1=01/12/2023&date_req2=15/09/2024&VAL_NM_RQ={code}"
        path = directory / (currency + ".xml")
        if not path.exists():
            request = urllib.request.Request(url, headers={"User-Agent": "Homework6/1.0"})
            with urllib.request.urlopen(request, timeout=60) as response:
                path.write_bytes(response.read())
        records = []
        for record in ET.fromstring(path.read_bytes()).findall("Record"):
            date = dt.datetime.strptime(record.attrib["Date"], "%d.%m.%Y").date()
            rate = Decimal(record.findtext("Value").replace(",", ".")) / Decimal(
                record.findtext("Nominal")
            )
            records.append((date, rate))
        records.sort()
        assert records, f"Не получены курсы {currency}"
        date = dt.date(2023, 12, 19)
        while date <= dt.date(2024, 9, 14):
            actual_date, rate = max((d, r) for d, r in records if d <= date)
            rows.append(
                {
                    "published_at": date.isoformat(),
                    "currency": currency,
                    "rate_rub": str(rate.quantize(Decimal("0.0000000001"))),
                    "rate_date": actual_date.isoformat(),
                }
            )
            date += dt.timedelta(days=1)
        sources.append(
            {
                "currency": currency,
                "url": url,
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                "records": len(records),
                "min_date": str(records[0][0]),
                "max_date": str(records[-1][0]),
            }
        )
    with (directory / "rates.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(
            stream, fieldnames=["published_at", "currency", "rate_rub", "rate_date"]
        )
        writer.writeheader()
        writer.writerows(rows)
    (directory / "sources.json").write_text(
        json.dumps(sources, ensure_ascii=False, indent=2) + "\n"
    )
    print("Исторические курсы ЦБ: USD, EUR, KZT, строк:", len(rows))


if __name__ == "__main__":
    prepare_rates()
