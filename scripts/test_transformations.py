"""Граничные случаи очистки, точной медианы и порогов 9/10/29/30."""

import sys
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.core import clean, aggregate, mart
from app.storage import CONFIG, spark


def main():
    session = spark()
    try:
        fields = "vacancy_id name role employer_id published_at snapshot_date salary_from salary_to gross currency key_skills".split()
        base = [
            "1",
            "Python developer",
            CONFIG["role"],
            "10",
            "2024-01-10",
            "2024-01-11",
            "100000",
            "",
            "true",
            "RUR",
            " Python ;SQL; python; ",
        ]
        rows = [base]
        for i, patch in enumerate(
            [
                {"salary_from": "100000", "salary_to": "200000", "gross": "false"},
                {"salary_from": "1000", "currency": "USD", "gross": "false"},
                {"salary_from": "", "salary_to": "", "gross": "", "currency": "", "key_skills": ""},
                {"salary_from": "200000", "salary_to": "100000"},
                {"salary_from": "oops"},
                {"salary_from": "500", "gross": "false"},
                {"salary_from": "500000", "gross": "true"},
                {"published_at": "2099-01-01"},
            ],
            2,
        ):
            row = dict(zip(fields, base))
            row.update(patch, vacancy_id=str(i))
            rows.append([row[k] for k in fields])
        raw = session.createDataFrame(rows, ",".join(f"{key} string" for key in fields))
        rates = session.createDataFrame(
            [("2024-01-10", "USD", Decimal("90"))],
            "date_string string,currency string,rate_rub decimal(20,10)",
        ).selectExpr("cast(date_string as date) published_at", "currency", "rate_rub")
        actual = {r.vacancy_id: r.asDict() for r in clean(raw, rates, CONFIG).collect()}
        assert actual[1]["skills"] == ["python", "sql"]
        assert actual[1]["salary_net_rub"] == Decimal("87000")
        assert actual[2]["salary_net_rub"] == Decimal("150000")
        assert actual[3]["salary_net_rub"] == Decimal("90000")
        assert actual[4]["salary_net_rub"] is None and actual[4]["salary_status"] == "missing"
        assert actual[5]["dq_salary_order"] is False and actual[5]["salary_net_rub"] is None
        assert actual[6]["dq_numeric"] is False and actual[6]["salary_net_rub"] is None
        assert actual[7]["dq_salary_range"] is False and actual[7]["salary_net_rub"] is None
        assert actual[8]["salary_net_rub"] == Decimal("433333.33")
        assert actual[9]["dq_date"] is False
        print("Очистка навыков, gross, валюты, пропуски и аномалии: OK")
        jobs = []
        for n in (9, 10, 29, 30):
            for i in range(n):
                jobs.append(
                    (
                        n * 100 + i,
                        [f"a{n}", f"b{n}", f"c{n}"],
                        Decimal(10000 + 1000 * i),
                        Decimal(10000 + 1000 * i),
                    )
                )
        df = session.createDataFrame(
            jobs,
            "vacancy_id long,skills array<string>,salary_net_rub decimal(18,2),legacy_salary_rub decimal(18,2)",
        )
        agg = aggregate(df).cache()
        # На три навыка: 3 одиночных + 3 пары + 1 тройка. Ни дублей, ни перестановок
        assert agg.count() == 28
        for threshold in (10, 30):
            for r in mart(agg, threshold).collect():
                n = r.salary_count
                expected = Decimal(10000 + (n - 1) * 500) if n >= threshold else None
                assert r.vacancies == n and r.median_salary_rub == expected
        print("Комбинации 1/2/3, точная чётная/нечётная медиана, пороги 9/10/29/30: OK")
    finally:
        session.stop()


if __name__ == "__main__":
    main()
