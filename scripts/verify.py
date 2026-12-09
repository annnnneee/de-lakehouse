"""Проверка артефактов и текущих Iceberg-таблиц, а не только напечатанных флагов."""

import hashlib
import itertools
import json
import sqlite3
import statistics
import sys
import zipfile
from collections import Counter, defaultdict
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
import pyarrow.compute as pc

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.storage import BASE, catalog, result_dir, save, state, s3, env


def main():
    directory = result_dir()
    read = lambda name: json.loads((directory / (name + ".json")).read_text())
    checks = {}
    baseline = json.loads((BASE / "baseline/manifest.json").read_text())
    checks["baseline_unchanged"] = all(
        hashlib.sha256((BASE / "baseline" / name).read_bytes()).hexdigest() == digest
        for name, digest in baseline.items()
    )
    cat = catalog()
    bronze, silver, gold = [
        cat.load_table(name) for name in ("bronze.vacancies", "silver.vacancies", "gold.skills")
    ]
    checks["three_iceberg_tables"] = all(t.metadata_location for t in (bronze, silver, gold))
    checks["bronze_all_string"] = all(str(f.field_type) == "string" for f in bronze.schema().fields)
    checks["bronze_rows"] = sum(t.file.record_count for t in bronze.scan().plan_files()) == 229388
    checks["silver_month_partition"] = (
        len(silver.spec().fields) == 1 and str(silver.spec().fields[0].transform) == "month"
    )
    checks["silver_rows"] = sum(t.file.record_count for t in silver.scan().plan_files()) == 3892
    quality = read("quality")
    checks["quality_checks"] = len(quality) >= 4 and all(
        quality[k]["failed"] == 0 for k in ("dq_required", "dq_date", "dq_skills", "dq_unique_id")
    )
    comp = read("comparison")
    checks["hw3_all_frequencies_and_medians"] = (
        comp["all_frequencies_match"]
        and comp["all_legacy_medians_match"]
        and comp["all_top10_match"]
    )
    checks["named_snapshot"] = (
        "hw3" in gold.refs() and gold.refs()["hw3"].snapshot_id == comp["snapshot_id"]
    )
    old = gold.scan().use_ref("hw3").to_arrow().to_pylist()
    new = gold.scan().to_arrow().to_pylist()
    old = {(r["stack_size"], tuple(r["stack"])): r for r in old}
    new = {(r["stack_size"], tuple(r["stack"])): r for r in new}
    checks["same_stacks_and_counts"] = old.keys() == new.keys() and all(
        (old[k]["vacancies"], old[k]["salary_count"])
        == (new[k]["vacancies"], new[k]["salary_count"])
        for k in old
    )
    checks["threshold_30_then_10"] = all(
        r["minimum_salary_count"] == 30
        and ((r["median_salary_rub"] is not None) == (r["salary_count"] >= 30))
        for r in old.values()
    ) and all(
        r["minimum_salary_count"] == 10
        and ((r["median_salary_rub"] is not None) == (r["salary_count"] >= 10))
        for r in new.values()
    )
    changed = [k for k in old if old[k]["median_salary_rub"] != new[k]["median_salary_rub"]]
    checks["only_10_to_29_changed"] = bool(changed) and all(
        10 <= new[k]["salary_count"] <= 29 and old[k]["median_salary_rub"] is None for k in changed
    )
    # Независимая сверка точной медианы: Python statistics / itertools поверх
    # опубликованного Silver. Основной расчёт по-прежнему сделан только Spark
    frequencies, amounts = Counter(), defaultdict(list)
    for row in silver.scan(selected_fields=("skills", "salary_net_rub")).to_arrow().to_pylist():
        for size in (1, 2, 3):
            for stack in itertools.combinations(row["skills"], size):
                key = (size, stack)
                frequencies[key] += 1
                if row["salary_net_rub"] is not None:
                    amounts[key].append(row["salary_net_rub"])
    exact = frequencies.keys() == new.keys()
    for key, frequency in frequencies.items():
        for version, minimum in ((old, 30), (new, 10)):
            values = amounts[key]
            median = (
                statistics.median(values).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                if len(values) >= minimum
                else None
            )
            row = version[key]
            exact = (
                exact
                and row["vacancies"] == frequency
                and row["salary_count"] == len(values)
                and row["median_salary_rub"] == median
            )
    checks["all_exact_medians_independent_check"] = exact
    checks["snapshots_preserved"] = (
        len(gold.metadata.snapshots) >= 2
        and gold.current_snapshot().snapshot_id != gold.refs()["hw3"].snapshot_id
    )
    logs = read("logs")
    checks["logs_present"] = all(
        stage in logs
        and (BASE / logs[stage]).is_file()
        and "Код завершения: 0" in (BASE / logs[stage]).read_text()
        for stage in ("setup", "bronze", "silver", "gold", "compare", "versions", "inventory")
    )
    checks["s3_evidence"] = (
        state()["mode"] == "s3"
        and len(read("s3_objects")) > 0
        and read("s3_queries")["hw3"]["thresholds"] == [30]
        and read("s3_queries")["current"]["thresholds"] == [10]
    )
    archive = read("archive")
    archive_path = BASE / archive["path"]
    checks["archive_sha256"] = (
        hashlib.sha256(archive_path.read_bytes()).hexdigest() == archive["sha256"]
    )
    with zipfile.ZipFile(archive_path) as z:
        manifest = json.loads(z.read("manifest.json"))
        checks["archive_files"] = z.testzip() is None and all(
            hashlib.sha256(z.read(item["path"])).hexdigest() == item["sha256"]
            for item in manifest["files"]
        )
    if state()["mode"] == "s3":
        # Сверяем каждый актуальный файл с реальным S3. Старую версию читаем
        # выше полностью, поэтому сохранность её файлов проверяется чтением
        client = s3()
        for table in (bronze, silver, gold):
            for task in table.scan().plan_files():
                bucket, key = task.file.file_path.removeprefix("s3://").split("/", 1)
                assert (
                    client.head_object(Bucket=bucket, Key=key)["ContentLength"]
                    == task.file.file_size_in_bytes
                )
        checks["s3_files_exist"] = True
    for key, value in checks.items():
        print(key + ":", "OK" if value else "FAIL")
    evidence = BASE / "evidence"
    evidence.mkdir(exist_ok=True)
    verification = {
        "run_id": state()["run_id"],
        "checks": checks,
        "all_passed": all(checks.values()),
        "results": str(directory.relative_to(BASE)),
        "new_medians": len(changed),
    }
    (evidence / "verification.json").write_text(
        json.dumps(verification, ensure_ascii=False, indent=2) + "\n"
    )
    # SQLite не содержит паролей. Копия каталога полезна для проверки метаданных
    with sqlite3.connect(BASE / "data" / state()["catalog_file"]) as source:
        with sqlite3.connect(evidence / "catalog.sqlite") as target:
            source.backup(target)
    (evidence / "latest.json").write_text(
        json.dumps(
            {"run_id": state()["run_id"], "results": str(directory.relative_to(BASE))}, indent=2
        )
        + "\n"
    )
    assert all(checks.values()), "Не все проверки пройдены"
    print("Все проверки пройдены. evidence/verification.json")


if __name__ == "__main__":
    main()
