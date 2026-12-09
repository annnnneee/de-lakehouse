import argparse
import csv
import datetime as dt
import hashlib
import itertools
import json
import statistics
import subprocess
import sys
import uuid
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.storage import (
    BASE,
    CONFIG,
    catalog,
    describe,
    env,
    read_spark,
    result_dir,
    s3,
    save,
    spark,
    state,
    write_spark,
)


def setup(args):
    import pyiceberg
    import pyspark

    if (BASE / "data/state.json").exists() and not args.new_run:
        print("Используется существующий опыт:", state()["run_id"])
        return
    source = (
        Path(args.source).expanduser().resolve()
        if args.source
        else Path((BASE / "data/source_path.txt").read_text().strip())
    )
    with source.open("rb") as stream:
        sha = hashlib.file_digest(stream, "sha256").hexdigest()
    assert sha == CONFIG["source_sha256"], "CSV отличается от исходника ДЗ 3"
    run = dt.datetime.now().strftime("%Y%m%d-%H%M%S-") + uuid.uuid4().hex[:6]
    if args.mode == "s3":
        bucket = env()["S3_BUCKET"]
        client = s3()
        if bucket not in [item["Name"] for item in client.list_buckets()["Buckets"]]:
            client.create_bucket(Bucket=bucket)
        warehouse = f"s3://{bucket}/{run}"
    else:
        warehouse = (BASE / "warehouse" / run).as_uri()
    st = {
        "run_id": run,
        "mode": args.mode,
        "source": str(source),
        "source_sha256": sha,
        "catalog_file": f"catalog-{run}.db",
        "warehouse": warehouse,
    }
    (BASE / "data").mkdir(exist_ok=True)
    (BASE / "data/state.json").write_text(json.dumps(st, ensure_ascii=False, indent=2) + "\n")
    catalog()
    details = dict(
        st, pyspark=pyspark.__version__, pyiceberg=pyiceberg.__version__, variant=CONFIG["variant"]
    )
    save("setup", details)
    print("Вариант 2: Программист, разработчик на Python")
    print("CSV совпадает с ДЗ 3, SHA-256:", sha)
    print("PySpark:", pyspark.__version__, "PyIceberg:", pyiceberg.__version__)
    print("Каталог: SQLite, таблицы:", warehouse)
    print("Опыт:", run)


def bronze(args):
    import pyarrow as pa
    import pyarrow.csv as pc

    cat = catalog()
    cat.create_namespace_if_not_exists("bronze")
    assert not cat.table_exists("bronze.vacancies"), (
        "Bronze уже создан. Новый опыт: setup --new-run"
    )
    source = Path(state()["source"])
    with source.open("rb") as stream:
        assert hashlib.file_digest(stream, "sha256").hexdigest() == CONFIG["source_sha256"]
    with source.open(encoding="utf-8-sig", newline="") as stream:
        columns = next(csv.reader(stream))
    reader = pc.open_csv(
        source,
        read_options=pc.ReadOptions(block_size=24 * 1024 * 1024),
        parse_options=pc.ParseOptions(newlines_in_values=True),
        convert_options=pc.ConvertOptions(
            column_types={c: pa.string() for c in columns}, strings_can_be_null=False
        ),
    )
    table = cat.create_table(
        "bronze.vacancies",
        schema=reader.schema,
        properties={"format-version": "2", "write.format.default": "parquet"},
    )
    count = 0
    for batch in reader:
        table.append(pa.Table.from_batches([batch]))
        count += batch.num_rows
    expected = json.loads((BASE / "baseline/source_profile.json").read_text())["counts"][
        "source_rows"
    ]
    info = describe("bronze.vacancies")
    assert count == expected
    assert all(str(field.field_type) == "string" for field in table.schema().fields)
    assert all(str(f["file_format"]) == "PARQUET" for f in info["files"])
    save(
        "bronze",
        {
            "rows": count,
            "columns": columns,
            "all_strings": True,
            "format": "PARQUET",
            "iceberg_metadata": table.metadata_location,
            "files": len(info["files"]),
        },
    )
    print("Bronze: все IT-вакансии, строк:", count, "колонок:", len(columns))
    print("Все колонки string, файлы PARQUET, таблица Iceberg v2")
    print("Файлов данных:", len(info["files"]))
    print("Метаданные:", table.metadata_location)


def silver(args):
    from pyspark.sql import functions as F, types as T
    from app.core import clean

    session = spark()
    try:
        columns = [
            f.name
            for f in catalog().load_table("bronze.vacancies").schema().fields
            if f.name != "description"
        ]
        raw = read_spark(session, "bronze.vacancies", fields=tuple(columns))
        rates = (
            session.read.schema(
                "published_at date, currency string, rate_rub decimal(20,10), rate_date date"
            )
            .option("header", True)
            .csv(str(BASE / "baseline/fx/rates.csv"))
        )
        df = clean(raw, rates, CONFIG).cache()
        count = df.count()
        checks = {}
        for column in [c for c in df.columns if c.startswith("dq_")]:
            bad = df.filter(~F.coalesce(F.col(column), F.lit(False)))
            checks[column] = {
                "failed": bad.count(),
                "examples": [
                    r.asDict()
                    for r in bad.select(
                        "vacancy_id",
                        "name",
                        "salary_from_raw",
                        "salary_to_raw",
                        "currency",
                        "gross_raw",
                    )
                    .limit(5)
                    .collect()
                ],
            }
        # 8. Уникальность ID предотвращает двойной вклад одной вакансии в
        # частоты и медианы. Не удаляем дубли молча, останавливаем публикацию
        duplicate_ids = df.groupBy("vacancy_id").count().filter("count > 1")
        checks["dq_unique_id"] = {
            "failed": duplicate_ids.count(),
            "examples": [r.asDict() for r in duplicate_ids.limit(5).collect()],
        }
        save("quality", checks)
        for key, value in checks.items():
            print(f"{key}: нарушений {value['failed']}")
        for required in ("dq_required", "dq_date", "dq_skills", "dq_unique_id"):
            assert checks[required]["failed"] == 0, f"Критическая проверка {required} не пройдена"
        assert df.filter(~F.year("published_at").isin(2023, 2024)).count() == 0, (
            "Налоговая модель рассчитана на 2023–2024"
        )
        actual_ids = {str(r[0]) for r in df.select("vacancy_id").collect()}
        with (BASE / "baseline/selected.csv").open(newline="") as stream:
            expected_ids = {r["vacancy_id"] for r in csv.DictReader(stream)}
        assert actual_ids == expected_ids, "Набор вакансий отличается от ДЗ 3"
        status = {r[0]: r[1] for r in df.groupBy("salary_status").count().collect()}
        converted_gross = df.filter("gross = true AND salary_net_rub IS NOT NULL").count()
        converted_fx = df.filter(
            ~F.col("currency").isin("RUR", "RUB") & F.col("salary_net_rub").isNotNull()
        ).count()
        legacy_count = df.filter("legacy_salary_rub IS NOT NULL").count()
        table = write_spark(df, "silver.vacancies", partition_month=True)
        info = describe("silver.vacancies")
        partitions = table.inspect.partitions().to_pylist()
        save("silver_partitions", partitions)
        save(
            "silver",
            {
                "rows": count,
                "same_ids_as_hw3": True,
                "salary_status": status,
                "gross_converted": converted_gross,
                "fx_converted": converted_fx,
                "legacy_salary_count": legacy_count,
                "partitions": len(partitions),
                "partition_transform": str(table.spec()),
                "schema": df.schema.jsonValue(),
            },
        )
        print("Silver:", count, "вакансии, ID совпали с ДЗ 3")
        print("Зарплаты:", status, "gross пересчитано:", converted_gross, "валютных:", converted_fx)
        print("Рублёвых зарплат на руки по правилу ДЗ 3:", legacy_count)
        print("Партиционирование Iceberg:", table.spec())
        df.groupBy(F.date_format("published_at", "yyyy-MM").alias("month")).count().orderBy(
            "month"
        ).show(20, truncate=False)
        print(
            "Проверки качества сохранены в quality.json. Некорректные зарплаты исключены только из медиан."
        )
    finally:
        session.stop()


def output_top(frame, filename, display=True):
    from pyspark.sql import functions as F

    rows = []
    for k in (1, 2, 3):
        top = (
            frame.filter(F.col("stack_size") == k)
            .orderBy(F.desc("vacancies"), "stack")
            .limit(10)
            .collect()
        )
        if display:
            print(f"Топ-10, размер стека {k}:")
        for n, r in enumerate(top, 1):
            row = r.asDict()
            rows.append(dict(rank=n, **row))
            if display:
                print(
                    f"{n:2}. {' + '.join(row['stack'])} | вакансий {row['vacancies']}, зарплат {row['salary_count']}, медиана {row['median_salary_rub']}"
                )
    save(filename, rows)


def gold(args):
    from app.core import aggregate, mart

    session = spark()
    try:
        aggregates = aggregate(read_spark(session, "silver.vacancies")).cache()
        frame = mart(aggregates, 30)
        table = write_spark(frame, "gold.skills")
        describe("gold.skills")
        # Эти агрегаты — диагностический результат Spark, используемый только
        # при независимой сверке со старой логикой зарплат ДЗ 3
        aggregates.coalesce(1).write.mode("overwrite").parquet(str(result_dir() / "aggregates"))
        stats = [
            r.asDict() for r in frame.groupBy("stack_size").count().orderBy("stack_size").collect()
        ]
        save(
            "gold",
            {"threshold": 30, "snapshot_id": table.current_snapshot().snapshot_id, "groups": stats},
        )
        print("Gold: точная медиана при наличии минимум 30 зарплат")
        output_top(frame, "top10_hw3")
        print("Снапшот:", table.current_snapshot().snapshot_id)
    finally:
        session.stop()


def reference():
    counts, salaries = {}, defaultdict(list)
    for k in (1, 2, 3):
        with (BASE / "baseline" / f"skills_{k}.jsonl").open() as stream:
            for line in stream:
                item = json.loads(line)
                counts[tuple(item["skills"])] = item["frequency"]
    with (BASE / "baseline/selected.csv").open(newline="") as stream:
        for row in csv.DictReader(stream):
            if row["currency"] not in ("RUR", "RUB") or row["gross"] != "false":
                continue
            low = float(row["salary_from"]) if row["salary_from"] else None
            high = float(row["salary_to"]) if row["salary_to"] else None
            values = [v for v in (low, high) if v is not None and v > 0]
            if not values or (low is not None and high is not None and low > high):
                continue
            value = statistics.mean(values)
            skills = sorted({s.strip().lower() for s in row["key_skills"].split(";") if s.strip()})
            for k in (1, 2, 3):
                for combination in itertools.combinations(skills, k):
                    salaries[combination].append(value)
    return counts, salaries


def compare(args):
    from pyspark.sql import functions as F

    session = spark()
    try:
        frame = session.read.parquet(str(result_dir() / "aggregates"))
        actual = {tuple(r["stack"]): r.asDict() for r in frame.collect()}
        counts, salaries = reference()
        assert set(actual) == set(counts), "Отличается набор стеков"
        assert all(actual[key]["vacancies"] == value for key, value in counts.items()), (
            "Отличаются частоты"
        )
        # Проверяем не только топ-10, но ВСЕ зарплатные группы по старому правилу
        for key, row in actual.items():
            values = salaries[key]
            assert row["legacy_salary_count"] == len(values), key
            expected = round(statistics.median(values), 2) if values else None
            assert row["legacy_median"] == (
                Decimal(str(expected)) if expected is not None else None
            ), key
        # Сохранённые в ДЗ 3 пары и тройки имели порог 10. Проверяем и эти
        # опубликованные CSV, чтобы не опираться лишь на восстановленный расчёт
        published_checked = 0
        for name in ("salary_pairs.csv", "salary_triples.csv"):
            with (BASE / "baseline" / name).open(newline="") as stream:
                for row in csv.DictReader(stream):
                    key = tuple(row["skills"].split(" + "))
                    assert actual[key]["vacancies"] == int(row["vacancies"])
                    assert actual[key]["legacy_salary_count"] == int(row["salary_count"])
                    assert actual[key]["legacy_median"] == Decimal(row["median"])
                    published_checked += 1
        changes, top = [], []
        for k in (1, 2, 3):
            keys = sorted(
                (key for key in counts if len(key) == k), key=lambda key: (-counts[key], key)
            )[:10]
            assert [
                tuple(r["stack"])
                for r in frame.filter(F.col("stack_size") == k)
                .orderBy(F.desc("vacancies"), "stack")
                .limit(10)
                .collect()
            ] == keys
            print(f"Топ-10 k={k}: стеки и частоты совпали с ДЗ 3")
            for key in keys:
                row = actual[key]
                old = row["legacy_median"] if row["legacy_salary_count"] >= 30 else None
                new = row["exact_median"] if row["salary_count"] >= 30 else None
                item = {
                    "size": k,
                    "stack": list(key),
                    "vacancies": counts[key],
                    "hw3_salary_count": row["legacy_salary_count"],
                    "new_salary_count": row["salary_count"],
                    "hw3_median_at_30": old,
                    "new_median_at_30": new,
                }
                top.append(item)
                if old != new:
                    changes.append(item)
        table = catalog().load_table("gold.skills")
        assert not table.refs().get("hw3"), "Метка hw3 уже существует"
        table.manage_snapshots().create_tag(table.current_snapshot().snapshot_id, "hw3").commit()
        save("comparison_top10", top)
        save(
            "comparison",
            {
                "all_frequencies_match": True,
                "all_legacy_medians_match": True,
                "all_top10_match": True,
                "stacks_checked": len(counts),
                "published_salary_rows_checked": published_checked,
                "changed_top10_medians": changes,
                "tag": "hw3",
                "snapshot_id": table.current_snapshot().snapshot_id,
                "explanation": "ДЗ 3: только RUB/RUR gross=false и порог 10 в зарплатных CSV. Здесь: исторические курсы USD/EUR/KZT, пересчёт gross и проверки качества. Для сопоставления первой версии одинаковый порог 30. Частоты совпали полностью. По старому правилу все медианы также совпали.",
            },
        )
        print(
            "Проверено всех стеков:", len(counts), "строк зарплатных CSV ДЗ 3:", published_checked
        )
        print("Медианы при старой логике ДЗ 3 совпали во всех группах")
        print("Изменилось медиан среди 30 топ-строк:", len(changes))
        print("Причина: добавлены gross-зарплаты и валютные суммы, применены проверки качества")
        for item in changes[:3]:
            print(
                " + ".join(item["stack"]),
                "| ДЗ 3:",
                item["hw3_median_at_30"],
                "→ новая:",
                item["new_median_at_30"],
                "| зарплат:",
                item["hw3_salary_count"],
                "→",
                item["new_salary_count"],
            )
        print(
            "Первая версия Gold получила Iceberg-метку hw3:", table.current_snapshot().snapshot_id
        )
    finally:
        session.stop()


def versions(args):
    from app.core import aggregate, mart
    from pyspark.sql import functions as F

    table = catalog().load_table("gold.skills")
    assert "hw3" in table.refs(), "Сначала выполните compare: проверка ДЗ 3 и создание метки hw3"
    assert table.current_snapshot().snapshot_id == table.refs()["hw3"].snapshot_id, (
        "Новая версия уже создана. Для повторного опыта: setup --new-run"
    )
    session = spark()
    try:
        old = read_spark(session, "gold.skills", tag="hw3").cache()
        old_count = old.count()
        new = mart(aggregate(read_spark(session, "silver.vacancies")), 10)
        write_spark(new, "gold.skills", overwrite=True)
        # Оба результата повторно читаются из Iceberg после overwrite
        previous = read_spark(session, "gold.skills", tag="hw3").cache()
        current = read_spark(session, "gold.skills").cache()
        assert previous.exceptAll(old).count() == 0 and old.exceptAll(previous).count() == 0
        assert current.count() == old_count
        invariant = ["stack_size", "stack", "vacancies", "salary_count"]
        assert previous.select(*invariant).exceptAll(current.select(*invariant)).count() == 0
        joined = previous.alias("old").join(current.alias("new"), ["stack_size", "stack"])
        diff = joined.filter(
            ~F.col("old.median_salary_rub").eqNullSafe(F.col("new.median_salary_rub"))
        )
        assert diff.filter(~F.col("new.salary_count").between(10, 29)).count() == 0
        assert (
            diff.filter(
                F.col("old.median_salary_rub").isNotNull() | F.col("new.median_salary_rub").isNull()
            ).count()
            == 0
        )
        expected = current.filter(F.col("salary_count").between(10, 29)).count()
        changed = diff.count()
        assert changed == expected and changed > 0
        rows = [
            r.asDict()
            for r in diff.select(
                "stack_size",
                "stack",
                F.col("new.salary_count").alias("salary_count"),
                F.col("old.median_salary_rub").alias("old_median"),
                F.col("new.median_salary_rub").alias("new_median"),
            )
            .orderBy("stack_size", "stack")
            .limit(10)
            .collect()
        ]
        info = describe("gold.skills")
        table = catalog().load_table("gold.skills")
        save("snapshots", info["snapshots"])
        save("refs", {k: v.model_dump() for k, v in table.refs().items()})
        save(
            "versions",
            {
                "tag": "hw3",
                "old_snapshot": table.refs()["hw3"].snapshot_id,
                "new_snapshot": table.current_snapshot().snapshot_id,
                "old_tag_unchanged": True,
                "counts_unchanged": True,
                "rows": old_count,
                "newly_visible_medians": changed,
                "expected_10_to_29": expected,
                "examples": rows,
            },
        )
        output_top(current, "top10_current", display=False)
        print("История снапшотов Gold:")
        for snap in info["snapshots"]:
            print(
                snap["committed_at"],
                "id:",
                snap["snapshot_id"],
                "parent:",
                snap["parent_id"],
                "operation:",
                snap["operation"],
            )
        print(
            "PyIceberg overwrite сохраняет delete и append в одной транзакции: поэтому в истории три снапшота."
        )
        print(
            "hw3:",
            table.refs()["hw3"].snapshot_id,
            "текущий:",
            table.current_snapshot().snapshot_id,
        )
        print("Предыдущая версия прочитана по метке hw3, данные не изменились")
        print("Количество стеков и частоты прежние:", old_count)
        print("Новых медиан для групп с 10–29 зарплатами:", changed)
        for row in rows:
            print(
                " + ".join(row["stack"]),
                "| n =",
                row["salary_count"],
                "|",
                row["old_median"],
                "→",
                row["new_median"],
            )
    finally:
        session.stop()


def inventory(args):
    st = state()
    assert st["mode"] == "s3", "Список объектов применим к S3-режиму"
    client, bucket = s3(), env()["S3_BUCKET"]
    objects = []
    for page in client.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=st["run_id"] + "/"
    ):
        for obj in page.get("Contents", []):
            objects.append({"key": obj["Key"], "bytes": obj["Size"], "etag": obj["ETag"]})
    save("s3_objects", objects)
    print(
        "S3 bucket:", bucket, "объектов:", len(objects), "байт:", sum(o["bytes"] for o in objects)
    )
    for layer in ("bronze", "silver", "gold"):
        subset = [o for o in objects if f"/{layer}/" in o["key"]]
        print(layer, "объектов:", len(subset))
        for obj in subset[:3]:
            print(" ", obj["key"], obj["bytes"])
        assert subset
    print("Полный список: s3_objects.json")
    # Обязательное подтверждение вместо архива: запросы обеих версий из S3
    table = catalog().load_table("gold.skills")
    rows = {}
    for name in ("hw3", "current"):
        scan = table.scan()
        if name == "hw3":
            scan = scan.use_ref("hw3")
        arrow = scan.to_arrow()
        import pyarrow.compute as pc

        rows[name] = {
            "rows": arrow.num_rows,
            "non_null_medians": arrow.num_rows - arrow["median_salary_rub"].null_count,
            "thresholds": pc.unique(arrow["minimum_salary_count"]).to_pylist(),
        }
        print(name, rows[name])
    save("s3_queries", rows)


def archive(args):
    """Каталог и полные файлы Iceberg Silver/Gold, включая обе версии Gold."""
    import sqlite3
    import zipfile

    st, client = state(), s3()
    assert st["mode"] == "s3"
    bucket = env()["S3_BUCKET"]
    # Не выгружаем Bronze: по ТЗ архиву требуются каталог, Silver и Gold
    objects = []
    for layer in ("silver", "gold"):
        for page in client.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=f"{st['run_id']}/{layer}/"
        ):
            objects.extend(page.get("Contents", []))
    assert objects
    artifacts = BASE / "artifacts"
    artifacts.mkdir(exist_ok=True)
    path = artifacts / f"catalog-silver-gold-{st['run_id']}.zip"
    manifest = {"bucket": bucket, "run_id": st["run_id"], "catalog_name": "lakehouse", "files": []}
    backup = BASE / ".runtime/catalog-backup.sqlite"
    with sqlite3.connect(BASE / "data" / st["catalog_file"]) as source:
        with sqlite3.connect(backup) as target:
            source.backup(target)
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as z:
        z.write(backup, "catalog.sqlite")
        for item in objects:
            response = client.get_object(Bucket=bucket, Key=item["Key"])
            try:
                content = response["Body"].read()
            finally:
                response["Body"].close()
            name = "objects/" + item["Key"]
            z.writestr(name, content)
            manifest["files"].append(
                {
                    "path": name,
                    "s3_key": item["Key"],
                    "bytes": len(content),
                    "sha256": hashlib.sha256(content).hexdigest(),
                }
            )
        z.writestr("manifest.json", json.dumps(manifest, ensure_ascii=False, indent=2))
        z.writestr(
            "README.txt",
            "Каталог SQLite и полные Iceberg-таблицы Silver/Gold, включая данные и метаданные обеих версий.\n"
            "Это резервная копия S3, а не переименованные Parquet-файлы. В метаданных сохранены оригинальные S3 URI.\n"
            "Для чтения восстановите objects/ в пустой бакет "
            + bucket
            + ", сохраняя s3_key из manifest.json.\n"
            "Подключите PyIceberg SqlCatalog с name=lakehouse, uri=sqlite:////путь/catalog.sqlite и своими s3.endpoint, s3.access-key-id, s3.secret-access-key.\n"
            'Таблицы: silver.vacancies, gold.skills. Старую витрину читать table.scan().use_ref("hw3").\n'
            "Bronze не включён в архив, его запись в каталоге относится к исходному хранилищу.\n"
            "Пароли и исходный CSV в архив не включены. Контрольные суммы файлов находятся в manifest.json.\n",
        )
    save(
        "archive",
        {
            "path": str(path.relative_to(BASE)),
            "bytes": path.stat().st_size,
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "objects": len(objects),
        },
    )
    print("Архив:", path.relative_to(BASE))
    print(
        "Каталог SQLite, Silver и обе версии Gold, объектов:",
        len(objects),
        "размер MiB:",
        round(path.stat().st_size / 2**20, 2),
    )
    print("В архиве сохранены исходные S3 URI. Порядок восстановления: README.txt внутри архива.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "stage",
        choices=[
            "setup",
            "bronze",
            "silver",
            "gold",
            "compare",
            "versions",
            "inventory",
            "archive",
        ],
    )
    parser.add_argument("--mode", choices=["local", "s3"], default="s3")
    parser.add_argument("--source")
    parser.add_argument("--new-run", action="store_true")
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        globals()[args.stage](args)
        return
    stamp = dt.datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    log = BASE / "logs" / f"{stamp}-{args.stage}.txt"
    log.parent.mkdir(exist_ok=True)
    with log.open("w") as stream:
        header = f"Время: {dt.datetime.now().astimezone().isoformat()}\nКоманда: python scripts/lab.py {' '.join(sys.argv[1:])}\n"
        print(header, end="", flush=True)
        stream.write(header)
        process = subprocess.Popen(
            [sys.executable, "-u", __file__, *sys.argv[1:], "--worker"],
            cwd=BASE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        for line in process.stdout:
            print(line, end="", flush=True)
            stream.write(line)
            stream.flush()
        code = process.wait()
        end = f"Код завершения: {code}\nЖурнал: {log.relative_to(BASE)}\n"
        print(end, end="")
        stream.write(end)
    if code == 0:
        manifest_path = result_dir() / "logs.json"
        manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
        manifest[args.stage] = str(log.relative_to(BASE))
        manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n")
        print("Результаты:", result_dir().relative_to(BASE))
    sys.exit(code)


if __name__ == "__main__":
    main()
