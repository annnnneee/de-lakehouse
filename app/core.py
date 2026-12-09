"""Преобразования Silver и Gold. Вся обработка вакансий выполняется в PySpark."""

from functools import reduce
from pyspark.sql import functions as F


def clean(bronze, rates, config):
    # Тот же сегмент, что в ДЗ 3: точная роль и отдельное слово Python в названии
    df = bronze.filter(
        (F.trim("role") == config["role"]) & F.col("name").rlike(config["title_regex"])
    )
    for name in ("salary_from", "salary_to"):
        df = df.withColumn(name + "_raw", F.col(name))
        df = df.withColumn(name, F.expr(f"try_cast({name} as decimal(18,2))"))
    df = (
        df.withColumn("vacancy_id_raw", F.col("vacancy_id"))
        .withColumn("vacancy_id", F.expr("try_cast(vacancy_id as bigint)"))
        .withColumn("employer_id", F.expr("try_cast(employer_id as bigint)"))
        .withColumn("published_at", F.to_date("published_at"))
        .withColumn("snapshot_date", F.to_date("snapshot_date"))
        .withColumn("gross_raw", F.col("gross"))
        .withColumn(
            "gross",
            F.when(F.lower(F.trim("gross")) == "true", True).when(
                F.lower(F.trim("gross")) == "false", False
            ),
        )
        .withColumn("currency", F.upper(F.trim("currency")))
        .withColumn(
            "skills",
            F.expr(
                "array_sort(array_distinct(filter(transform(split(coalesce(key_skills, ''), ';'), x -> lower(trim(x))), x -> x <> '')))"
            ),
        )
    )
    df = df.join(F.broadcast(rates), ["published_at", "currency"], "left")
    df = df.withColumn(
        "rate_rub",
        F.when(F.col("currency").isin("RUR", "RUB"), F.lit(1)).otherwise(F.col("rate_rub")),
    )
    low, high = F.col("salary_from"), F.col("salary_to")
    supplied = (F.length(F.trim("salary_from_raw")) > 0) | (F.length(F.trim("salary_to_raw")) > 0)
    # 1. Непустые обязательные поля и числовой положительный ID. Иначе нельзя
    # однозначно идентифицировать вакансию или проверить принадлежность сегменту
    df = df.withColumn(
        "dq_required",
        F.col("vacancy_id").isNotNull()
        & (F.col("vacancy_id") > 0)
        & (F.length(F.trim("name")) > 0)
        & (F.length(F.trim("role")) > 0),
    )
    # 2. Дата должна распарситься и не быть будущей относительно фиксированной
    # даты проверки. Фиксируем as_of, чтобы повторный запуск был воспроизводимым
    df = df.withColumn(
        "dq_date",
        F.col("published_at").isNotNull()
        & (F.col("published_at") <= F.lit(config["as_of"]).cast("date")),
    )
    # 3. После очистки навыки не содержат пустых строк и дублей. Пустой список
    # допустим: отсутствие навыков не означает отсутствие самой вакансии
    df = df.withColumn(
        "dq_skills",
        F.col("skills").isNotNull()
        & (F.size("skills") == F.size(F.array_distinct("skills")))
        & ~F.exists("skills", lambda s: (F.length(s) == 0) | (s != F.lower(F.trim(s)))),
    )
    # 4. Заполненные границы зарплаты должны быть числами. Ловим текст вместо
    # суммы, переполнение и некорректный формат, не подменяя их нулём
    df = df.withColumn(
        "dq_numeric",
        ~(
            ((F.length(F.trim("salary_from_raw")) > 0) & low.isNull())
            | ((F.length(F.trim("salary_to_raw")) > 0) & high.isNull())
        ),
    )
    # 5. Положительные границы и from <= to ловят отрицательную/перевёрнутую
    # вилку. Односторонняя вилка разрешена, используем имеющуюся границу
    df = df.withColumn(
        "dq_salary_order",
        (low.isNull() | (low > 0))
        & (high.isNull() | (high > 0))
        & (low.isNull() | high.isNull() | (low <= high)),
    )
    # 6. Для указанной зарплаты нужен известный gross и исторический курс
    # Иначе сумму нельзя корректно сопоставить с рублёвыми зарплатами на руки
    df = df.withColumn(
        "dq_conversion", ~supplied | (F.col("gross").isNotNull() & F.col("rate_rub").isNotNull())
    )
    midpoint = F.when(low.isNotNull() & high.isNotNull(), (low + high) / 2).otherwise(
        F.coalesce(low, high)
    )
    rub = midpoint * F.col("rate_rub")
    # Сопоставимая оценка для вакансий 2023–2024: постоянная месячная зарплата
    # 12 месяцев, резидент РФ, без вычетов и иных доходов. Годовой НДФЛ 13% до
    # 5 млн и 15% с превышения, затем деление на 12. Это модель, не расчёт НДФЛ
    # конкретного сотрудника. Нетто-суммы оставляем после конвертации валюты
    annual = rub * 12
    net = F.when(
        F.col("gross"),
        (
            F.least(annual, F.lit(5000000)) * F.lit("0.87").cast("decimal(3,2)")
            + F.greatest(annual - 5000000, F.lit(0)) * F.lit("0.85").cast("decimal(3,2)")
        )
        / 12,
    ).otherwise(rub)
    candidate = F.round(net, 2).cast("decimal(18,2)")
    # 7. Диапазон зарплаты на руки ловит ошибки масштаба/валюты и подозрительные
    # значения. Такие вакансии остаются в частотах, но без зарплаты в медиане
    df = df.withColumn(
        "dq_salary_range",
        ~supplied | candidate.between(config["minimum_salary"], config["maximum_salary"]),
    )
    valid = (
        F.col("dq_numeric")
        & F.col("dq_salary_order")
        & F.col("dq_conversion")
        & F.col("dq_salary_range")
    )
    df = df.withColumn("salary_net_rub", F.when(valid, candidate)).withColumn(
        "salary_status", F.when(~supplied, "missing").when(valid, "valid").otherwise("invalid")
    )
    # Отдельная колонка ТОЛЬКО для сверки с ДЗ 3: там учитывались положительные
    # рублёвые зарплаты с gross=false, без перевода валют и до-налоговых сумм
    legacy = (
        F.col("currency").isin("RUR", "RUB")
        & (F.col("gross_raw") == "false")
        & F.col("dq_salary_order")
    )
    df = df.withColumn("legacy_salary_rub", F.when(legacy, midpoint).cast("decimal(18,2)"))
    return df


def aggregate(silver):
    """Стеки без повторов внутри вакансии, точная медиана, NULL не равен нулю."""
    cols = ["vacancy_id", "salary_net_rub", "legacy_salary_rub", "skills"]
    first = silver.select(*cols).select("*", F.posexplode("skills").alias("i", "a"))
    second = first.select(
        "*", F.posexplode(F.expr("slice(skills, i + 2, size(skills))")).alias("j", "b")
    )
    third = second.select(
        "*", F.explode(F.expr("slice(skills, i + j + 3, size(skills))")).alias("c")
    )
    frames = []
    for k, frame in ((1, first), (2, second), (3, third)):
        frames.append(
            frame.select(
                "vacancy_id",
                "salary_net_rub",
                "legacy_salary_rub",
                F.lit(k).alias("stack_size"),
                F.array(*list("abc"[:k])).alias("stack"),
            )
        )
    expanded = reduce(lambda left, right: left.unionByName(right), frames)
    return expanded.groupBy("stack_size", "stack").agg(
        F.count("*").alias("vacancies"),
        F.count("salary_net_rub").alias("salary_count"),
        F.round(F.median("salary_net_rub"), 2).cast("decimal(18,2)").alias("exact_median"),
        F.count("legacy_salary_rub").alias("legacy_salary_count"),
        F.round(F.median("legacy_salary_rub"), 2).cast("decimal(18,2)").alias("legacy_median"),
    )


def mart(aggregates, threshold):
    return aggregates.select(
        "stack_size",
        "stack",
        "vacancies",
        "salary_count",
        F.when(F.col("salary_count") >= threshold, F.col("exact_median")).alias(
            "median_salary_rub"
        ),
        F.lit(threshold).alias("minimum_salary_count"),
    )
