# Порядок выполнения

Каждый этап сохраняет журнал в `logs/`, результаты — в `results/<номер опыта>/`.

## Подготовка

```bash
source .venv/bin/activate
docker compose up -d
python scripts/lab.py setup --new-run --source /Users/annabondarenko/Downloads/it_vacancies_2024.csv
```

`--new-run` создаёт отдельный каталог и префикс S3.

## 5 этапов

```bash
python scripts/lab.py bronze
python scripts/lab.py silver
python scripts/lab.py gold
python scripts/lab.py compare
python scripts/lab.py versions
```

## Подтверждение усложнения и проверка

```bash
python scripts/lab.py inventory
python scripts/lab.py archive
python scripts/verify.py
```
