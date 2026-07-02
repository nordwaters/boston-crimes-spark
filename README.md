# Сборка витрины криминогенной обстановки в Бостоне на PySpark

Программа агрегирует данные по преступлениям и строит аналитическую витрину по районам.

## Инструкция по запуску
1. Склонируйте репозиторий и настройте venv.
2. Скачайте датасет с Kaggle в папку `data/`.
3. Запустите скрипт через spark-submit:
```bash
export PYSPARK_PYTHON=\$(pwd)/venv/bin/python
export PYSPARK_DRIVER_PYTHON=\$(pwd)/venv/bin/python
spark-submit script.py ./data ./output_folder
```
