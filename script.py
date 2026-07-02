import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def main():
    if len(sys.argv) != 3:
        print("Использование: spark-submit script.py <path_to_input_folder> <path_to_output_folder>")
        sys.exit(-1)

    input_folder = sys.argv[1]
    output_folder = sys.argv[2]

    # Инициализация SparkSession
    spark = SparkSession.builder \
        .appName("Boston Crimes Analytics") \
        .getOrCreate()

    # Пути к файлам данных
    crimes_path = f"{input_folder.rstrip('/')}/crime.csv"
    codes_path = f"{input_folder.rstrip('/')}/offense_codes.csv"

    # 1. Загрузка и очистка справочника кодов (offense_codes)
    # В справочнике есть дубликаты кодов, берем первое попавшееся имя
    codes_df = spark.read.csv(codes_path, header=True, inferSchema=True) \
        .dropDuplicates(["CODE"]) \
        .select(
            F.col("CODE").alias("code_id"),
            # Получаем первую часть NAME до дефиса
            F.split(F.col("NAME"), " - ").getItem(0).alias("crime_type")
        )

    # 2. Загрузка и очистка основного датасета (crime)
    crimes_df = spark.read.csv(crimes_path, header=True, inferSchema=True) \
        .dropDuplicates(["INCIDENT_NUMBER"]) \
        .filter(F.col("DISTRICT").isNotNull())

    # Присоединяем справочник кодов к инцидентам
    enriched_df = crimes_df.join(codes_df, crimes_df.OFFENSE_CODE == codes_df.code_id, "left")

    # --- МЕТРИКА 1, 4, 5: Общее число, средняя широта и долгота по районам ---
    base_metrics = enriched_df.groupBy("DISTRICT").agg(
        F.count("INCIDENT_NUMBER").alias("crimes_total"),
        F.avg("Lat").alias("lat"),
        F.avg("Long").alias("lng")
    )

    # --- МЕТРИКА 2: Медиана числа преступлений в месяц ---
    # Группируем по району, году и месяцу для подсчета преступлений в конкретный месяц
    monthly_counts = enriched_df.groupBy("DISTRICT", "YEAR", "MONTH") \
        .agg(F.count("INCIDENT_NUMBER").alias("monthly_count"))
    
    # Считаем медиану (percentile_approx) по каждому району
    monthly_median = monthly_counts.groupBy("DISTRICT").agg(
        F.percentile_approx("monthly_count", 0.5).alias("crimes_monthly")
    )

    # --- МЕТРИКА 3: Топ-3 самых частых типа преступлений (frequent_crime_types) ---
    # Считаем частоту каждого типа преступления в каждом районе
    crime_type_counts = enriched_df.filter(F.col("crime_type").isNotNull()) \
        .groupBy("DISTRICT", "crime_type") \
        .agg(F.count("INCIDENT_NUMBER").alias("type_count"))

    # Ранжируем типы преступлений внутри каждого района по убыванию частоты
    window_spec = Window.partitionBy("DISTRICT").orderBy(F.col("type_count").desc())
    ranked_crimes = crime_type_counts.withColumn("rank", F.row_number().over(window_spec))

    # Отбираем топ-3 и собираем их в строку через ", "
    top_3_crimes = ranked_crimes.filter(F.col("rank") <= 3) \
        .groupBy("DISTRICT") \
        .agg(F.collect_list("crime_type").alias("types_list")) \
        .withColumn("frequent_crime_types", F.array_join("types_list", ", ")) \
        .select("DISTRICT", "frequent_crime_types")

    # --- СБОРКА ИТОГОВОЙ ВИТРИНЫ ---
    final_datamart = base_metrics \
        .join(monthly_median, on="DISTRICT", how="inner") \
        .join(top_3_crimes, on="DISTRICT", how="inner") \
        .select(
            F.col("DISTRICT").alias("district"),
            "crimes_total",
            "crimes_monthly",
            "frequent_crime_types",
            "lat",
            "lng"
        )

    # Сохранение в ОДИН parquet-файл
    final_datamart.coalesce(1).write.mode("overwrite").parquet(output_folder)

    spark.stop()

if __name__ == "__main__":
    main()
