# filename=my_spark_job.py
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
import sys

# Создаём Spark-сессию и при необходимости добавляем конфигурации
spark = SparkSession.builder.appName("myAggregateTest").config("fs.s3a.endpoint", "<S3_ENDPOINT>").getOrCreate()

# Указываем порт и параметры кластера ClickHouse
jdbcPort = "<CLICKHOUSE_PORT>"
jdbcHostname = "<CLICKHOUSE_HOST>"
username = "<CLICKHOUSE_USER>"
jdbcDatabase = "<DATABASE_PREFIX>" + username
jdbcUrl = f"jdbc:clickhouse://{jdbcHostname}:{jdbcPort}/{jdbcDatabase}?ssl=true"

# Получаем аргумент из Airflow
my_date = sys.argv[1].replace('-', '_')

# Считываем исходные данные за нужную дату
df = spark.read.csv(f"s3a://<S3_BUCKET>/script_bookmate/data_{my_date}/audition_content.csv", inferSchema=True, header=True)

# Строим агрегат по пользователям
result_df = df.groupBy("puid").agg(
    F.countDistinct("audition_id").alias("audition_count"),
    F.avg("hours").alias("avg_hours")
)

result_df.write.format("jdbc") \
    .option("url", jdbcUrl) \
    .option("user", username) \
    .option("password", "<CLICKHOUSE_PASSWORD>") \
    .option("dbtable", "bookmate_user_aggregate") \
    .mode('append') \
    .save()
