# filename=bookmate_dag.py

from datetime import datetime
from airflow import DAG
from airflow.sensors.s3_key_sensor import S3KeySensor
from airflow.providers.yandex.operators.dataproc import DataprocCreatePysparkJobOperator

class PysparkJobOperator(DataprocCreatePysparkJobOperator):
    template_fields = ("cluster_id", "args",)

DAG_ID = "audition_content_analysis"

with DAG(
    DAG_ID,
    start_date = datetime(2025,1,1),
    schedule_interval = '@daily',
    catchup = False
) as dag:
    # 1) Ждём появления входного файла в S3
    wait_for_input = S3KeySensor(
        task_id='data_s3_sensor',
        bucket_name="<S3_BUCKET>",
        poke_interval=300,
        timeout=3600,
        bucket_key='script_bookmate/data_{{ ds.replace("-", "_") }}/audition_content.csv',
        mode='poke',
        wildcard_match=False
    )

    # 2) Запускаем PySpark-задание на кластере Dataproc (оператор Яндекс Облака)
    run_pyspark = PysparkJobOperator(
        task_id = 'run_pyspark',
        cluster_id = '<CLUSTER_ID>',
        args=["{{ds}}"],
        main_python_file_uri="s3a://<S3_BUCKET>/<USER_FOLDER>/jobs/my_spark_job.py"
    )

    # 3) Зависимости
    wait_for_input >> run_pyspark
