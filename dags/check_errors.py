from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowFailException
from airflow.models import Variable, DagModel
from airflow.settings import Session
from datetime import datetime, timedelta
from time import sleep, time
import pendulum
import pandas as pd
import sys
import matplotlib.pyplot as plt
import numpy as np
import os
import subprocess
from scipy import stats
from dotenv import load_dotenv

load_dotenv()

app_dir = os.getenv("WORKDIR")
sys.path.append(app_dir)
from models import Weather, db


def create_weather_tables():
    """Создает таблицы в базе данных, используя safe=True для предотвращения ошибок."""
    try:
        db.connect()
        db.create_tables([Weather], safe=True)
        print("✅ Таблицы базы данных созданы (если не существовали ранее)!")
    except Exception as e:
        print(f"❌ Ошибка: {e}")
        raise
    finally:
        if not db.is_closed():
            db.close()


def disable_scheduler_from_dag():
    """Останавливает scheduler через установку флага в БД"""
    try:
        # Устанавливаем флаг остановки
        Variable.set("SCHEDULER_PAUSED", "true")

        # Паузим все DAGs
        session = Session()
        dags = session.query(DagModel).all()
        for dag in dags:
            dag.is_paused = True
        session.commit()
        session.close()

        print("Scheduler disabled and all DAGs paused")

    except Exception as e:
        print(f"Error disabling scheduler: {e}")


def check_errors():
    sleep(10)

    def get_weather_data():
        query = Weather.select().order_by(Weather.request_timestamp)
        data = list(query.dicts())
        df = pd.DataFrame(data)
        return df

    df = get_weather_data()

    try:
        if (
            df[
                df.request_timestamp > (int(time()) - 60 * 60 * 20)
            ].bad_requests_count.sum()
            >= 10
        ):
            disable_scheduler_from_dag()
    except AttributeError:
        pass


with DAG(
    "check_errors_dag",
    start_date=datetime(2025, 11, 20),
    schedule_interval=timedelta(hours=2),
    catchup=False,
    tags=["check_errors"],
) as dag:
    create_tables_task = PythonOperator(
        task_id="create_weather_tables", python_callable=create_weather_tables
    )

    check_errors_task = PythonOperator(
        task_id="check_errors_task", python_callable=check_errors
    )
    create_tables_task >> check_errors_task
