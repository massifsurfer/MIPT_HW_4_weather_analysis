from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from datetime import datetime, timedelta
from time import sleep
import pendulum
from bs4 import BeautifulSoup
import requests
import re
import pandas as pd
import sys
import os
from dotenv import load_dotenv

load_dotenv()

app_dir = os.getenv("WORKDIR")
sys.path.append(app_dir)
from models import Weather, db


data_urls = {
    "Волгоград": "https://volgogradmeteo.ru/",
    "Краснодар": "https://krasnodarmeteo.ru/",
    "Сочи": "https://sochimeteo.ru/",
}

volgograd_columns = [
    "атм_давление_Волгоград",
    "влажность_воздуха_Волгоград",
    "горизонтальная_видимость_Волгоград",
    "температура_воздуха_Волгоград",
    "точка_росы_Волгоград",
]

kransnodar_columns = [
    "атм_давление_Краснодар",
    "влажность_воздуха_Краснодар",
    "горизонтальная_видимость_Краснодар",
    "температура_воздуха_Краснодар",
    "точка_росы_Краснодар",
]

sochi_columns = [
    "атм_давление_Сочи",
    "влажность_воздуха_Сочи",
    "горизонтальная_видимость_Сочи",
    "температура_воздуха_Сочи",
    "точка_росы_Сочи",
]


def create_weather_tables():
    try:
        db.connect()
        db.create_tables([Weather], safe=True)
    except Exception as e:
        raise
    finally:
        if not db.is_closed():
            db.close()


def retrieve():
    def safe_search(value):
        if value is None:
            return None
        match = re.search(r"\d+", value)
        return int(match.group()) if match else None
    data = []
    bad_requests_count = 0
    for city, link in data_urls.items():
        bad_request_status = False
        try:
            response = requests.get(link)
        except Exception:
            bad_request_status = True

        if bad_request_status or response.status_code != 200:
            bad_requests_count += 1
            if city == "Волгоград":
                data += [(column, None) for column in volgograd_columns]
            elif city == "Краснодар":
                data += [(column, None) for column in kransnodar_columns]
            elif city == "Сочи":
                data += [(column, None) for column in sochi_columns]
        else:
            soup = BeautifulSoup(response.text)
            data += list(
                map(
                    lambda x: (
                        (x[0].strip().replace(".", "") + f" {city}")
                        .replace(" ", "_")
                        .replace("-", "_"),
                        x[1].strip(),
                    ),
                    map(
                        lambda x: x.text.split(":"),
                        filter(lambda x: len(x) > 0, soup.select(".cond li")[:-1]),
                    ),
                )
            )

    data.append(("bad_requests_count", bad_requests_count))
    data.sort(key=lambda x: x[0])
    data_dict = dict(data)

    Weather.create(
        bad_requests_count=data_dict["bad_requests_count"],
        atm_pressure_volgograd=safe_search(data_dict.get("атм_давление_Волгоград")),
        atm_pressure_krasnodar=safe_search(data_dict.get("атм_давление_Краснодар")),
        atm_pressure_sochi=safe_search(data_dict.get("атм_давление_Сочи")),
        humidity_volgograd=safe_search(data_dict.get("влажность_воздуха_Волгоград")),
        humidity_krasnodar=safe_search(data_dict.get("влажность_воздуха_Краснодар")),
        humidity_sochi=safe_search(data_dict.get("влажность_воздуха_Сочи")),
        horizontal_visibility_volgograd=safe_search(
            data_dict.get("горизонтальная_видимость_Волгоград")
        ),
        horizontal_visibility_krasnodar=safe_search(
            data_dict.get("горизонтальная_видимость_Краснодар")
        ),
        horizontal_visibility_sochi=safe_search(
            data_dict.get("горизонтальная_видимость_Сочи")
        ),
        air_temperature_volgograd=safe_search(
            data_dict.get("температура_воздуха_Волгоград")
        ),
        air_temperature_krasnodar=safe_search(
            data_dict.get("температура_воздуха_Краснодар")
        ),
        air_temperature_sochi=safe_search(data_dict.get("температура_воздуха_Сочи")),
        dew_point_volgograd=safe_search(data_dict.get("точка_росы_Волгоград")),
        dew_point_krasnodar=safe_search(data_dict.get("точка_росы_Краснодар")),
        dew_point_sochi=safe_search(data_dict.get("точка_росы_Сочи")),
    )


with DAG(
    "check_weather_dag",
    start_date=datetime(2024, 1, 1),  # Дата в прошлом!
    schedule_interval=timedelta(minutes=3),
    catchup=False,
    tags=["retrieve"],
) as dag:
    create_tables_task = PythonOperator(
        task_id="create_weather_tables", python_callable=create_weather_tables
    )

    retrieve_task = PythonOperator(task_id="retrieve", python_callable=retrieve)

    create_tables_task >> retrieve_task
