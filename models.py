from peewee import *
import time
import os
from dotenv import load_dotenv

load_dotenv()


# Конфигурация базы данных
db = PostgresqlDatabase(
    os.getenv("POSTGRES_DB"),
    user=os.getenv("POSTGRES_USER"),
    password=os.getenv("POSTGRES_PASSWORD"),
    host="db",
)


class Weather(Model):
    request_timestamp = IntegerField(default=lambda: int(time.time()))
    bad_requests_count = IntegerField()
    atm_pressure_volgograd = IntegerField(null=True)
    atm_pressure_krasnodar = IntegerField(null=True)
    atm_pressure_sochi = IntegerField(null=True)
    humidity_volgograd = IntegerField(null=True)
    humidity_krasnodar = IntegerField(null=True)
    humidity_sochi = IntegerField(null=True)
    horizontal_visibility_volgograd = IntegerField(null=True)
    horizontal_visibility_krasnodar = IntegerField(null=True)
    horizontal_visibility_sochi = IntegerField(null=True)
    air_temperature_volgograd = IntegerField(null=True)
    air_temperature_krasnodar = IntegerField(null=True)
    air_temperature_sochi = IntegerField(null=True)
    dew_point_volgograd = IntegerField(null=True)
    dew_point_krasnodar = IntegerField(null=True)
    dew_point_sochi = IntegerField(null=True)

    class Meta:
        database = db
        table_name = "weather"
