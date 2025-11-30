from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowFailException
from datetime import datetime, timedelta
import time
import pendulum
import pandas as pd
import sys
import matplotlib.pyplot as plt
import numpy as np
import os
from scipy import stats
from dotenv import load_dotenv

load_dotenv()

app_dir = os.getenv("WORKDIR")
sys.path.append(app_dir)
from models import Weather, db


def calc_stats():
    # Создаем папку с request_timestamp
    request_timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    dir_name = f"{app_dir}/stats/weather_analysis_{request_timestamp}"
    os.makedirs(dir_name, exist_ok=True)
    print(f"Создана папка: {dir_name}")

    # Получаем данные
    def get_weather_data():
        query = Weather.select().order_by(Weather.request_timestamp)
        data = list(query.dicts())
        df = pd.DataFrame(data).dropna()
        return df

    df = get_weather_data()

    # Список всех колонок для анализа
    columns_to_analyze = [
        "atm_pressure_volgograd",
        "atm_pressure_krasnodar",
        "atm_pressure_sochi",
        "humidity_volgograd",
        "humidity_krasnodar",
        "humidity_sochi",
        "horizontal_visibility_volgograd",
        "horizontal_visibility_krasnodar",
        "horizontal_visibility_sochi",
        "air_temperature_volgograd",
        "air_temperature_krasnodar",
        "air_temperature_sochi",
        "dew_point_volgograd",
        "dew_point_krasnodar",
        "dew_point_sochi",
    ]

    # Функция для расчета статистики
    def calculate_statistics(series, name):
        if series.empty or series.isna().all():
            return None

        stats_dict = {
            "Показатель": name,
            "Количество": len(series),
            "Среднее": series.mean(),
            "Медиана": series.median(),
            "Стандартное отклонение": series.std(),
            "Минимум": series.min(),
            "Максимум": series.max(),
            "Q1 (25%)": series.quantile(0.25),
            "Q3 (75%)": series.quantile(0.75),
            "IQR": series.quantile(0.75) - series.quantile(0.25),
            "Асимметрия": series.skew(),
            "Эксцесс": series.kurtosis(),
        }
        return stats_dict

    # 1. Графики распределения для каждого показателя
    print("Создание графиков распределения...")
    fig, axes = plt.subplots(5, 3, figsize=(20, 25))
    fig.suptitle(
        "Распределение погодных показателей по городам",
        fontsize=16,
        fontweight="bold",
        y=0.98,
    )

    axes = axes.flatten()
    all_statistics = []

    for idx, col in enumerate(columns_to_analyze):
        if idx >= len(axes):
            break

        if col in df.columns and not df[col].isna().all():
            data = df[col].dropna()

            if len(data) > 0:
                # Рассчитываем статистику
                stats_info = calculate_statistics(data, col)
                if stats_info:
                    all_statistics.append(stats_info)

                # Строим гистограмму с KDE
                ax = axes[idx]
                n, bins, patches = ax.hist(
                    data,
                    bins=15,
                    alpha=0.7,
                    color="skyblue",
                    edgecolor="black",
                    density=True,
                )

                # Добавляем KDE
                xmin, xmax = ax.get_xlim()
                x = np.linspace(xmin, xmax, 100)
                try:
                    kde = stats.gaussian_kde(data)
                    ax.plot(x, kde(x), "r-", linewidth=2, label="KDE")
                except:
                    pass

                # Добавляем вертикальные линии для статистик
                ax.axvline(
                    data.mean(),
                    color="red",
                    linestyle="--",
                    linewidth=2,
                    label=f"Среднее: {data.mean():.2f}",
                )
                ax.axvline(
                    data.median(),
                    color="green",
                    linestyle="--",
                    linewidth=2,
                    label=f"Медиана: {data.median():.2f}",
                )

                # Настройки графика
                city = col.split("_")[-1].title()
                parameter = " ".join(col.split("_")[:-1]).title()
                ax.set_title(f"{parameter}\n({city})", fontweight="bold")
                ax.set_xlabel("Значение")
                ax.set_ylabel("Плотность")
                ax.legend()
                ax.grid(True, alpha=0.3)

                # Добавляем текст со статистикой
                stats_text = f"n={len(data)}\nσ={data.std():.2f}\nmin={data.min():.1f}\nmax={data.max():.1f}"
                ax.text(
                    0.02,
                    0.98,
                    stats_text,
                    transform=ax.transAxes,
                    verticalalignment="top",
                    bbox=dict(boxstyle="round", facecolor="wheat", alpha=0.8),
                )

    # Скрываем пустые subplots
    for idx in range(len(columns_to_analyze), len(axes)):
        axes[idx].set_visible(False)

    plt.tight_layout()
    plt.savefig(f"{dir_name}/1_distributions.png", dpi=300, bbox_inches="tight")
    plt.close()
    print("✓ Графики распределения сохранены")


    # 2. Временные ряды основных показателей
    print("Создание графиков временных рядов...")
    if "request_timestamp" in df.columns:
        df["datetime"] = pd.to_datetime(df["request_timestamp"], unit="s")

        # Графики для температуры
        fig, axes = plt.subplots(2, 2, figsize=(16, 12))
        fig.suptitle(
            "Временные ряды погодных показателей", fontsize=16, fontweight="bold"
        )

        # Температура
        temp_cols = [
            col
            for col in columns_to_analyze
            if "air_temperature" in col and col in df.columns
        ]
        for col in temp_cols:
            if not df[col].isna().all():
                city = col.split("_")[-1].title()
                axes[0, 0].plot(df["datetime"], df[col], label=city, linewidth=2)
        axes[0, 0].set_title("Температура воздуха", fontweight="bold")
        axes[0, 0].set_ylabel("Температура (°C)")
        axes[0, 0].legend()
        axes[0, 0].grid(True, alpha=0.3)
        axes[0, 0].tick_params(axis="x", rotation=45)

        # Влажность
        humidity_cols = [
            col for col in columns_to_analyze if "humidity" in col and col in df.columns
        ]
        for col in humidity_cols:
            if not df[col].isna().all():
                city = col.split("_")[-1].title()
                axes[0, 1].plot(df["datetime"], df[col], label=city, linewidth=2)
        axes[0, 1].set_title("Влажность воздуха", fontweight="bold")
        axes[0, 1].set_ylabel("Влажность (%)")
        axes[0, 1].legend()
        axes[0, 1].grid(True, alpha=0.3)
        axes[0, 1].tick_params(axis="x", rotation=45)

        # Давление
        pressure_cols = [
            col
            for col in columns_to_analyze
            if "atm_pressure" in col and col in df.columns
        ]
        for col in pressure_cols:
            if not df[col].isna().all():
                city = col.split("_")[-1].title()
                axes[1, 0].plot(df["datetime"], df[col], label=city, linewidth=2)
        axes[1, 0].set_title("Атмосферное давление", fontweight="bold")
        axes[1, 0].set_ylabel("Давление (мм рт.ст.)")
        axes[1, 0].legend()
        axes[1, 0].grid(True, alpha=0.3)
        axes[1, 0].tick_params(axis="x", rotation=45)

        # Точка росы
        dew_cols = [
            col
            for col in columns_to_analyze
            if "dew_point" in col and col in df.columns
        ]
        for col in dew_cols:
            if not df[col].isna().all():
                city = col.split("_")[-1].title()
                axes[1, 1].plot(df["datetime"], df[col], label=city, linewidth=2)
        axes[1, 1].set_title("Точка росы", fontweight="bold")
        axes[1, 1].set_ylabel("Температура (°C)")
        axes[1, 1].legend()
        axes[1, 1].grid(True, alpha=0.3)
        axes[1, 1].tick_params(axis="x", rotation=45)

        plt.tight_layout()
        plt.savefig(f"{dir_name}/2_time_series.png", dpi=300, bbox_inches="tight")
        plt.close()
        print("✓ Графики временных рядов сохранены")

    # 3. Сохраняем статистику в CSV
    print("Сохранение статистики...")
    if all_statistics:
        stats_df = pd.DataFrame(all_statistics)
        stats_df.to_csv(f"{dir_name}/statistics.csv", index=False, encoding="utf-8-sig")
        print("✓ Статистика сохранена в CSV")


    print("\n" + "=" * 50)
    print("АНАЛИЗ ЗАВЕРШЕН")
    print("=" * 50)
    print(f"Папка с результатами: {dir_name}")
    print("Всего графиков: 4")
    print(f"Статистических показателей: {len(all_statistics) if all_statistics else 0}")
    print(f"Дата создания: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")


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


with DAG(
    "cacl_stats_dag",
    start_date=datetime(2025, 11, 20),
    schedule_interval=timedelta(hours=1),
    catchup=False,
    tags=["calc_stats"],
) as dag:

    create_tables_task = PythonOperator(
        task_id="create_weather_tables",
        python_callable=create_weather_tables
    )

    calc_stats_task = PythonOperator(
        task_id="calc_stats_task", python_callable=calc_stats
    )
    create_tables_task >> calc_stats_task