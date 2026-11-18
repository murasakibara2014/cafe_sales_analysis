'''
ETL-пайплайн: dirty_cafe_sales -> clean_cafe_sales
'''

import logging
import os
from pathlib import Path
from logging.handlers import RotatingFileHandler
import time

from sqlalchemy import create_engine
import pandas as pd

from config import DB_URL

# ------ Логирование ------

os.makedirs("logs", exist_ok=True)

logger = logging.getLogger("etl")
logger.setLevel(logging.INFO)

formatter = logging.Formatter(
    "%(asctime)s %(levelname)s [%(name)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)

# файл с ротацией
file_handler = RotatingFileHandler(
    "logs/etl.log",
    maxBytes= 10 * 1024 * 1024,
    backupCount=5,
    encoding='utf-8'
)

file_handler.setFormatter(formatter)
logger.addHandler(file_handler)

# файл с ошибками
error_handler = RotatingFileHandler(
    "logs/etl_errors.log",
    maxBytes=10 * 1024 * 1024,
    backupCount=5,
    encoding='utf-8'
)

error_handler.setLevel(logging.ERROR)
error_handler.setFormatter(formatter)
logger.addHandler(error_handler)

# консоль
console_handler = logging.StreamHandler()
console_handler.setFormatter(formatter)
logger.addHandler(console_handler)

PROJECT_ROOT = Path(__file__).resolve()
while PROJECT_ROOT.name != "cafe_sales_analysis":
    PROJECT_ROOT = PROJECT_ROOT.parent
    if PROJECT_ROOT == PROJECT_ROOT.parent:
        raise RuntimeError("Не найден корень")

DATA_RAW = PROJECT_ROOT / "data" / "raw"
DATA_PROCESSED = PROJECT_ROOT / "data" / "processed"

DATA_PROCESSED.mkdir(parents=True, exist_ok=True)

# ------ Выгрузка ------

def extract() -> pd.DataFrame:
    '''Извлекает таблицу из .csv файла'''
    start = time.time()
    logger.info('Extract: Начинаем извлечение')

    logger.info(f"Extract: Файл есть: {(DATA_RAW / 'dirty_cafe_sales.csv').exists()}")
    logger.info(f"Extract: Папка processed существует: {DATA_PROCESSED.exists()}")

    raw = pd.read_csv(DATA_RAW / "dirty_cafe_sales.csv")
    df = raw.copy()

    if len(df) < 10000:
        raise ValueError(f'Слишком мало данных, ожидалось 10000 строк')

    logger.info(f"Extract: получено {len(df)} строк, {len(df.columns)} столбцов")
    logger.info(f"Extract: успешное извлечение, заняло {time.time() - start}")

    return df

# ------ Преобразование ------

def transform(df: pd.DataFrame) -> pd.DataFrame:
    '''Очищает данные'''
    start = time.time()
    logger.info("Transform: начинаем преобразование")

    initial_rows = len(df)
    logger.info(f"Transform: строк на старте - {len(df)}")

    # конвертация типов
    for col in ['Quantity', 'Price Per Unit', 'Total Spent']:
        df[col] = pd.to_numeric(df[col], errors='coerce')

    df['Transaction Date'] = pd.to_datetime(df['Transaction Date'], errors='coerce')
    logger.info(f"Transform: конвертированы столбцы {df[['Quantity', 'Price Per Unit', 'Total Spent', 'Transaction Date']].dtypes.to_dict()}")

    # восстановление по формуле
    # total
    mask_total = df['Total Spent'].isna() & df['Quantity'].notna() & df['Price Per Unit'].notna()
    df.loc[mask_total, 'Total Spent'] = df.loc[mask_total, 'Price Per Unit'] * df.loc[mask_total, 'Quantity']
    logger.info(f"Transform: восстановлено Total: {mask_total.sum()}")

    # quantity
    mask_quantity = df['Quantity'].isna() & df['Total Spent'].notna() & df['Price Per Unit'].notna()
    df.loc[mask_quantity, 'Quantity'] = df.loc[mask_quantity, 'Total Spent'] / df.loc[mask_quantity, 'Price Per Unit']
    logger.info(f"Transform: восстановлено Quantity: {mask_quantity.sum()}")

    # price
    mask_price = df['Price Per Unit'].isna() & df['Total Spent'].notna() & df['Quantity'].notna()
    df.loc[mask_price, 'Price Per Unit'] = df.loc[mask_price, 'Total Spent'] / df.loc[mask_price, 'Quantity']
    logger.info(f"Transform: восстановлено Price: {mask_price.sum()}")

    # Удаление строк, не подлежащих восстановлению
    mask_bad = df[['Quantity', 'Price Per Unit', 'Total Spent']].isna().any(axis=1)
    df = df[~mask_bad]
    logger.info(f"Transform: удалено строк {mask_bad.sum()}")

    # очистка Item
    mask_bad_item = df['Item'].isna() | df['Item'].isin(['UNKNOWN', 'ERROR'])
    df = df[~mask_bad_item]
    logger.info(f"Transform: удалено Item: {mask_bad_item.sum()}")

    # очистка Location
    mask_bad_location = df['Location'].isna() | df['Location'].isin(['UNKNOWN', 'ERROR'])
    df.loc[mask_bad_location, 'Location'] = 'Unknown'
    logger.info(f"Transform: изменено значений Location: {mask_bad_location.sum()}")

    # очистка Transaction Date
    bad_date = df['Transaction Date'].isna().sum()
    df = df[df['Transaction Date'].notna()]
    logger.info(f"Transform: удалено Transaction Date: {bad_date}")

    logger.info(f"Transform: осталось строк - {len(df)}, удалено всего строк - {initial_rows - len(df)}")
    logger.info(f"Transform: заняло {time.time() - start}")

    return df

# ------ Загрузка ------

def load(df: pd.DataFrame) -> None:
    '''Загружает данные в таблицу, сохраняет файл'''
    start = time.time()
    logger.info("Load: начинаем загрузку")

    # .csv
    df.to_csv(DATA_PROCESSED / 'cafe_sales_clean.csv', index=False, encoding='utf-8')
    logger.info(f"Load: создан csv-файл, загружено {len(df)} строк")

    # PostgreSQL
    df_sql = df.rename(columns={
        "Transaction ID":   "transaction_id",
        "Item":             "item",
        "Quantity":         "quantity",
        "Price Per Unit":   "price_per_unit",
        "Total Spent":      "total_spent",
        "Payment Method":   "payment_method",
        "Location":         "location",
        "Transaction Date": "transaction_date",
    })

    engine = create_engine(DB_URL)

    try:
        with engine.begin() as conn:
            df_sql.to_sql(
                "cafe_sales_clean",
                conn,
                if_exists="replace",
                index=False,
                method="multi",
            )
        logger.info(f"Load: загружено {len(df)} строк в cafe_sales_clean")
    finally:
        engine.dispose()
    logger.info(f"Load: заняло {time.time() - start}")

# ------ Оркестрация ------
def main():
    '''Оркестрация ETL'''
    logger.info("=" * 60)
    logger.info("ETL запущен")

    try:
        df_raw = extract()
        df_clean = transform(df_raw)
        load(df_clean)
        logger.info("ETL успешно завершен")
    except Exception:
        logger.exception("ETL упал с ошибкой")
        raise

if __name__ == '__main__':
    main()