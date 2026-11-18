import os
from dotenv import load_dotenv

load_dotenv()

DB_USER = os.getenv('DB_USER')
DB_PASSWORD = os.getenv('DB_PASSWORD')
DB_HOST = os.getenv('DB_HOST')
DB_PORT = os.getenv('DB_PORT', '5432')
DB_NAME = os.getenv('DB_NAME', 'cafe_sales')

_required = {"DB_USER": DB_USER,
             "DB_PASSWORD": DB_PASSWORD,
             "DB_NAME": DB_NAME}
_missing = [k for k, v in _required.items() if not v]
if _missing:
    raise ValueError(f"Не заданы переменные: {_missing}")

DB_URL = f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}?client_encoding=UTF8"
