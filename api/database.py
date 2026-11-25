
import os

import pg8000
from dotenv import load_dotenv

load_dotenv()


def get_db_connection():
    connection = pg8000.connect(
        host=os.getenv("DATABASE_HOST", "127.0.0.1"),
        port=int(os.getenv("DATABASE_PORT", "5433")),
        database=os.getenv("DATABASE_NAME", "ecommerce_db"),
        user=os.getenv("DATABASE_USER", "ecommerce_user"),
        password=os.getenv("DATABASE_PASSWORD", "ecommerce_pass")
    )

    return connection
