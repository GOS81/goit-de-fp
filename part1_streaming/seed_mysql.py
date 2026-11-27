import pandas as pd
from sqlalchemy import create_engine, text

root_engine = create_engine("mysql+pymysql://root:root@127.0.0.1:3306/")
with root_engine.connect() as conn:
    conn.execute(text("CREATE DATABASE IF NOT EXISTS olympic_dataset;"))
    conn.execute(text("CREATE DATABASE IF NOT EXISTS golubchyk;"))
    conn.commit()

olympic_engine = create_engine(
    "mysql+pymysql://root:root@127.0.0.1:3306/olympic_dataset"
)

base_url = "https://ftp.goit.study/neoversity"
for table in ["athlete_bio", "athlete_event_results"]:
    url = f"{base_url}/{table}.csv"
    print(f"Завантаження {url}...")
    df = pd.read_csv(url, dtype=str)
    df.to_sql(
        table, con=olympic_engine, if_exists="replace", index=False, chunksize=5000
    )
    print(f"Таблицю olympic_dataset.{table} завантажено ({len(df)} рядків).")
