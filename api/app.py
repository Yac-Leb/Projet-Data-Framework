from fastapi import FastAPI
from sqlalchemy import create_engine, text
import os

# Cette ligne force Python à ignorer les messages d'erreurs système mal encodés
os.environ ['PGCLIENTENCODING'] = 'utf-8'

app = FastAPI()

# URL de connexion : utilisateur:motdepasse@ip:port/base
DATABASE_URL = "postgresql://energy_user:energy_pwd@127.0.0.1:5432/energydb"

# On crée l'engine avec un encodage forcé
engine = create_engine(
    DATABASE_URL,
    connect_args={"client_encoding": "utf8"}
)

@app.get("/hourly")
def get_hourly():
    try:
        with engine.connect() as connection:
            result = connection.execute(text("SELECT * FROM dm_energy_hourly LIMIT 10"))
            rows = [dict(row._mapping) for row in result]
            return rows if rows else {"message": "Aucune donnée"}
    except Exception as e:
        return {"error": "Erreur SQL", "details": str(e)}

@app.get("/daily")
def get_daily():
    try:
        with engine.connect() as connection:
            result = connection.execute(text("SELECT * FROM dm_energy_daily LIMIT 10"))
            return [dict(row._mapping) for row in result]
    except Exception as e:
        return {"error": str(e)}

@app.get("/temperature")
def get_temp():
    try:
        with engine.connect() as connection:
            result = connection.execute(text("SELECT * FROM dm_temperature_range LIMIT 10"))
            return [dict(row._mapping) for row in result]
    except Exception as e:
        return {"error": str(e)}
    


@app.get("/ping-db")
def ping_db():
    try:
        with engine.connect() as connection:
            result = connection.execute(text("SELECT 1"))
            return {"status": "OK", "db_response": result.scalar()}
    except Exception as e:
        return {"status": "ERROR", "details": str(e)}