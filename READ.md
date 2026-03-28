#Projet Big Data – Framework Data

##Objectif

L’objectif de ce projet est d’analyser la consommation électrique d’un foyer en fonction des conditions météorologiques.

Pour cela, une architecture **médaillon*a été mise en place avec trois couches :

**Bronze (RAW)*: ingestion des données brutes
**Silver*: nettoyage, transformation et jointure
**Gold*: création de datamarts pour l’analyse

##Technologies utilisées

Docker
Apache Spark
HDFS (Hadoop)
PostgreSQL
Python (PySpark)

---

##Structure du projet

```
project/
│── data/
│   ├── power/
│   └── weather/
│
│── scripts/
│   ├── feeder.py
│   ├── processor.py
│   └── datamart.py
│
│── docker-compose.yml

##Bronze – Ingestion des données

###Objectif

Stocker les données brutes dans HDFS au format Parquet.

###Commande

```bash
docker exec -it spark bash

/opt/spark/bin/spark-submit /app/scripts/feeder.py \
  /app/data/power/household_power_consumption.txt \
  /app/data/weather/ \
  hdfs://namenode:9000/projet_energy/raw
```

###Résultat

Les données sont stockées dans :

```
/projet_energy/raw/power/
/projet_energy/raw/weather/
```

Avec partitionnement par date :

```
year=YYYY/month=MM/day=DD
```

---

##Silver – Traitement des données

###Objectif

Nettoyage des données
Suppression des valeurs invalides
Jointure consommation / météo
Agrégation des données

###Commande

```bash
/opt/spark/bin/spark-submit /app/scripts/processor.py \
  hdfs://namenode:9000/projet_energy/raw \
  hdfs://namenode:9000/projet_energy/silver
```

##Résultat

Dataset final :

```
/projet_energy/silver/energy_weather
```

Contenant :

heure
consommation moyenne
température moyenne


#Gold – Datamart

##Objectif

Créer des tables prêtes à être utilisées pour l’analyse.

###Commande

```bash
/opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.postgresql:postgresql:42.7.3 \
  /app/scripts/datamart.py \
  hdfs://namenode:9000/projet_energy/silver
```

##Tables créées dans PostgreSQL

`dm_energy_hourly` → consommation par heure
`dm_energy_daily` → moyenne par jour
`dm_temperature_range` → consommation par tranche de température

---

##Vérification

##HDFS

```bash
hdfs dfs -ls /projet_energy/raw
hdfs dfs -ls /projet_energy/silver
```

##PostgreSQL

```bash
docker exec -it postgres psql -U energy_user -d energydb
```

```sql
SELECT FROM dm_energy_hourly LIMIT 10;
```
