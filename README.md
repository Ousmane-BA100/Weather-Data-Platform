# Weather Data Platform

Plateforme Data Engineering locale avec **Open-Meteo → Python/Airflow → PostgreSQL 16 → dbt Core → Prometheus/Grafana**.

## Prérequis

- Windows 10/11 avec Docker Desktop (moteur Linux et Docker Compose v2), VS Code et PowerShell.
- Docker Desktop démarré, au moins 6 Go de RAM disponibles (8 Go recommandés).
- Accès Internet pour télécharger les images et appeler Open-Meteo.
- Ports libres : **5432**, **8080**, **9090**, **3000**.

## Installation rapide (PowerShell)

Ouvrir un terminal dans le dossier du projet :

```powershell
Copy-Item .env.example .env
docker compose up -d --build
docker compose ps
```

Le premier démarrage peut prendre plusieurs minutes. Voir les logs :

```powershell
docker compose logs -f airflow
```

Une fois Airflow prêt, ouvrir **http://localhost:8080** (identifiants `admin` / `admin`).

**Lancer un premier traitement manuellement** :

```powershell
docker compose exec airflow airflow dags unpause weather_pipeline
docker compose exec airflow airflow dags trigger weather_pipeline
```

Le DAG tourne ensuite toutes les 6 heures (UTC, sauf configuration contraire). Il télécharge des données horaires récentes et prévisionnelles de cinq villes, les charge dans `raw.weather_observations`, puis lance `dbt build`.

Suivre l'exécution dans Airflow, DAG `weather_pipeline` → Grid → Logs.

## Services

| Service | Adresse | Identifiants |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| PostgreSQL | localhost:5432 | weather / weather_local_only |
| Prometheus | http://localhost:9090 | Aucun |
| Grafana | http://localhost:3000 | admin / admin_local_only |

Ces identifiants sont **uniquement pour le développement local**. Ne pas exposer les ports sur Internet. Le fichier `.env` contient des secrets : ne pas le publier sur Git.

## Vérifier les données

```powershell
docker compose exec postgres psql -U weather -d weather -c "SELECT city, count(*) FROM raw.weather_observations GROUP BY city;"
docker compose exec postgres psql -U weather -d weather -c "SELECT * FROM public_marts.daily_weather LIMIT 10;"
```

**Pourquoi `public_marts` ?** dbt-postgres construit les noms de schémas par défaut avec `<target_schema>_<custom_schema>` : `public_staging` et `public_marts`. Les schémas `staging` et `marts` créés à l'initialisation sont réservés pour une éventuelle personnalisation de `generate_schema_name`.

Exécuter dbt à la demande :

```powershell
docker compose exec airflow bash -c "cd /opt/airflow/dbt && dbt debug --profiles-dir ."
docker compose exec airflow bash -c "cd /opt/airflow/dbt && dbt build --profiles-dir ."
```

## Monitoring

Prometheus récupère toutes les 15 secondes les métriques de l'exporteur Python `metrics` :

- `weather_postgres_up` : 1 si PostgreSQL est accessible, sinon 0.
- `weather_rows_total` : nombre de lignes RAW.
- `weather_last_ingestion_age_seconds` : ancienneté de la dernière ingestion (-1 si aucune donnée).

Dans **http://localhost:9090**, tester `weather_postgres_up` et `weather_rows_total`.

Dans **http://localhost:3000**, aller dans **Explore**, sélectionner la source **Prometheus**, saisir `weather_rows_total` puis exécuter. Pour une alerte, créer une règle basée sur `weather_postgres_up == 0` ou `weather_last_ingestion_age_seconds > 28800` (8 heures), avec une durée d'évaluation appropriée.

La source PostgreSQL est aussi provisionnée dans Grafana. Exemple de requête SQL dans Explore :

```sql
SELECT weather_date AS time, city AS metric, avg_temperature_c AS value
FROM public_marts.daily_weather
ORDER BY weather_date;
```

## Structure

```text
weather-data-platform/
├── .env.example
├── .gitignore
├── docker-compose.yml
├── Dockerfile
├── README.md
├── app/ingest.py
├── dags/weather_pipeline.py
├── sql/init.sql
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── models/
│       ├── staging/stg_weather.sql
│       ├── staging/sources.yml
│       └── marts/daily_weather.sql
└── monitoring/
    ├── Dockerfile
    ├── metrics.py
    ├── prometheus.yml
    └── grafana/datasources.yml
```

## Détails de fonctionnement

1. Airflow lance `ingest_open_meteo` : Python appelle l'API Open-Meteo pour Paris, Lille, Lyon, Bordeaux et Marseille.
2. Chaque ligne représente une heure pour une ville. Les timestamps sont en UTC (`timezone=GMT`).
3. PostgreSQL reçoit les données avec `INSERT ... ON CONFLICT ... DO UPDATE` sur `(city, observed_at)` : les relances n'ajoutent pas de doublons.
4. Airflow lance `dbt_build`. dbt crée une vue de staging, une table de statistiques journalières et exécute les tests.
5. Un exporteur Python interroge PostgreSQL et expose ses métriques. Prometheus les collecte ; Grafana les affiche.

**Limites pédagogiques** : l'API Forecast peut retourner des prévisions futures, pas uniquement des observations mesurées. Les lignes sont mises à jour à chaque ingestion ; ce projet ne conserve pas l'historique des versions de prévisions. Les métriques ne mesurent pas encore directement les durées ou échecs des tâches Airflow : elles mesurent l'état de la base et la fraîcheur des données. Airflow utilise ici une base de métadonnées SQLite avec SequentialExecutor, adaptée uniquement à un prototype local et non à un déploiement de production. Pour un usage sérieux, migrer les métadonnées Airflow vers PostgreSQL et séparer scheduler/webserver.

## Diagnostic

```powershell
docker compose ps
docker compose logs --tail=100 airflow
docker compose logs --tail=100 postgres
docker compose logs --tail=100 metrics
```

- **Port occupé** : modifier le port à gauche de `:` dans `docker-compose.yml`.
- **Aucune donnée** : vérifier les logs de `ingest_open_meteo` et l'accès réseau à Open-Meteo.
- **dbt en erreur** : lancer `dbt debug`, puis `dbt build` manuellement.
- **Table introuvable** : vérifier que le DAG a terminé et utiliser `public_marts.daily_weather`.
- **Modification de `sql/init.sql` non appliquée** : le script SQL n'est exécuté qu'à la création initiale du volume PostgreSQL.

Arrêter sans effacer les données :

```powershell
docker compose down
```

Tout effacer et réinitialiser (⚠️ supprime les volumes et les données) :

```powershell
docker compose down -v
```

## Pour aller plus loin

- Tests dbt de fraîcheur, unicité et règles métiers ; snapshots et modèles incrémentaux.
- Tests unitaires Python, CI GitHub Actions, gestion des secrets.
- Métriques Airflow dédiées, alertes Grafana, dashboards provisionnés.
- Gestion de pagination, quotas API et backfills historiques.
- Comparaison Snowflake/PostgreSQL : compute/storage, micro-partitions, warehouse, COPY INTO, coût.

API : https://open-meteo.com/en/docs
