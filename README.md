# Weather Data Platform

![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-blue?logo=postgresql)
![Airflow](https://img.shields.io/badge/Airflow-2.10.4-red?logo=apacheairflow)
![dbt](https://img.shields.io/badge/dbt--postgres-1.9.0-orange?logo=dbt)
![Docker](https://img.shields.io/badge/Docker-Compose-blue?logo=docker)
![Prometheus](https://img.shields.io/badge/Prometheus-Monitoring-orange?logo=prometheus)
![Grafana](https://img.shields.io/badge/Grafana-Dashboards-orange?logo=grafana)
![CI Status](https://github.com/Ousmane-BA100/Weather-Data-Platform/actions/workflows/ci.yml/badge.svg?branch=main)
![AWS](https://img.shields.io/badge/AWS-Planned-lightgrey)
![Terraform](https://img.shields.io/badge/Terraform-Planned-lightgrey)

## 1. Présentation du projet

Weather Data Platform est une plateforme Data Engineering de bout en bout permettant de collecter, stocker, transformer, contrôler et superviser des données météorologiques issues de l'API Open-Meteo.

Ce projet personnel reproduit les principales pratiques utilisées dans les environnements Data Engineering professionnels :

- Ingestion automatisée depuis une API REST.
- Développement de pipelines de données robustes et idempotents.
- Stockage et modélisation des données dans PostgreSQL.
- Transformations SQL et Data Quality avec dbt Core.
- Orchestration et planification avec Apache Airflow.
- Monitoring et observabilité avec Prometheus, StatsD et Grafana.
- Tests unitaires et tests d'intégration automatisés.
- Conteneurisation avec Docker et Docker Compose.
- Continuous Integration avec GitHub Actions.
- Protection des branches et Quality Gates.
- Préparation d'un déploiement Cloud automatisé sur AWS.

**Statut actuel : plateforme locale fonctionnelle, monitoring opérationnel et Continuous Integration mise en place. Déploiement Cloud en préparation.**

## 2. Table des matières

- [Architecture globale](#3-architecture-globale)
- [Stack technique](#4-stack-technique)
- [Ingestion des données](#5-ingestion-des-données)
- [Modélisation et transformation](#6-modélisation-et-transformation)
- [Orchestration Airflow](#7-orchestration-airflow)
- [Data Quality](#8-data-quality)
- [Monitoring et observabilité](#9-monitoring-et-observabilité)
- [Stratégie de tests](#10-stratégie-de-tests)
- [Continuous Integration](#11-continuous-integration)
- [Git et Quality Gates](#12-git-et-quality-gates)
- [Architecture Docker](#13-architecture-docker)
- [Structure du projet](#14-structure-du-projet)
- [Installation et démarrage](#15-installation-et-démarrage)
- [Exécution du pipeline](#16-exécution-du-pipeline)
- [Exécution des tests](#17-exécution-des-tests)
- [Documentation dbt](#18-documentation-dbt)
- [Sécurité](#19-sécurité)
- [Diagnostic](#20-diagnostic)
- [Limites actuelles](#21-limites-actuelles)
- [Roadmap](#22-roadmap)
- [Architecture cible AWS](#23-architecture-cible-aws)
- [Compétences mobilisées](#24-compétences-mobilisées)

## 3. Architecture globale

### 3.1. Architecture Data Engineering

```mermaid
flowchart TD
    API["Open-Meteo API"] --> PY["Python - Ingestion"]
    AF["Apache Airflow"] --> PY
    PY --> RAW["PostgreSQL - RAW"]

    AF --> DBT["dbt Core"]
    RAW --> DBT
    DBT --> STG["STAGING"]
    STG --> MART["MARTS"]
    DBT --> DQ["Data Quality Tests"]

    RAW --> EXP["Python Metrics Exporter"]
    AF --> SD["StatsD Exporter"]

    EXP --> PROM["Prometheus"]
    SD --> PROM
    PROM --> GRAF["Grafana"]
    MART --> GRAF
    GRAF --> ALERT["Alerting"]
```

### 3.2. Architecture de monitoring

```mermaid
flowchart LR
    PG["PostgreSQL"] --> EXP["Python Metrics Exporter"]
    AF["Airflow"] --> SD["StatsD Exporter"]
    EXP --> PROM["Prometheus"]
    SD --> PROM
    PROM --> GRAF["Grafana"]
    GRAF --> ALERT["Alerting"]
```

### 3.3. Architecture CI

```mermaid
flowchart LR
    DEV["Developer"] --> GIT["GitHub"]
    GIT --> CI["GitHub Actions"]
    CI --> TEST["Automated Tests"]
    TEST --> GATE["Quality Gates"]
    GATE --> MAIN["Stable Main Branch"]
```

## 4. Stack technique

| Domaine | Technologies |
|---|---|
| Langages | Python 3.11, SQL |
| Source de données | Open-Meteo REST API |
| Ingestion | Requests, Psycopg2 |
| Base de données | PostgreSQL 16 |
| Transformation | dbt Core, dbt-postgres 1.9.0 |
| Orchestration | Apache Airflow 2.10.4 |
| Monitoring | Prometheus 2.55.1 |
| Visualisation | Grafana 11.3.1 |
| Métriques Airflow | StatsD Exporter 0.28.0 |
| Métriques personnalisées | Prometheus Python Client |
| Qualité du code | Ruff |
| Tests automatisés | Pytest, Pytest-cov |
| Conteneurisation | Docker, Docker Compose |
| Versioning | Git, GitHub |
| Continuous Integration | GitHub Actions |
| Documentation | Markdown, Mermaid, dbt Docs |
| Cloud Computing | AWS — prévu |
| Container Registry | Amazon ECR — prévu |
| Continuous Deployment | GitHub Actions, AWS Systems Manager — prévu |
| Infrastructure as Code | Terraform — prévu |

## 5. Ingestion des données

### 5.1. Source de données

Le pipeline collecte des données météorologiques horaires depuis l'API Open-Meteo pour cinq villes françaises :

- Paris
- Lille
- Lyon
- Bordeaux
- Marseille

Les variables collectées sont les suivantes :

| Colonne | Description |
|---|---|
| `city` | Ville |
| `observed_at` | Date et heure météorologiques en UTC |
| `temperature_c` | Température en degrés Celsius |
| `humidity_pct` | Humidité relative en pourcentage |
| `precipitation_mm` | Précipitations en millimètres |
| `wind_speed_kmh` | Vitesse du vent en km/h |
| `ingested_at` | Date de la dernière ingestion |

Le pipeline récupère deux jours passés ainsi que la journée courante, qui peut inclure des données prévisionnelles.

Une exécution nominale traite environ :

```text
5 villes × 3 jours × 24 heures = 360 lignes
```

Le volume total stocké augmente progressivement avec les nouvelles dates collectées.

### 5.2. Architecture du code Python

Le module `app/ingest.py` est organisé en fonctions indépendantes afin de faciliter la maintenance, la réutilisation et les tests.

| Fonction | Responsabilité |
|---|---|
| `fetch_weather()` | Appeler l'API Open-Meteo |
| `transform_weather()` | Transformer les données JSON |
| `upsert_weather()` | Insérer ou mettre à jour PostgreSQL |
| `run()` | Coordonner le pipeline d'ingestion |

Principes appliqués :

- Séparation des responsabilités.
- Gestion des erreurs HTTP et des timeouts.
- Validation de la cohérence des données reçues.
- Normalisation des timestamps en UTC.
- Insertion par lots avec `execute_values`.
- Gestion des transactions PostgreSQL.
- Fermeture des connexions à la base de données.
- Configuration par variables d'environnement.

### 5.3. Idempotence

La table RAW possède une clé primaire composite :

```sql
PRIMARY KEY (city, observed_at)
```

L'ingestion utilise le mécanisme UPSERT de PostgreSQL :

```sql
INSERT INTO raw.weather_observations (
    city,
    observed_at,
    temperature_c,
    humidity_pct,
    precipitation_mm,
    wind_speed_kmh
)
VALUES (...)
ON CONFLICT (city, observed_at)
DO UPDATE SET
    temperature_c = EXCLUDED.temperature_c,
    humidity_pct = EXCLUDED.humidity_pct,
    precipitation_mm = EXCLUDED.precipitation_mm,
    wind_speed_kmh = EXCLUDED.wind_speed_kmh,
    ingested_at = NOW();
```

Cette stratégie permet de relancer le pipeline sans créer de doublons sur les clés métier.

Les valeurs météorologiques et la date d'ingestion peuvent être actualisées lors des exécutions successives.

Les écritures sont réalisées dans une transaction PostgreSQL afin de garantir un rollback en cas d'erreur.

## 6. Modélisation et transformation

La plateforme utilise une architecture organisée en trois couches.

```mermaid
flowchart LR
    RAW["RAW"] --> STG["STAGING"]
    STG --> MART["MARTS"]
```

| Couche | Objectif | Relation |
|---|---|---|
| RAW | Stocker les données collectées | `raw.weather_observations` |
| STAGING | Standardiser et préparer les données | `public_staging.stg_weather` |
| MARTS | Produire des agrégations métier | `public_marts.daily_weather` |

### 6.1. Couche RAW

Les données issues de l'API sont stockées dans PostgreSQL.

Le fichier `sql/init.sql` initialise les schémas et la table source.

### 6.2. Couche STAGING

Le modèle `stg_weather.sql` prépare les données pour les transformations métier.

Il utilise la fonction dbt `source()` pour référencer la table RAW.

### 6.3. Couche MARTS

Le modèle `daily_weather.sql` calcule les indicateurs journaliers par ville.

| Indicateur | Description |
|---|---|
| `avg_temperature_c` | Température moyenne journalière |
| `total_precipitation_mm` | Précipitations cumulées |
| `avg_humidity_pct` | Humidité moyenne journalière |
| `hourly_records` | Nombre d'enregistrements horaires |

Le modèle utilise `ref()` pour déclarer sa dépendance envers le modèle de staging.

Les agrégations journalières sont conçues pour être calculées en UTC.

### 6.4. Data Lineage

dbt permet de visualiser les dépendances entre les sources de données et les modèles.

![dbt Data Lineage](docs/images/dbt-lineage.png)

*Lineage des données : RAW → STAGING → MARTS.*

### 6.5. Convention de nommage des schémas

Par défaut, dbt combine le schéma cible et le schéma personnalisé :

```text
<target_schema>_<custom_schema>
```

Dans l'environnement de développement :

```text
public_staging
public_marts
```

Dans l'environnement de test, les modèles sont construits dans des schémas dédiés à partir de `analytics_test`.

## 7. Orchestration Airflow

Le DAG principal est défini dans `dags/weather_pipeline.py`.

| Paramètre | Valeur |
|---|---|
| DAG ID | `weather_pipeline` |
| Fréquence | Toutes les 6 heures |
| Expression CRON | `0 */6 * * *` |
| Catchup | Désactivé |
| Retries | 2 |
| Retry delay | 2 minutes |
| Executor local | SequentialExecutor |

### 7.1. Workflow du DAG

```mermaid
flowchart LR
    A["ingest_open_meteo"] --> B["dbt_build"]
```

- `ingest_open_meteo` : exécute le pipeline Python avec `PythonOperator`.
- `dbt_build` : exécute les transformations et les tests dbt avec `BashOperator`.

La deuxième tâche ne s'exécute que si la première réussit, conformément à la règle `all_success`.

![Airflow DAG Graph](docs/images/airflow-dag.png)

*Visualisation des tâches et de leurs dépendances dans Apache Airflow.*

### 7.2. Historique des exécutions

Airflow permet de suivre les exécutions du pipeline, les statuts des tâches, les durées, les retries et les logs.

![Airflow Grid View](docs/images/airflow-grid.png)

*Historique des exécutions du DAG weather_pipeline.*

## 8. Data Quality

La qualité des données est contrôlée par des tests génériques dbt et des tests SQL personnalisés.

### 8.1. Tests génériques

Les tests `not_null` vérifient la présence des valeurs nécessaires dans les modèles de staging et de marts.

### 8.2. Tests personnalisés

| Test | Objectif |
|---|---|
| `assert_weather_no_duplicates.sql` | Unicité du couple ville et timestamp |
| `assert_weather_valid_values.sql` | Validité des valeurs météorologiques |
| `assert_daily_weather_unique.sql` | Unicité du couple ville et date |
| `assert_daily_weather_valid_records.sql` | Validité du nombre d'enregistrements horaires |

### 8.3. Règles métier

- Température comprise entre -90 °C et 60 °C.
- Humidité comprise entre 0 % et 100 %.
- Précipitations positives ou nulles.
- Vitesse du vent positive ou nulle.
- Entre 1 et 24 enregistrements horaires par ville et par jour UTC.
- Absence de doublons.
- Absence de valeurs nulles dans les colonnes contrôlées.

La commande `dbt build` construit les modèles et exécute les tests associés.

## 9. Monitoring et observabilité

La plateforme utilise Prometheus et Grafana pour superviser les données, l'orchestration et les composants techniques.

### 9.1. Prometheus

Trois jobs sont collectés par Prometheus toutes les 15 secondes.

| Job | Endpoint interne | Fonction |
|---|---|---|
| `prometheus` | `prometheus:9090` | Supervision de Prometheus |
| `weather_metrics` | `metrics:8000` | Métriques personnalisées PostgreSQL |
| `airflow_metrics` | `statsd-exporter:9102` | Métriques Airflow |

![Prometheus Targets](docs/images/prometheus-targets.png)

*Supervision de la disponibilité des endpoints Prometheus.*

### 9.2. Métriques personnalisées

Le fichier `monitoring/metrics.py` interroge PostgreSQL et expose les métriques au format Prometheus.

| Métrique | Description |
|---|---|
| `weather_postgres_up` | Disponibilité de PostgreSQL |
| `weather_rows_total` | Nombre de lignes RAW |
| `weather_last_ingestion_age_seconds` | Ancienneté de la dernière ingestion |
| `weather_null_values` | Lignes contenant des mesures nulles |
| `weather_duplicate_rows` | Nombre de doublons excédentaires |
| `weather_invalid_values` | Lignes contenant des valeurs invalides |
| `weather_data_quality_status` | Statut global de qualité |

Le statut de qualité est représenté par :

```text
 1 = PASS
 0 = FAIL
-1 = UNKNOWN
```

Les métriques personnalisées sont de type Gauge, car leurs valeurs peuvent augmenter ou diminuer.

Malgré son suffixe `_total`, `weather_rows_total` représente ici une Gauge et non un Counter.

### 9.3. Monitoring Airflow avec StatsD

Airflow transmet ses métriques au StatsD Exporter via UDP sur le port 9125.

StatsD Exporter convertit les métriques dans un format compatible avec Prometheus et les expose sur le port 9102.

```mermaid
flowchart LR
    AF["Airflow"] -->|"UDP 9125"| SD["StatsD Exporter"]
    SD -->|"HTTP 9102"| PROM["Prometheus"]
    PROM --> GRAF["Grafana"]
```

Les métriques permettent notamment de suivre :

- Les exécutions réussies et échouées des DAG.
- Les tâches en cours d'exécution.
- Les tâches en attente.
- Les slots disponibles de l'executor.
- Les durées d'exécution des DAG.
- Les événements de fin de tâches.

Exemples de requêtes PromQL :

```promql
airflow_executor_running_tasks{job="airflow_metrics"}
```

```promql
airflow_executor_queued_tasks{job="airflow_metrics"}
```

```promql
airflow_dagrun_duration_success_weather_pipeline_count{
    job="airflow_metrics"
}
```

Certaines métriques ne sont disponibles qu'après l'apparition de l'événement correspondant.

### 9.4. Grafana — Infrastructure & Business

Le dashboard **Weather Data Platform — Monitoring** supervise la disponibilité des composants et les indicateurs métier.

Principaux KPIs :

- PostgreSQL Availability.
- Exporter Availability.
- Total Weather Records.
- Data Freshness.

![Grafana Infrastructure and Business Dashboard](docs/images/grafana-dashboard.png)

*Supervision de PostgreSQL, du volume et de la fraîcheur des données.*

### 9.5. Grafana — Airflow Orchestration

Cette section permet de superviser les performances et les exécutions des pipelines.

Principaux KPIs :

- Successful DAG Runs.
- Failed DAG Runs.
- Running Tasks.
- Queued Tasks.
- Average DAG Run Duration.

![Grafana Airflow Monitoring](docs/images/grafana-airflow.png)

*Monitoring des exécutions Airflow, des tâches et des durées.*

Les compteurs issus du StatsD Exporter peuvent être réinitialisés lors du redémarrage du service.

### 9.6. Grafana — Data Quality

Cette section permet de contrôler la qualité des données stockées dans PostgreSQL.

Principaux KPIs :

- Null Values.
- Duplicate Rows.
- Invalid Values.
- Data Quality Status.

![Grafana Data Quality Dashboard](docs/images/grafana-data-quality.png)

*Supervision des valeurs nulles, des doublons, des valeurs invalides et du statut global de qualité.*

Les métriques personnalisées contrôlent directement PostgreSQL. Elles ne représentent pas encore les résultats d'exécution des tests dbt.

### 9.7. Grafana — Alerting

Grafana permet de configurer des alertes afin de détecter les anomalies de disponibilité, de fraîcheur et de qualité.

![Grafana Alerting](docs/images/grafana-alerting.png)

*Interface de gestion des règles d'alerte Grafana.*

Exemples de conditions d'alerte :

| Alerte | Condition indicative |
|---|---|
| PostgreSQL indisponible | `weather_postgres_up < 1` |
| Exporteur indisponible | `up{job="weather_metrics"} == 0` |
| Données obsolètes | `weather_last_ingestion_age_seconds > 28800` |
| Qualité dégradée | `weather_data_quality_status == 0` |
| Qualité inconnue | `weather_data_quality_status == -1` |
| Valeurs invalides | `weather_invalid_values > 0` |
| Doublons détectés | `weather_duplicate_rows > 0` |

Le seuil indicatif de fraîcheur de huit heures tient compte de la fréquence normale d'ingestion de six heures.

Les notifications par e-mail peuvent être configurées avec SMTP.

Les identifiants SMTP et mots de passe d'application ne doivent jamais être publiés dans Git.

## 10. Stratégie de tests

La plateforme intègre plusieurs niveaux de validation afin de garantir la qualité du code, des données et des interactions entre les composants.

```mermaid
flowchart TD
    A["Ruff - Lint and Format"]
    B["Python Unit Tests"]
    C["PostgreSQL Integration Tests"]
    D["Pipeline Integration Tests"]
    E["dbt Integration Tests"]
    F["dbt Data Quality Tests"]
    G["Airflow DAG Validation"]
    H["Docker Smoke Tests"]

    A --> CI["Continuous Integration"]
    B --> CI
    C --> CI
    D --> CI
    E --> CI
    F --> CI
    G --> CI
    H --> CI
```

### 10.1. Qualité du code avec Ruff

Ruff assure :

- La détection des erreurs statiques.
- La détection des imports inutilisés.
- L'organisation des imports.
- Le respect des règles de linting.
- Le formatage du code Python.

La configuration est centralisée dans `pyproject.toml`.

### 10.2. Tests unitaires Python

Les tests unitaires utilisent Pytest, Mock et MagicMock pour isoler les composants.

| Fichier | Responsabilité |
|---|---|
| `tests/test_ingest.py` | Transformation des données |
| `tests/test_fetch_weather.py` | Appels API et erreurs HTTP |
| `tests/test_upsert_weather.py` | Connexions, transactions et UPSERT |
| `tests/test_run.py` | Coordination du pipeline |

Les scénarios testés comprennent les réponses API valides, les timeouts, les erreurs HTTP, les timestamps invalides, les données manquantes et les erreurs PostgreSQL.

Les tests unitaires ne nécessitent ni connexion à Open-Meteo ni base PostgreSQL réelle.

### 10.3. Tests d'intégration PostgreSQL

Une instance PostgreSQL dédiée aux tests est définie dans `docker-compose.test.yml`.

| Paramètre | Valeur |
|---|---|
| Service | `postgres-test` |
| Base de données | `weather_test` |
| Port local | 5433 |
| Port interne | 5432 |
| Stockage | Temporaire via tmpfs |

Les tests vérifient notamment :

- La connexion réelle à PostgreSQL.
- L'existence des tables.
- L'insertion et la mise à jour des données.
- L'idempotence.
- Les contraintes de clé primaire et NOT NULL.
- Le rollback des transactions.
- La conservation des données précédemment validées.

### 10.4. Tests d'intégration du pipeline

Les tests exécutent les fonctions réelles du pipeline Python avec une véritable base PostgreSQL.

Seuls les appels HTTP à Open-Meteo sont simulés.

Cette approche permet de tester l'ensemble du processus d'ingestion de manière reproductible, sans dépendre de la disponibilité de l'API externe.

### 10.5. Tests d'intégration dbt

Un profil dbt dédié aux tests est défini dans :

```text
tests/dbt_profiles/profiles.yml
```

Les tests permettent de vérifier :

- La connexion de dbt à PostgreSQL.
- La construction des modèles.
- Le contenu du modèle de staging.
- L'exactitude des agrégations journalières.
- La détection volontaire de données invalides.

Les résultats sont analysés à partir des données PostgreSQL et des artefacts dbt :

```text
manifest.json
run_results.json
dbt.log
```

### 10.6. Tests Airflow

Les tests Airflow sont exécutés dans une image Docker dédiée, construite à partir de `Dockerfile.test`.

Ils utilisent `DagBag` pour vérifier :

- L'importation du DAG.
- L'absence d'erreurs de parsing.
- Les identifiants des tâches.
- Les dépendances entre tâches.
- La fréquence d'exécution.
- Les opérateurs utilisés.
- Les paramètres de retries.
- Les commandes exécutées.

Ces tests valident la structure du DAG sans démarrer le scheduler ni exécuter le pipeline complet.

### 10.7. Docker Smoke Tests

Des vérifications rapides sont réalisées sur les images applicatives :

- Validation des configurations Docker Compose.
- Construction des images Airflow et Metrics.
- Vérification des dépendances Python.
- Vérification de la version Airflow.
- Vérification de l'installation dbt.
- Compilation du fichier `metrics.py`.
- Inspection des images et de leurs couches.

### 10.8. Inventaire des tests

| Catégorie | Nombre de cas prévus |
|---|---:|
| Tests unitaires Python | 33 |
| Tests d'intégration PostgreSQL | 14 |
| Tests d'intégration du pipeline | 7 |
| Tests d'intégration dbt | 5 |
| Tests de qualité dbt | 16 |
| Tests Airflow | 19 |
| **Total** | **94** |

Les contrôles Ruff et les Smoke Tests Docker s'ajoutent à cet inventaire.

Les résultats effectifs et les rapports de couverture sont disponibles dans GitHub Actions.

## 11. Continuous Integration

Le workflow CI est défini dans :

```text
.github/workflows/ci.yml
```

Il automatise la validation du code et des composants avant leur intégration dans les branches protégées.

### 11.1. Architecture du workflow

```mermaid
flowchart TD
    A["Git Push / Pull Request"]

    A --> B["Lint and Format"]
    A --> C["Python Unit Tests"]
    A --> D["PostgreSQL Integration Tests"]
    A --> E["dbt Integration Tests"]
    A --> F["Airflow DAG Validation"]
    A --> G["Docker Compose and Image Validation"]

    B --> H["Quality Gates"]
    C --> H
    D --> H
    E --> H
    F --> H
    G --> H

    H --> I{"Required checks passed?"}
    I -->|Yes| J["Merge authorized"]
    I -->|No| K["Merge blocked"]
```

### 11.2. Jobs GitHub Actions

| Job | Responsabilité |
|---|---|
| Lint and Format | Vérification Ruff |
| Python Unit Tests | Tests unitaires et couverture |
| PostgreSQL Integration Tests | Tests sur PostgreSQL temporaire |
| dbt Integration Tests | Transformations et qualité des données |
| Airflow DAG Validation | Validation du DAG dans Docker |
| Docker Compose and Image Validation | Construction et validation des images |

Les jobs utilisent des runners GitHub hébergés sous Ubuntu 24.04.

Chaque job dispose d'un environnement d'exécution isolé.

![GitHub Actions Continuous Integration](docs/images/github-actions.png)

*Exécution des six jobs de validation automatique avec GitHub Actions.*

[Consulter les exécutions GitHub Actions](https://github.com/Ousmane-BA100/Weather-Data-Platform/actions)

### 11.3. Déclenchement du workflow

Le workflow prend en charge les événements suivants :

- Push sur `main`, `develop` et `feature/**`.
- Pull Request vers `main` ou `develop`.
- Déclenchement manuel avec `workflow_dispatch`.

L'exclusion des modifications exclusivement documentaires peut être configurée avec `paths-ignore` sous l'événement `push` :

```yaml
paths-ignore:
  - "README.md"
  - "docs/**"
  - "LICENSE"
```

Lorsque cette configuration est active, les pushs contenant uniquement des modifications documentaires ne déclenchent pas la CI via l'événement `push`.

Les Pull Requests restent soumises aux contrôles obligatoires afin de préserver les Quality Gates.

### 11.4. Rapports et artefacts

GitHub Actions conserve les rapports générés pendant les validations.

| Artefact | Contenu |
|---|---|
| `python-unit-test-coverage` | Rapport de couverture Python |
| `postgresql-integration-reports` | Rapports JUnit et couverture |
| `dbt-integration-reports` | Rapports Pytest, manifestes et logs dbt |
| `airflow-dag-test-reports` | Rapport de validation Airflow |
| `docker-validation-reports` | Informations et historique des images |

Les rapports sont conservés pendant sept jours selon la configuration du workflow.

## 12. Git et Quality Gates

### 12.1. Stratégie de branches

Le projet utilise une stratégie inspirée de Git Flow.

```mermaid
flowchart TD
    A["feature/*"]
    B["Pull Request + CI"]
    C["develop"]
    D["Pull Request + CI"]
    E["main"]
    F["Future AWS Deployment"]

    A --> B --> C --> D --> E
    E -.-> F
```

| Branche | Responsabilité |
|---|---|
| `main` | Version stable |
| `develop` | Intégration des fonctionnalités |
| `feature/*` | Développement des fonctionnalités |
| `hotfix/*` | Futures corrections urgentes |

### 12.2. Pull Requests et Quality Gates

Les Pull Requests permettent de contrôler les modifications avant leur intégration.

Les six jobs de la CI constituent les contrôles de validation du projet.

![GitHub Quality Gates](docs/images/quality-gates.png)

*Validation des contrôles CI avant la fusion d'une Pull Request.*

### 12.3. Branch Protection

La protection des branches `main` et `develop` repose sur les Rulesets GitHub.

La stratégie comprend :

- Pull Requests obligatoires.
- Six contrôles CI obligatoires.
- Interdiction des force pushes.
- Protection contre la suppression des branches.
- Mise à jour des branches avant fusion.

![GitHub Branch Protection](docs/images/branch-protection.png)

*Configuration des règles de protection des branches.*

### 12.4. Convention de commits

Le projet utilise des conventions inspirées de Conventional Commits.

```text
feat: add weather ingestion pipeline
fix: aggregate weather observations by UTC date
test: add PostgreSQL integration tests
ci: automate dbt integration tests
build: define application image tags
chore: update Docker ignore files
docs: update project documentation
```

## 13. Architecture Docker

### 13.1. Services

| Service | Image |
|---|---|
| PostgreSQL | `postgres:16` |
| Airflow | `weather-airflow:local` |
| Weather Metrics | `weather-metrics:local` |
| StatsD Exporter | `prom/statsd-exporter:v0.28.0` |
| Prometheus | `prom/prometheus:v2.55.1` |
| Grafana | `grafana/grafana:11.3.1` |

Les images Airflow et Weather Metrics sont construites à partir des Dockerfiles du projet.

Une image supplémentaire est utilisée pour les tests Airflow :

```text
weather-airflow-test:local
```

### 13.2. Séparation des environnements

| Environnement | Configuration |
|---|---|
| DEV | `docker-compose.yml` |
| TEST | `docker-compose.test.yml` |
| CI | GitHub Actions et conteneurs temporaires |
| PROD | Future configuration `docker-compose.prod.yml` |

Les données PostgreSQL et Grafana sont conservées dans des volumes Docker dédiés.

Les métadonnées SQLite d'Airflow sont conservées dans le dossier local `airflow_db/`.

## 14. Structure du projet

```text
Weather-Data-Platform/
│
├── .github/
│   └── workflows/
│       └── ci.yml
│
├── app/
│   └── ingest.py
│
├── dags/
│   └── weather_pipeline.py
│
├── sql/
│   └── init.sql
│
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── models/
│   │   ├── staging/
│   │   │   ├── stg_weather.sql
│   │   │   └── sources.yml
│   │   └── marts/
│   │       ├── daily_weather.sql
│   │       └── schema.yml
│   └── tests/
│       ├── assert_weather_no_duplicates.sql
│       ├── assert_weather_valid_values.sql
│       ├── assert_daily_weather_unique.sql
│       └── assert_daily_weather_valid_records.sql
│
├── monitoring/
│   ├── .dockerignore
│   ├── Dockerfile
│   ├── metrics.py
│   ├── prometheus.yml
│   └── grafana/
│       └── datasources.yml
│
├── tests/
│   ├── test_ingest.py
│   ├── test_fetch_weather.py
│   ├── test_upsert_weather.py
│   ├── test_run.py
│   ├── dbt_profiles/
│   │   └── profiles.yml
│   └── integration/
│       ├── conftest.py
│       ├── test_postgres.py
│       ├── test_pipeline.py
│       └── test_dbt.py
│
├── tests_airflow/
│   └── test_weather_dag.py
│
├── docs/
│   └── images/
│       ├── airflow-dag.png
│       ├── airflow-grid.png
│       ├── grafana-dashboard.png
│       ├── grafana-airflow.png
│       ├── grafana-data-quality.png
│       ├── grafana-alerting.png
│       ├── prometheus-targets.png
│       ├── dbt-lineage.png
│       ├── github-actions.png
│       ├── quality-gates.png
│       └── branch-protection.png
│
├── .env.example
├── .gitignore
├── .dockerignore
├── docker-compose.yml
├── docker-compose.test.yml
├── Dockerfile
├── Dockerfile.test
├── requirements-dev.txt
├── pyproject.toml
└── README.md
```

## 15. Installation et démarrage

### 15.1. Prérequis

- Windows 10/11, Linux ou macOS avec un environnement Docker compatible.
- Docker Desktop ou Docker Engine.
- Docker Compose v2.
- Git.
- Python 3.11 pour les tests locaux.
- VS Code recommandé.
- Au moins 6 Go de RAM disponibles, 8 Go recommandés.
- Une connexion Internet.

Les commandes suivantes utilisent Git Bash ou un terminal Bash.

### 15.2. Cloner le dépôt

```bash
git clone https://github.com/Ousmane-BA100/Weather-Data-Platform.git

cd Weather-Data-Platform
```

### 15.3. Configurer les variables d'environnement

```bash
cp -n .env.example .env
```

Sous PowerShell :

```powershell
if (-not (Test-Path .env)) {
    Copy-Item .env.example .env
}
```

Adapter les variables du fichier `.env` si nécessaire.

Ne jamais publier ce fichier dans Git.

### 15.4. Valider Docker Compose

```bash
docker compose config --quiet
```

### 15.5. Construire et démarrer la plateforme

```bash
docker compose up -d --build
```

Vérifier l'état des services :

```bash
docker compose ps
```

Consulter les logs Airflow :

```bash
docker compose logs -f airflow
```

Le premier démarrage peut prendre plusieurs minutes.

### 15.6. Accéder aux services

| Service | Adresse |
|---|---|
| Airflow | http://localhost:8080 |
| PostgreSQL DEV | localhost:5432 |
| PostgreSQL TEST | localhost:5433 |
| Prometheus | http://localhost:9090 |
| Prometheus Targets | http://localhost:9090/targets |
| Grafana | http://localhost:3000 |
| StatsD Exporter | http://localhost:9102/metrics |
| dbt Docs | http://localhost:8081 — après démarrage du serveur |

Identifiants Airflow de développement :

```text
Username: admin
Password: admin
```

Les identifiants PostgreSQL et Grafana sont définis dans `.env`.

Ces configurations sont réservées au développement local.

## 16. Exécution du pipeline

### 16.1. Activer le DAG

```bash
docker compose exec airflow \
  airflow dags unpause weather_pipeline
```

### 16.2. Déclencher une exécution

```bash
docker compose exec airflow \
  airflow dags trigger weather_pipeline
```

Suivre l'exécution dans Airflow :

```text
DAGs > weather_pipeline > Grid > Logs
```

Le DAG s'exécute ensuite automatiquement toutes les six heures.

### 16.3. Vérifier les données PostgreSQL

Se connecter à PostgreSQL avec les identifiants locaux par défaut :

```bash
docker compose exec postgres \
  psql -U weather -d weather
```

Afficher les données RAW :

```sql
SELECT *
FROM raw.weather_observations
LIMIT 10;
```

Nombre d'enregistrements par ville :

```sql
SELECT
    city,
    COUNT(*) AS total_records
FROM raw.weather_observations
GROUP BY city
ORDER BY city;
```

Vérifier les doublons :

```sql
SELECT
    city,
    observed_at,
    COUNT(*)
FROM raw.weather_observations
GROUP BY city, observed_at
HAVING COUNT(*) > 1;
```

Consulter les agrégations journalières :

```sql
SELECT *
FROM public_marts.daily_weather
ORDER BY weather_date DESC, city
LIMIT 20;
```

### 16.4. Exécuter dbt manuellement

Vérifier la connexion :

```bash
docker compose exec airflow bash -c \
  "cd /opt/airflow/dbt && dbt debug --profiles-dir ."
```

Construire les modèles et exécuter les tests :

```bash
docker compose exec airflow bash -c \
  "cd /opt/airflow/dbt && dbt build --profiles-dir ."
```

Exécuter uniquement les tests :

```bash
docker compose exec airflow bash -c \
  "cd /opt/airflow/dbt && dbt test --profiles-dir ."
```

### 16.5. Interroger les métriques Prometheus

Accéder à http://localhost:9090.

Exemples de requêtes PromQL :

```promql
weather_rows_total{job="weather_metrics"}
```

```promql
weather_postgres_up{job="weather_metrics"}
```

```promql
weather_last_ingestion_age_seconds{job="weather_metrics"}
```

```promql
weather_data_quality_status{job="weather_metrics"}
```

```promql
up{job="airflow_metrics"}
```

### 16.6. Interroger les données métier dans Grafana

Une source PostgreSQL est provisionnée dans Grafana.

Exemple de requête SQL dans Explore :

```sql
SELECT
    weather_date AS time,
    city AS metric,
    avg_temperature_c AS value
FROM public_marts.daily_weather
ORDER BY weather_date;
```

Cette source permet de construire des visualisations métier complémentaires aux dashboards de monitoring.

## 17. Exécution des tests

### 17.1. Préparer l'environnement Python

Créer un environnement virtuel avec Python 3.11 :

```bash
python -m venv .venv
```

Activation sous Windows avec Git Bash :

```bash
source .venv/Scripts/activate
```

Sous PowerShell :

```powershell
.venv\Scripts\Activate.ps1
```

Sous Linux ou macOS :

```bash
source .venv/bin/activate
```

Installer les dépendances :

```bash
python -m pip install -r requirements-dev.txt
```

### 17.2. Ruff

Vérifier le code :

```bash
python -m ruff check .
```

Vérifier le formatage :

```bash
python -m ruff format --check .
```

Corriger automatiquement les problèmes compatibles :

```bash
python -m ruff check . --fix

python -m ruff format .
```

### 17.3. Tests unitaires

```bash
python -m pytest -m "not integration" -v
```

Avec rapport de couverture :

```bash
python -m pytest \
  -m "not integration" \
  --cov=app \
  --cov-report=term-missing \
  -v
```

Générer un rapport HTML :

```bash
python -m pytest \
  -m "not integration" \
  --cov=app \
  --cov-report=html
```

Le rapport est disponible dans :

```text
htmlcov/index.html
```

### 17.4. Démarrer PostgreSQL TEST

```bash
docker compose \
  -p weather-test \
  -f docker-compose.test.yml \
  up -d --wait postgres-test
```

### 17.5. Tests d'intégration PostgreSQL

```bash
python -m pytest \
  tests/integration/test_postgres.py \
  -m integration -v
```

### 17.6. Tests d'intégration du pipeline

```bash
python -m pytest \
  tests/integration/test_pipeline.py \
  -m integration -v
```

### 17.7. Tests d'intégration dbt

Vérifier le profil de test :

```bash
dbt debug \
  --project-dir dbt \
  --profiles-dir tests/dbt_profiles \
  --profile weather_test_profile \
  --target test
```

Exécuter les tests :

```bash
python -m pytest \
  tests/integration/test_dbt.py \
  -m integration -v
```

### 17.8. Exécuter tous les tests Python

```bash
python -m pytest tests/ -v
```

PostgreSQL TEST doit être démarré pour les tests d'intégration.

### 17.9. Tests Airflow

Construire l'image applicative :

```bash
docker build \
  -t weather-airflow:local \
  -f Dockerfile .
```

Construire l'image de test :

```bash
docker build \
  -t weather-airflow-test:local \
  -f Dockerfile.test .
```

Exécuter les tests sous Windows avec Git Bash :

```bash
MSYS_NO_PATHCONV=1 docker run --rm \
  --network none \
  --entrypoint python \
  -e PYTHONPATH=/opt/airflow \
  -e AIRFLOW_HOME=/tmp/airflow \
  -e PYTHONDONTWRITEBYTECODE=1 \
  -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
  -v "$(pwd -W)/app:/opt/airflow/app:ro" \
  -v "$(pwd -W)/dags:/opt/airflow/dags:ro" \
  -v "$(pwd -W)/tests_airflow:/opt/airflow/tests_airflow:ro" \
  -v "$(pwd -W)/pyproject.toml:/opt/airflow/pyproject.toml:ro" \
  weather-airflow-test:local \
  -m pytest /opt/airflow/tests_airflow/ \
  -v -p no:cacheprovider
```

Sous Linux ou macOS, utiliser `$(pwd)` à la place de `$(pwd -W)` et retirer `MSYS_NO_PATHCONV=1`.

### 17.10. Validation Docker

Valider les configurations :

```bash
docker compose -f docker-compose.yml config --quiet

docker compose -f docker-compose.test.yml config --quiet
```

Construire les images :

```bash
docker compose build airflow metrics
```

Vérifier les dépendances Airflow :

```bash
docker run --rm \
  --network none \
  --entrypoint python \
  weather-airflow:local \
  -c "import airflow, requests, psycopg2; print(airflow.__version__)"
```

Vérifier dbt :

```bash
docker run --rm \
  --network none \
  --entrypoint dbt \
  weather-airflow:local \
  --version
```

Vérifier les dépendances Metrics :

```bash
docker run --rm \
  --network none \
  --entrypoint python \
  weather-metrics:local \
  -c "import psycopg2, prometheus_client; print('OK')"
```

Inspecter les images :

```bash
docker image ls

docker image inspect weather-airflow:local

docker image history weather-metrics:local
```

### 17.11. Arrêter l'environnement de test

```bash
docker compose \
  -p weather-test \
  -f docker-compose.test.yml \
  down
```

Les données temporaires de PostgreSQL TEST ne sont pas conservées.

## 18. Documentation dbt

dbt Docs permet de consulter :

- Les sources de données.
- Les modèles SQL.
- Les descriptions des modèles et colonnes.
- Les tests de qualité.
- Les métadonnées PostgreSQL.
- Les dépendances entre modèles.
- Le Data Lineage.

### 18.1. Générer la documentation

```bash
docker compose exec airflow bash -c \
  "cd /opt/airflow/dbt && dbt docs generate --profiles-dir ."
```

Les principaux fichiers générés sont :

| Fichier | Description |
|---|---|
| `index.html` | Interface web |
| `manifest.json` | Modèles, dépendances et configurations |
| `catalog.json` | Métadonnées des tables et colonnes |

Ces fichiers sont générés dans `dbt/target/`.

### 18.2. Consulter la documentation localement

Depuis la racine du projet :

```bash
python -m http.server 8081 \
  --bind 127.0.0.1 \
  --directory dbt/target
```

Ouvrir :

http://localhost:8081

Utiliser `Ctrl + C` pour arrêter le serveur.

### 18.3. Publication en ligne

La publication de dbt Docs sur GitHub Pages constitue une prochaine évolution du projet.

L'objectif est de permettre la consultation de la documentation technique et du lineage directement depuis un navigateur, sans installation locale.

Un workflow GitHub Actions dédié sera mis en place après vérification des informations contenues dans les artefacts générés.

## 19. Sécurité

Les pratiques suivantes sont appliquées ou intégrées à la stratégie du projet :

- Séparation des environnements DEV, TEST et CI.
- Utilisation de variables d'environnement.
- Exclusion des secrets du dépôt Git.
- Exclusion des fichiers inutiles des contextes Docker.
- Utilisation d'identifiants fictifs dans les tests.
- Isolation de PostgreSQL TEST sur le port 5433.
- Transactions PostgreSQL pour garantir la cohérence des écritures.
- Tests automatisés avant intégration du code.
- Permissions GitHub Actions limitées à `contents: read` pour la CI.
- Protection des branches sensibles.
- Exécution des tests Airflow et des Smoke Tests sans accès réseau.
- Versions explicites pour les principaux composants.

Les fichiers et dossiers suivants ne doivent pas être versionnés :

```text
.env
.venv/
airflow_db/
__pycache__/
.pytest_cache/
.ruff_cache/
htmlcov/
coverage.xml
dbt/target/
dbt/logs/
dbt/dbt_packages/
.ci-dbt-artifacts/
.ci-airflow-artifacts/
.ci-docker-artifacts/
```

Les captures d'écran et les fichiers documentaires du dossier `docs/` sont versionnés dans Git, mais peuvent être exclus des contextes de construction Docker.

Les ports des services locaux ne doivent pas être exposés directement sur Internet.

## 20. Diagnostic

### 20.1. Vérifier les services

```bash
docker compose ps
```

### 20.2. Consulter les logs

```bash
docker compose logs --tail=100 airflow

docker compose logs --tail=100 postgres

docker compose logs --tail=100 metrics

docker compose logs --tail=100 statsd-exporter

docker compose logs --tail=100 prometheus

docker compose logs --tail=100 grafana
```

### 20.3. Problèmes fréquents

| Problème | Solution |
|---|---|
| Port déjà occupé | Modifier le port hôte dans Docker Compose |
| Aucune donnée RAW | Vérifier les logs Airflow et Open-Meteo |
| DAG introuvable | Vérifier les imports et le dossier `dags/` |
| dbt en erreur | Exécuter `dbt debug` puis `dbt build` |
| Table MART introuvable | Vérifier le DAG et le schéma `public_marts` |
| Prometheus Target DOWN | Vérifier le service et sa configuration réseau |
| Grafana No Data | Vérifier la source, la requête et la période |
| Métrique Airflow absente | Vérifier StatsD Exporter et déclencher le DAG |
| Test PostgreSQL en erreur | Vérifier PostgreSQL TEST et le port 5433 |
| Échec de construction Docker | Consulter les logs du build |
| Check GitHub Actions en erreur | Consulter les logs et artefacts du job |
| dbt Docs inaccessible | Vérifier la génération des fichiers et le serveur HTTP |

Le script `sql/init.sql` est exécuté uniquement lors de l'initialisation du volume PostgreSQL.

### 20.4. Arrêter sans supprimer les données

```bash
docker compose down
```

### 20.5. Réinitialiser les volumes Docker

Attention : cette commande supprime les volumes Docker associés au projet et leurs données.

```bash
docker compose down -v
```

Le dossier local `airflow_db/`, utilisé comme bind mount, n'est pas automatiquement supprimé.

## 21. Limites actuelles

Le projet constitue une plateforme pédagogique avancée et un environnement de développement local. Il n'est pas encore destiné à une utilisation en production.

Principales limites :

- Open-Meteo Forecast peut fournir des données prévisionnelles et non uniquement des observations mesurées.
- Les différentes versions historiques des prévisions ne sont pas conservées.
- Airflow utilise SQLite et SequentialExecutor.
- Le scheduler et le webserver Airflow sont regroupés dans un même service.
- Les fichiers applicatifs Airflow sont montés depuis l'hôte plutôt qu'intégrés dans une image de production autonome.
- Les métriques de qualité PostgreSQL ne sont pas directement reliées aux résultats des tests dbt.
- Les requêtes de monitoring peuvent effectuer des scans complets de la table RAW.
- Les dashboards et alertes Grafana créés manuellement doivent encore être exportés et provisionnés automatiquement.
- La CI reconstruit certaines images dans plusieurs jobs indépendants.
- La validation Docker ne constitue pas encore un test end-to-end complet.
- La haute disponibilité, les sauvegardes automatisées et la reprise après incident restent à mettre en place.

## 22. Roadmap

### Phase 1 — Data Engineering

- [x] Ingestion Open-Meteo avec Python.
- [x] Stockage PostgreSQL.
- [x] Pipeline idempotent.
- [x] Modélisation dbt.
- [x] Orchestration Airflow.
- [x] Conteneurisation Docker.

### Phase 2 — Monitoring et observabilité

- [x] Exporteur de métriques Python.
- [x] Collecte Prometheus.
- [x] Dashboards Grafana.
- [x] Intégration StatsD Exporter.
- [x] Monitoring des exécutions Airflow.
- [x] Métriques de qualité des données.
- [ ] Provisioning automatique des dashboards et alertes.
- [ ] Intégration des résultats dbt dans le monitoring.

### Phase 3 — Tests et qualité

- [x] Refactorisation du pipeline Python.
- [x] Configuration Ruff.
- [x] Tests unitaires Pytest.
- [x] Tests d'intégration PostgreSQL.
- [x] Tests d'intégration du pipeline.
- [x] Tests d'intégration dbt.
- [x] Tests de qualité dbt.
- [x] Validation des DAG Airflow.

### Phase 4 — Continuous Integration

- [x] Stratégie de branches Git.
- [x] Workflow GitHub Actions.
- [x] Automatisation des tests Python.
- [x] Automatisation des tests PostgreSQL.
- [x] Automatisation des tests dbt.
- [x] Automatisation des tests Airflow.
- [x] Validation Docker Compose.
- [x] Construction des images applicatives.
- [x] Génération des rapports CI.
- [x] Stratégie de Pull Requests et Quality Gates.
- [ ] Optimisation du cache Docker et des exécutions CI.

### Phase 5 — Documentation

- [x] Documentation de l'architecture.
- [x] Diagrammes Mermaid.
- [x] Documentation des tests.
- [x] Documentation du monitoring.
- [x] Captures d'écran des interfaces.
- [x] Génération locale de dbt Docs.
- [ ] Publication de dbt Docs sur GitHub Pages.
- [ ] Automatisation de la publication documentaire.

### Phase 6 — Préparation de la production

- [ ] Migration des métadonnées Airflow vers PostgreSQL.
- [ ] Configuration LocalExecutor.
- [ ] Séparation du scheduler et du webserver.
- [ ] Construction d'images applicatives autonomes.
- [ ] Création de `docker-compose.prod.yml`.
- [ ] Configuration des health checks.
- [ ] Gestion des sauvegardes.
- [ ] Tests end-to-end.

### Phase 7 — AWS Cloud

- [ ] Configuration du compte AWS.
- [ ] Configuration IAM et rôles.
- [ ] Configuration des budgets et alertes de coûts.
- [ ] Configuration VPC et Security Groups.
- [ ] Création des repositories Amazon ECR.
- [ ] Authentification GitHub Actions via OIDC.
- [ ] Publication des images Docker dans ECR.
- [ ] Déploiement sur Amazon EC2.
- [ ] Gestion des secrets avec AWS Systems Manager.
- [ ] Monitoring infrastructure avec Amazon CloudWatch.

### Phase 8 — Continuous Deployment

- [ ] Automatisation du déploiement depuis GitHub Actions.
- [ ] Versioning des images par commit SHA.
- [ ] Déploiement via AWS Systems Manager.
- [ ] Validation post-déploiement.
- [ ] Stratégie de rollback.
- [ ] Build Once, Deploy Many.

### Phase 9 — Infrastructure as Code

- [ ] Provisionnement AWS avec Terraform.
- [ ] Gestion des ressources IAM.
- [ ] Provisionnement réseau.
- [ ] Provisionnement ECR et EC2.
- [ ] Gestion des variables et du state Terraform.
- [ ] Automatisation des changements d'infrastructure.

## 23. Architecture cible AWS

L'architecture suivante représente le futur déploiement de la plateforme. Elle n'est pas encore provisionnée.

```mermaid
flowchart TD
    DEV["Developer"] --> GIT["GitHub Repository"]
    GIT --> CI["GitHub Actions CI"]
    CI --> TEST["Tests and Quality Gates"]
    TEST --> BUILD["Docker Build"]

    BUILD --> ECR["Amazon ECR"]
    CI -.-> IAM["OIDC / IAM Role"]
    IAM -.-> ECR
    IAM -.-> SSM["AWS Systems Manager"]

    SSM --> EC2
    ECR --> EC2

    subgraph AWS["AWS Cloud"]
        EC2["Amazon EC2"]

        EC2 --> AF["Apache Airflow"]
        EC2 --> PG["PostgreSQL"]
        EC2 --> MET["Weather Metrics"]
        EC2 --> SD["StatsD Exporter"]
        EC2 --> PROM["Prometheus"]
        EC2 --> GRAF["Grafana"]

        EBS["Amazon EBS"] --- EC2
        PARAM["Parameter Store"] -.-> EC2
        EC2 --> CW["Amazon CloudWatch"]
    end

    TF["Terraform"] -.-> AWS
```

L'objectif est de mettre en place un déploiement Cloud automatisé, sécurisé et reproductible.

La stratégie cible repose sur le principe **Build Once, Deploy Many** : construire une image, la tester, la publier et déployer exactement la même version dans les environnements concernés.

## 24. Compétences mobilisées

| Domaine | Compétences |
|---|---|
| Data Ingestion | API REST, JSON, ingestion par lots |
| Python | Modularité, gestion des erreurs, transactions |
| SQL | Agrégations, contraintes, UPSERT, modélisation |
| Data Transformation | dbt, sources, ref, lineage |
| Orchestration | DAG, scheduling, retries, dépendances |
| Data Quality | Unicité, complétude, validité, fraîcheur |
| Observabilité | Prometheus, StatsD, PromQL, Grafana |
| Software Engineering | Tests, mocking, linting, couverture |
| DevOps | Docker, Git, GitHub Actions, Quality Gates |
| Documentation | Markdown, Mermaid, dbt Docs |
| Cloud Engineering | AWS, IAM, ECR, EC2 — en préparation |
| Infrastructure as Code | Terraform — en préparation |

## 25. Documentation et ressources

- [Open-Meteo API](https://open-meteo.com/en/docs)
- [Python](https://docs.python.org/3/)
- [PostgreSQL](https://www.postgresql.org/docs/)
- [Apache Airflow](https://airflow.apache.org/docs/)
- [dbt](https://docs.getdbt.com/)
- [Prometheus](https://prometheus.io/docs/)
- [Grafana](https://grafana.com/docs/)
- [Docker](https://docs.docker.com/)
- [Pytest](https://docs.pytest.org/)
- [Ruff](https://docs.astral.sh/ruff/)
- [GitHub Actions](https://docs.github.com/actions)
- [AWS](https://docs.aws.amazon.com/)
- [Terraform](https://developer.hashicorp.com/terraform/docs)

## 26. Auteur

**Ousmane BA — Data Engineer**

Diplômé d'un Master 2 en Ingénierie de la Donnée et Modélisation Statistique et d'un Mastère en Data Engineering.

Projet personnel consacré à la conception de plateformes de données, à l'orchestration, à la qualité des données, à l'observabilité et à l'automatisation des processus CI/CD.

[GitHub — Ousmane BA](https://github.com/Ousmane-BA100)

---

*Weather Data Platform — From Data Ingestion to Cloud Deployment.*