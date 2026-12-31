# MetroPT-3 : caractérisation des pannes d'un compresseur de métro avec Apache Spark

## 1. But et besoin métier

Ce projet met en œuvre un pipeline **Big Data batch reproductible** sur données historiques de capteurs industriels afin de répondre à la question métier suivante :

> **Comment l'analyse temporelle des données des capteurs permet-elle de caractériser les pannes d'un compresseur de métro et de repérer d'éventuels signes précurseurs ?**

Le système repose sur une séparation stricte entre le calcul distribué et la restitution :
- **Apache Spark + HDFS** (cluster Docker) assurent l'ingestion, le contrôle qualité, l'annotation des pannes et le calcul des indicateurs agrégés en **Spark SQL** (traitement par lot).
- **Streamlit + Plotly** lisent uniquement les petits fichiers **Parquet** exportés dans `output/results/` pour afficher le tableau de bord interactif, sans jamais lancer Spark.

*(Ce projet est une analyse historique et exploratoire : ce n'est ni un système de prédiction, ni une surveillance en temps réel.)*

---

## 2. Données : MetroPT-3 Dataset

- **Source :** UCI Machine Learning Repository — https://archive.ics.uci.edu/dataset/791/metropt+3+dataset
- **DOI :** `10.24432/C5VW3R` — **Licence :** `CC BY 4.0`
- **Fichier brut :** `MetroPT3(AirCompressor).csv` (renommé `data/MetroPT3.csv`, `218 300 507` octets / `208,2 Mo`, non versionné sur Git car > 100 Mo).
- **Volume et période :** **1 516 948 mesures** du `2020-02-01 00:00:00` au `2020-09-01 03:59:50` (212 jours).
- **Fréquence réelle mesurée :** bien que la documentation UCI mentionne 1 Hz, la médiane et le p95 de l'écart entre mesures consécutives sont de **10 secondes** (`min = 8 s`, `max = 172 918 s`, `0` doublon d'horodatage, **`331` trous temporels > 60 s**).

---

## 3. Définitions techniques et métier

### 3.1 Schéma et capteurs

La première colonne sans nom du CSV est renommée `record_index` (`Long`). Les timestamps sont lus en `UTC` (`spark.sql.session.timeZone = UTC`) sans conversion locale.

| Colonne | Type Spark | Catégorie | Définition |
|---|---|---|---|
| `record_index` | `Long` | Index | Identifiant de ligne du CSV d'origine |
| `timestamp` | `Timestamp` | Temps | Horodatage UTC de la mesure |
| `TP2` | `Double` | Analogique | Pression au compresseur (bar) |
| `TP3` | `Double` | Analogique | Pression au panneau pneumatique (bar) |
| `H1` | `Double` | Analogique | Pression liée au séparateur cyclonique (bar) |
| `DV_pressure` | `Double` | Analogique | Chute de pression à la décharge des sécheurs (bar) |
| `Reservoirs` | `Double` | Analogique | Pression des réservoirs (bar) |
| `Oil_temperature` | `Double` | Analogique | Température de l'huile (°C) |
| `Motor_current` | `Double` | Analogique | Courant du moteur électrique (A) |
| `COMP` | `Integer` | Numérique {0, 1} | Vanne d'admission d'air (`1` lorsqu'il n'y a pas d'admission d'air) |
| `DV_eletric` | `Integer` | Numérique {0, 1} | Vanne de sortie ; `1` lorsque le compresseur est **en charge** |
| `Towers` | `Integer` | Numérique {0, 1} | Tour de séchage active (à `1` dans 91,98 % des mesures) |
| `MPG` | `Integer` | Numérique {0, 1} | Commande de démarrage en charge (83,27 % à `1`) |
| `LPS` | `Integer` | Numérique {0, 1} | Signal de basse pression < 7 bar (0,34 % à `1`) |
| `Pressure_switch` | `Integer` | Numérique {0, 1} | Décharge dans les tours de séchage (99,14 % à `1`) |
| `Oil_level` | `Integer` | Numérique {0, 1} | Signal niveau d'huile (à `1` dans **90,42 %** des mesures : documenté sans être interprété comme une panne) |
| `Caudal_impulses` | `Integer` | Numérique {0, 1} | Impulsions du débitmètre (93,71 % à `1`) |

### 3.2 Référentiel des pannes et statuts

Quatre pannes documentées de type `Air Leak` (sévérité `High stress`) sont annotées avec `end_exclusive = end_time_documented + 1 minute` :

| `failure_id` | Début (`start_time`) | Fin documentée | Durée |
|---|---|---|---|
| `F1` | `2020-04-18 00:00:00` | `2020-04-18 23:59:00` | 24 h 00 |
| `F2` | `2020-05-29 23:30:00` | `2020-05-30 06:00:00` | 6 h 31 |
| `F3` | `2020-06-05 10:00:00` | `2020-06-07 14:30:00` | 52 h 31 |
| `F4` | `2020-07-15 14:30:00` | `2020-07-15 19:00:00` | 4 h 31 |

Chaque mesure reçoit un `failure_status` (priorité `Failure > Before_Failure > After_Failure > Normal`) :
- `Before_Failure` : `[start_time - 24 h, start_time[`
- `Failure` : `[start_time, end_exclusive[`
- `After_Failure` : `[end_exclusive, end_exclusive + 24 h[`
- `Normal` : toute mesure hors de ces 4 fenêtres (`failure_id = NULL`, ou `'REF'` dans les tables comparatives).

### 3.3 Indicateurs (KPI) calculés

- **Fenêtres fixes (`kpi_15min`) et glissantes (`kpi_sliding`) :** agrégations par fenêtre de 15 min (fixe, et glissante avec pas de 5 min), groupées par `(fenêtre, failure_status, failure_id)`.
- **`coverage_pct` et `is_incomplete` :** ratio `100 * n_mesures / 90` (90 mesures attendues sur 15 min à 10 s). Sous `80 %`, la fenêtre est marquée incomplète (`is_incomplete = true`).
- **Activations (`0 -> 1`) et changements d'état (`!=`) :** calculés via `LAG` sur la série complète **avant** fenêtrage (partitionné par jour avec raccord à minuit), en ignorant la première mesure et toute transition après un trou `> 60 s`.
- **`ecart_standardise` :** `(valeur_phase - valeur_normale) / ecart_type_normal`, permettant de comparer des variables d'unités différentes (bar, °C, A, %).
- **Taux de charge et cycle (`kpi_cycle`) :** pourcentage du temps passé avec `DV_eletric = 1`, et comparaison des pressions/courant séparément en charge (`1`) et hors charge (`0`).
- **Signes précurseurs (`kpi_precursors`, `kpi_signes`) :** agrégation par heure relative au début de panne (`H-24` à `H-1`, puis `H0+`) ; écart jugé notable lorsque `|ecart_standardise| >= 1`.

---

## 4. Architecture du cluster Docker

Définie dans `compose.yaml` et `hadoop.env` (tous les nœuds sont des conteneurs sur une seule machine physique) :

| Service | Rôle | Configuration / Ports |
|---|---|---|
| `spark-master` | Coordinateur Spark Standalone | Port `8080` (Web UI), `7077` (RPC) |
| `spark-worker-1`, `spark-worker-2` | Exécution distribuée des tâches | 2 cœurs et 1 Go chacun (executors à `512m`), ports `8081` et `8082` |
| `jupyter` | **Driver Spark** + JupyterLab | Ports `8888` (JupyterLab) et `4040` (Spark UI) |
| `namenode` | Métadonnées HDFS (`hdfs://namenode:8020`) | Port `9870`, blocs de `128 Mo`, réplication `2` |
| `datanode-1`, `datanode-2` | Stockage distribué des blocs HDFS | Profil `--profile hdfs` |

---

## 5. Structure du projet

```text
Projet_BigData/
├── compose.yaml, Dockerfile, hadoop.env, requirements-jupyter.txt   # Cluster Spark + HDFS + Jupyter
├── data/
│   └── MetroPT3.csv                                               # CSV brut (non suivi par Git)
├── notebooks/
│   ├── 01_preparation.ipynb                                       # Phases 1-3 : schéma, qualité, annotation, Parquet
│   ├── 02_kpi.ipynb                                               # Phase 4 : KPI fenêtrés, explain(), tests à la main
│   ├── sql/kpi_fenetres.sql                                       # Requêtes Spark SQL (Phase 4)
│   └── etape5_analyse_pannes/
│       ├── 03_analyse_pannes.ipynb                                # Phase 5 : comparaisons, précurseurs, cycle
│       └── kpi_pannes.sql                                         # Requêtes Spark SQL (Phase 5)
├── output/results/                                                # 10 tables Parquet agrégées exportées depuis HDFS
└── dashboard/
    ├── app.py                                                     # Application Streamlit (4 pages, Plotly)
    └── requirements.txt                                           # Dépendances locales du dashboard
```

*(Note : `requirements-jupyter.txt` est dédié à l'image Docker Spark/Jupyter Python 3.10 sans réinstaller PySpark ; `dashboard/requirements.txt` est dédié à l'exécution locale de Streamlit. Les deux fichiers restent volontairement séparés.)*

---

## 6. Choix techniques réalisés

- **Schéma explicite (`StructType`) sans `inferSchema` :** contrôle strict des types et renommage de la première colonne en `record_index`.
- **Contrôle qualité sans imputation ni suppression statistique :** `0` timestamp invalide, `0` NULL, `0` doublon, `1 512 619` petites pressions négatives (jusqu'à `-0,036` bar) signalées dans `quality_report` et conservées.
- **API DataFrame vs Spark SQL :** DataFrame API pour l'ingestion, le nettoyage, l'annotation et l'écriture Parquet (`clean`, `annotated` partitionné par `month`) ; **100 % Spark SQL** (`spark.sql(...)`) pour les 10 tables KPI.
- **Broadcast vs Shuffle :** jointures `broadcast` pour les tables minuscules (4 pannes lors de l'annotation, 212 jours pour le raccord `LAG` à minuit) afin d'éviter des shuffles coûteux ; `shuffle` (`Exchange`) utilisé uniquement pour les `GROUP BY` et dédoublonnages globaux. Aucun `collect()` sur les 1,5 M de lignes brutes.

---

## 7. Exécution du pipeline (traitement et tests)

HDFS n'ayant pas de volume persistant, un `docker compose down` efface son contenu.

### Sous Windows (PowerShell)

1. Placer `MetroPT3.csv` dans `data/MetroPT3.csv`.
2. Démarrer le cluster et charger le CSV dans HDFS :
   ```powershell
   docker compose --profile hdfs up -d
   docker exec projet-bigdata-namenode-1 bash -c "hdfs dfsadmin -safemode wait && hdfs dfs -mkdir -p /user/etudiant/metropt && hdfs dfs -put -f /data/MetroPT3.csv /user/etudiant/metropt/MetroPT3.csv"
   ```
3. Exécuter les 3 notebooks (qui incluent tous les tests `assert` : bornes temporelles, totaux de contrôle, mini-jeu calculé à la main) :
   ```powershell
   foreach ($nb in @("01_preparation", "02_kpi", "etape5_analyse_pannes/03_analyse_pannes")) {
     docker exec projet-bigdata-jupyter-1 jupyter nbconvert --to notebook --execute --inplace /opt/kit/notebooks/$nb.ipynb --ExecutePreprocessor.timeout=1200
     if ($LASTEXITCODE -ne 0) { break }
   }
   ```
4. Exporter les résultats Parquet vers `output/results/` :
   ```powershell
   Remove-Item -Recurse -Force output/results -ErrorAction SilentlyContinue
   docker exec projet-bigdata-namenode-1 hdfs dfs -get /user/etudiant/metropt/results /output/
   ```

### Sous Linux / Codespaces (Bash)

```bash
docker compose --profile hdfs up -d
sleep 30
docker compose exec namenode hdfs dfs -mkdir -p /user/etudiant/metropt
docker compose exec namenode hdfs dfs -put -f /data/MetroPT3.csv /user/etudiant/metropt/
for n in 01_preparation 02_kpi etape5_analyse_pannes/03_analyse_pannes; do
  docker compose exec jupyter jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=1200 notebooks/$n.ipynb || break
done
rm -rf output/results
docker compose exec namenode hdfs dfs -get /user/etudiant/metropt/results /output/
```

---

## 8. Lancement du dashboard Streamlit

```powershell
pip install -r dashboard/requirements.txt
streamlit run dashboard/app.py
```

Accessible sur `http://localhost:8501` (4 pages : **Vue générale**, **Analyse des pannes**, **Surveillance des capteurs**, **Comparaison des pannes**). Lit uniquement `output/results/` avec `@st.cache_data` (ni Spark ni Docker requis).

---

## 9. Plan d'exécution Spark (`explain("formatted")` sur `kpi_15min`)

1. **Entrée :** `Scan parquet` sur `annotated` (`4` partitions).
2. **Agrégation partielle :** `HashAggregate` calcule localement `partial_count`, `partial_avg`, `partial_min`, `partial_max`, `partial_stddev_samp`, `partial_sum` sur chaque partition.
3. **Shuffle (`Exchange`) :** `Exchange hashpartitioning(w, failure_status, failure_id, 8)` redistribue les résultats partiels sur `8` partitions pour réunir les mesures d'une même fenêtre et phase.
4. **Agrégation finale :** `HashAggregate` produit les `17 095` fenêtres fixes.
5. **AQE (`AdaptiveSparkPlan`) :** adapte dynamiquement le plan pendant l'exécution.
6. **Justification de `spark.sql.shuffle.partitions = 8` :** 2 workers × 2 cœurs = 4 cœurs disponibles ; 8 partitions offrent 2 tâches par cœur pour équilibrer la charge sur ~208 Mo sans surcoût d'ordonnancement.

---

## 10. Résultats principaux et limites

- **Répartition globale (`1 516 948` mesures, `87,55 h` de pannes) :** `Normal` = `1 433 109` (`94,47 %`), `Failure` = `29 971` (`1,98 %`), `Before_Failure` = `28 668` (`1,89 %`), `After_Failure` = `25 200` (`1,66 %`).
- **Pendant les pannes :** le compresseur est en charge (`DV_eletric = 1`) entre **97,05 % et 100 %** du temps (contre **14,30 %** en période `Normal`), avec une chute de `DV_pressure` et une hausse de `TP2` et `Motor_current`.
- **Signes précurseurs (24 h avant) :** aucun signe commun net au seuil de `|ecart_standardise| >= 1` (`Oil_temperature` s'écarte sur 2 pannes mais dans des sens opposés : 1 hausse, 1 baisse ; `Motor_current` sur 1 panne).
- **Limites :** 4 pannes d'un seul compresseur (aucune généralisation prédictive possible) ; couverture partielle avant `F1` (`72,93 %`), avant `F4` (`71,59 %`) et après `F3` (`9,12 %`) ; nœuds Docker hébergés sur une seule machine physique ; bonus (corrélations, variation inter-fenêtres, sensibilité 6 h/12 h/24 h) non implémentés.
