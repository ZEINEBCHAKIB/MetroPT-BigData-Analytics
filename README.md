# MetroPT-3 : caractérisation des pannes d'un compresseur de métro avec Apache Spark

**Question métier :** comment l'analyse temporelle des données des capteurs permet-elle de caractériser les pannes d'un compresseur de métro et de repérer d'éventuels signes précurseurs ?

Traitement **batch reproductible** sur données historiques. Ce n'est pas un système de prédiction ni de surveillance en temps réel.

## Données

- MetroPT-3, UCI Machine Learning Repository : https://archive.ics.uci.edu/dataset/791/metropt+3+dataset
- DOI : 10.24432/C5VW3R. Licence : CC BY 4.0.
- 1 516 948 mesures, du 2020-02-01 00:00:00 au 2020-09-01 03:59:50.
- Écart entre mesures : médiane 10 s (la documentation indique 1 Hz), p95 10 s, maximum 172 918 s ; 331 trous de plus de 60 s.
- Le CSV (environ 208 Mo) n'est pas dans le dépôt.

## Architecture

```mermaid
flowchart LR
  CSV[CSV brut dans HDFS] --> P1[01 : préparation]
  P1 --> PQ[Parquet clean et annotated]
  PQ --> K[02 : KPI et fenêtres]
  PQ --> A[étape 5 : analyse des pannes]
  K --> R[results]
  A --> R
  R --> D[Dashboard Streamlit]
```

Cluster Docker : 1 master Spark, 2 workers, JupyterLab, HDFS (1 NameNode, 2 DataNodes, réplication 2).

## Structure

- `notebooks/01_preparation.ipynb` : schéma, qualité, annotation des pannes, Parquet.
- `notebooks/02_kpi.ipynb` et `notebooks/sql/kpi_fenetres.sql` : KPI globaux, fenêtres, `explain()`.
- `notebooks/etape5_analyse_pannes/` : comparaisons, classement des variables, signes précurseurs, cycle.
- `output/results/` : résultats en Parquet.
- `dashboard/` : application Streamlit.

## Installation et traitement

Testé dans GitHub Codespaces. Depuis la racine du projet :

```bash
mkdir -p data output && chmod 777 output
wget -O data/m.zip "https://archive.ics.uci.edu/static/public/791/metropt+3+dataset.zip"
unzip -o data/m.zip -d data && mv "data/MetroPT3(AirCompressor).csv" data/MetroPT3.csv && rm data/m.zip

docker compose build spark-master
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

HDFS n'a pas de volume persistant : `docker compose down` efface son contenu.

## Tests

Les contrôles sont des `assert` dans les notebooks : ils s'exécutent avec le traitement, et la boucle s'arrête au premier échec.

## Dashboard

```bash
pip install -r dashboard/requirements.txt
streamlit run dashboard/app.py
```

Il lit uniquement `output/results/` : ni Spark ni Docker ne sont nécessaires.

## Plan d'exécution Spark (fenêtres de 15 minutes)

- Entrée : 4 partitions.
- `HashAggregate` (partiel) : chaque tâche agrège d'abord ses propres lignes.
- `Exchange hashpartitioning(fenêtre, failure_status, failure_id, 8)` : shuffle qui réunit les lignes d'un même groupe.
- `HashAggregate` (final) : calcule le résultat de chaque groupe.
- `AdaptiveSparkPlan` : l'AQE peut ajuster le plan pendant l'exécution.
- `spark.sql.shuffle.partitions = 8` : 2 tâches par cœur pour les 2 workers de 2 cœurs.
- Les avertissements `No Partition Defined for Window` signalent un `LAG` exécuté dans une seule partition, utilisé pour le raccord entre les jours.

## Résultats principaux

| Statut | Mesures | Part |
|---|---|---|
| Normal | 1 433 109 | 94,47 % |
| Failure | 29 971 | 1,98 % |
| Before_Failure | 28 668 | 1,89 % |
| After_Failure | 25 200 | 1,66 % |

- **Pendant les 4 pannes**, le compresseur est en charge entre 97 % et 100 % du temps, contre 14 % en période normale.
- `DV_pressure` est la variable la plus éloignée de la normale pour F1, F2 et F3 (environ 7 écarts-types). Pour F4, c'est la température d'huile (3,45).
- **Avant les pannes (24 h)**, aucun signe commun net : avec le seuil d'un écart-type (choix du projet), seule la température d'huile s'écarte dans plusieurs pannes, et dans des sens opposés (une hausse, une baisse).

## Limites

- 4 pannes d'un seul compresseur : aucune capacité prédictive ne peut être affirmée.
- « Normal » signifie seulement « hors des pannes documentées et de leurs fenêtres de 24 h ».
- Couverture réduite : environ 72 % avant F1 et F4, 9 % après F3.
- Les moyennes sur 24 h peuvent masquer des variations courtes.
- 1 512 619 lignes sont signalées pour des pressions négatives et conservées.
- Tous les nœuds sont des conteneurs sur une seule machine.
- Les bonus (variation entre fenêtres, corrélations, sensibilité 6 h / 12 h / 24 h) ne sont pas réalisés.
