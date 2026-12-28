# Cahier des charges – Projet Big Data MetroPT-3


## 0. Consignes à l'agent

1. Lis tout ce document avant d'écrire du code.
2. Travaille **phase par phase** (section 14). À la fin de chaque phase, exécute le code, montre les sorties réelles, puis attends ma validation.
3. N'invente **aucun résultat, chiffre ou interprétation**. Tout chiffre du README doit provenir d'une exécution.
4. Si les données contredisent ce document (noms de colonnes, format, fréquence), signale-le et propose une correction avant de continuer.
5. Écris un code **simple, lisible et commenté en français**. Deux étudiants doivent pouvoir expliquer chaque choix à l'oral.
6. N'ajoute aucune technologie non demandée : pas de Kafka, Airflow, base de données, streaming, MLlib ou Deep Learning.
7. Respecte la répartition entre Personne 1 et Personne 2 (section 14).

---

## 1. Contexte et question métier

Sujet : **Analyse Big Data des données de capteurs pour caractériser les pannes d'un compresseur de métro avec Apache Spark.**

Question métier **unique** :

> Comment l'analyse temporelle des données des capteurs permet-elle de caractériser les pannes d'un compresseur de métro et de repérer d'éventuels signes précurseurs ?

Remarques de l'enseignant (exigences prioritaires) :

- Le dataset MetroPT-3 est validé.
- Exploiter les **périodes de panne documentées**.
- Analyser l'évolution des variables **avant et pendant** ces événements.
- Approfondir les KPI avec des **fenêtres temporelles Spark**.

Le projet est un traitement **batch reproductible** sur données historiques. Ce n'est pas un système de prédiction ni de surveillance en temps réel.

---

## 2. Exigences du guide (toutes obligatoires)

| ID | Exigence | Preuve attendue |
|---|---|---|
| G1 | Chargement avec Spark dans un DataFrame, schéma présenté, types justifiés | `src/preparation.py`, README |
| G2 | Traitement des valeurs manquantes, doublons et valeurs invalides | Rapport qualité |
| G3 | Données préparées enregistrées en Parquet | `data/processed/` |
| G4 | Indicateurs calculés avec **Spark SQL** | Fichiers `sql/*.sql` |
| G5 | Résultats enregistrés dans un format réutilisable | `data/results/` |
| G6 | `explain()` sur une agrégation, rôle du partitionnement, identification de l'`Exchange` | Sortie terminal et explication dans le README |
| G7 | Vérification sur quelques lignes calculables à la main | `tests/` |
| G8 | Dashboard Streamlit lisant les résultats exportés, avec au moins un graphique interprété | `dashboard/app.py` |
| G9 | README : source, dépendances, commandes de traitement et de dashboard | `README.md` |

**Règle sur Spark SQL :** tous les KPI sont écrits en SQL dans des fichiers `.sql`, exécutés avec `spark.sql(...)` sur des vues temporaires. L'API DataFrame est réservée au chargement, au nettoyage et à l'écriture.

---

## 3. Données

- **Nom :** MetroPT-3 Dataset (compresseur d'air d'un métro en exploitation).
- **Source :** UCI Machine Learning Repository, https://archive.ics.uci.edu/dataset/791/metropt+3+dataset
- **DOI :** 10.24432/C5VW3R. **Licence :** CC BY 4.0.
- **Fichier :** `MetroPT3(AirCompressor).csv`, environ 208 Mo, à placer dans `data/raw/`.
- **Volume annoncé :** 1 516 948 lignes. **Période :** février à août 2020.
- **Fréquence :** la documentation indique 1 Hz, mais le volume suggère environ une mesure toutes les 10 s. **Mesurer** la fréquence réelle et la documenter.

### 3.1 Schéma attendu (à vérifier sur l'en-tête réel)

La première colonne du CSV est un index, probablement sans nom : la renommer `record_index`.

| Colonne | Type à la lecture | Type après préparation | Signification |
|---|---|---|---|
| record_index | Long | Long | Index |
| timestamp | String | Timestamp | Date et heure |
| TP2 | Double | Double | Pression au compresseur (bar) |
| TP3 | Double | Double | Pression au panneau pneumatique (bar) |
| H1 | Double | Double | Pression liée au séparateur cyclonique (bar) |
| DV_pressure | Double | Double | Chute de pression à la décharge des sécheurs (bar) |
| Reservoirs | Double | Double | Pression des réservoirs (bar) |
| Oil_temperature | Double | Double | Température d'huile (°C) |
| Motor_current | Double | Double | Courant moteur (A) |
| COMP | Double | Integer | Vanne d'admission ; actif quand il n'y a **pas** d'admission d'air |
| DV_eletric | Double | Integer | Vanne de sortie ; actif quand le compresseur est **en charge** |
| Towers | Double | Integer | Tour de séchage utilisée |
| MPG | Double | Integer | Commande de démarrage en charge |
| LPS | Double | Integer | Basse pression (< 7 bar) |
| Pressure_switch | Double | Integer | Décharge dans les tours de séchage |
| Oil_level | Double | Integer | Niveau d'huile sous la valeur attendue |
| Caudal_impulses | Double | Integer | Impulsions du débitmètre |

- Utiliser un `StructType` explicite, sans `inferSchema`.
- Les signaux numériques sont lus en `Double` (le CSV peut contenir `1.0`), validés dans {0, 1}, puis convertis en `Integer`.
- Conserver les noms d'origine, y compris `DV_eletric`.
- Vérifier sur les données le sens réel des signaux numériques. Si un comportement contredit la description (par exemple `Oil_level` presque toujours actif), le signaler sans l'interpréter comme une panne.

---

## 4. Référentiel des pannes

Créer `data/reference/pannes.csv` :

```csv
failure_id,start_time,end_time_documented,failure_type,severity
F1,2020-04-18 00:00:00,2020-04-18 23:59:00,Air Leak,High stress
F2,2020-05-29 23:30:00,2020-05-30 06:00:00,Air Leak,High stress
F3,2020-06-05 10:00:00,2020-06-07 14:30:00,Air Leak,High stress
F4,2020-07-15 14:30:00,2020-07-15 19:00:00,Air Leak,High stress
```

### Règles d'annotation

Les heures sont données à la minute. Poser `end_exclusive = end_time_documented + 1 minute`.

| failure_status | Intervalle |
|---|---|
| Before_Failure | [start − 24 h, start[ |
| Failure | [start, end_exclusive[ |
| After_Failure | [end_exclusive, end_exclusive + 24 h[ |
| Normal | Toutes les autres mesures (`failure_id` = NULL) |

- Priorité en cas de chevauchement : Failure > Before > After > Normal.
- La durée de la fenêtre avant/après (24 h) est un paramètre de configuration.
- Faire une jointure avec la petite table de référence en `broadcast`.
- Le nombre de lignes doit être identique avant et après l'annotation.
- « Normal » signifie seulement « hors des pannes documentées ».

---

## 5. Préparation et qualité

### 5.1 Fuseau horaire

Définir `spark.sql.session.timeZone = UTC`. Les horodatages sont traités comme des heures « telles qu'enregistrées », sans conversion locale. C'est indispensable car le Maroc a changé de décalage horaire pendant le Ramadan 2020.

### 5.2 Contrôles et actions

| Contrôle | Action |
|---|---|
| Timestamp nul ou illisible | Rejeter et compter |
| Valeur manquante dans un capteur | Compter par colonne ; conserver en NULL, sans imputation |
| Ligne en double (hors record_index) | Supprimer et compter |
| Même timestamp, valeurs différentes | Garder le plus petit record_index, compter et signaler |
| Signal numérique hors {0, 1} | Rejeter et compter |
| NaN ou infini | Remplacer par NULL et compter |
| Valeur physiquement suspecte | **Signaler sans supprimer** |
| Trou temporel | Mesurer l'écart avec la mesure précédente (`LAG`) |

Ne jamais supprimer des valeurs extrêmes par une règle statistique (IQR, z-score) : elles peuvent être le signal de la panne. De petites pressions négatives sont à documenter, pas à supprimer.

Les lignes rejetées sont comptées par motif. Produire `data/results/quality_report` (contrôle, nombre, action).

### 5.3 Fréquence et trous

Produire la distribution des écarts entre timestamps (min, médiane, p95, max), le nombre d'écarts supérieurs à 60 s (seuil configurable) et la couverture par jour. Vérifier la couverture des quatre pannes et de leurs fenêtres de 24 h.

### 5.4 Parquet

- `data/processed/clean/` : données nettoyées.
- `data/processed/annotated/` : données annotées, partitionnées par `month` (pas par jour ni par seconde).
- Écriture en mode `overwrite` pour que le traitement soit rejouable.

---

## 6. KPI à calculer en Spark SQL

### 6.1 KPI généraux → `kpi_global`

Nombre de mesures, date de début et de fin, nombre de pannes, durée totale des pannes, répartition des mesures par statut, taux de mesures en panne (%).

### 6.2 Fenêtres temporelles

- `kpi_15min` : `window(timestamp, '15 minutes')`.
- `kpi_sliding` : `window(timestamp, '15 minutes', '5 minutes')`.

Grouper par **(fenêtre, failure_status, failure_id)** pour qu'une fenêtre à cheval sur une limite ne mélange pas deux phases.

Colonnes : `window_start`, `window_end`, `failure_status`, `failure_id`, `n_mesures`, `coverage_pct`, puis :

| Variable | Agrégats |
|---|---|
| TP2, TP3, DV_pressure | moyenne, min, max |
| H1 | moyenne, écart-type |
| Reservoirs | moyenne, min, max, écart-type |
| Oil_temperature | moyenne, max |
| Motor_current | moyenne, max, écart-type |
| Signaux numériques | % de mesures à 1 |
| LPS, Pressure_switch, Oil_level | nombre d'activations |
| MPG, Towers, Caudal_impulses | nombre de changements d'état |

`coverage_pct` = mesures présentes / mesures attendues d'après la fréquence observée. Sous 80 %, marquer la fenêtre comme incomplète.

Ne jamais additionner des comptages issus des fenêtres glissantes, car elles se chevauchent.

### 6.3 Activations et changements d'état

- Une activation est une transition **0 → 1**, détectée avec `LAG` sur les données triées par timestamp.
- La première mesure et la mesure qui suit un trou de plus de 60 s ne comptent pas comme transition.
- Calculer `LAG` sur la série complète **avant** le découpage en fenêtres ou en phases.
- Éviter de ramener tout le volume dans une seule partition : partitionner par jour en traitant correctement le passage à minuit, ou documenter la solution retenue.

### 6.4 Comparaison avant / pendant / après → `kpi_phases`

Pour chaque panne et chaque phase, calculer **directement à partir des mesures** (pas en faisant la moyenne des moyennes de fenêtres) : moyenne, min, max et écart-type des 7 variables analogiques, % actif des signaux numériques, activations de LPS et Oil_level (total **et par heure**, car les phases n'ont pas la même durée), nombre de mesures et couverture.

Ajouter une ligne de référence `Normal`.

### 6.5 Classement des variables → `kpi_ecarts`

Format long : `failure_id, phase, variable, valeur_phase, valeur_normale, ecart_type_normal, ecart_absolu, ecart_relatif_pct, ecart_standardise`.

- `ecart_standardise = (moyenne_phase − moyenne_normale) / écart_type_normal`. Il permet de comparer des variables d'unités différentes.
- Protéger les divisions par zéro (`NULLIF` ou `try_divide`) et renvoyer NULL.
- Ne pas calculer d'écart relatif quand la référence est proche de zéro.

### 6.6 Signes précurseurs → `kpi_precursors`

- Agréger par **heure relative au début de panne** (H−24 à H−1, puis H0 et suivantes).
- Comparer chaque heure à la référence Normal.
- Conclure prudemment : un signe n'est « commun » que s'il apparaît sur plusieurs pannes. Avec 4 événements d'un seul compresseur, aucune capacité prédictive ne peut être affirmée.

### 6.7 Cycle de fonctionnement

Les moyennes dépendent de la part de temps passée en charge. Calculer le **taux de charge** (% de `DV_eletric` = 1), puis comparer le courant et les pressions séparément en charge et hors charge.

### 6.8 Bonus

- Variation (%) entre fenêtres fixes consécutives, uniquement si les fenêtres sont contiguës.
- Matrice de corrélation des 7 variables analogiques, Normal contre Failure.
- Sensibilité : comparer des fenêtres de 6 h, 12 h et 24 h avant panne.

---

## 7. Exécution distribuée

Configuration pour une machine de 8 Go :

```python
spark = (SparkSession.builder
    .appName("MetroPT3_BigData")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate())
```

- Appliquer `explain("formatted")` à l'agrégation par fenêtres de 15 minutes et l'afficher dans le terminal.
- Rédiger une explication courte : partitions d'entrée, agrégation partielle, `Exchange hashpartitioning` (shuffle), agrégation finale, rôle de l'AQE.
- Afficher le nombre de partitions à l'entrée et justifier `shuffle.partitions = 8`.
- Relever le temps d'exécution de chaque étape.
- Interdit : `toPandas()` ou `collect()` sur les données complètes.

---

## 8. Validation

Créer dans `tests/test_pipeline.py` un petit DataFrame avec ces valeurs :

| timestamp | TP2 | LPS |
|---|---|---|
| 2020-04-17 23:59:40 | 1 | 0 |
| 2020-04-17 23:59:50 | 2 | 1 |
| 2020-04-18 00:00:00 | 3 | 0 |
| 2020-04-18 00:00:10 | 4 | 1 |
| 2020-04-18 00:00:20 | 5 | 1 |
| 2020-04-18 00:00:30 | 6 | 0 |

Résultats attendus, calculés à la main :

| Contrôle | Attendu |
|---|---|
| Before_Failure : n, moyenne, min, max de TP2 | 2 ; 1,5 ; 1 ; 2 |
| Failure : n, moyenne, min, max de TP2 | 4 ; 4,5 ; 3 ; 6 |
| Failure : écart-type échantillon de TP2 | ≈ 1,2910 |
| Activations LPS (Before / Failure) | 1 / 1 |
| % LPS actif (Before / Failure) | 50 % / 50 % |
| Fenêtre fixe [23:45, 00:00[ : moyenne TP2 | 1,5 |
| Fenêtre fixe [00:00, 00:15[ : moyenne TP2 | 4,5 |
| Fenêtre glissante [23:50, 00:05[, toutes phases confondues | n = 6, moyenne 3,5 |

La dernière ligne teste la fonction `window` seule, sans groupement par phase.

Ajouter des tests de bornes : `2020-04-18 23:59:59` est Failure ; `2020-04-19 00:00:00` est After_Failure.

Sur les données complètes, vérifier aussi que :
- la somme des mesures par statut égale le total nettoyé ;
- la somme des `n_mesures` des fenêtres fixes égale le total ;
- la moyenne d'une variable pour une panne, recalculée avec l'API DataFrame, égale le résultat SQL.

---

## 9. Exécution sur échantillon puis complet

Les deux scripts acceptent les deux modes :

```bash
python src/preparation.py --sample   # du 2020-05-28 au 2020-06-01 exclu (contient F2)
python src/preparation.py --full
python src/kpi.py --sample
python src/kpi.py --full
```

- L'échantillon est une plage de dates, pas un tirage aléatoire.
- Les sorties de l'échantillon vont dans un dossier séparé (`data/sample_output/`) pour ne pas écraser les résultats complets.
- En mode échantillon, la référence Normal est absente ou très réduite : l'afficher clairement et ne pas planter.

---

## 10. Dashboard Streamlit

Le dashboard lit **uniquement** `data/results/` avec pandas. Il ne lance pas Spark et ne lit jamais le CSV brut. Graphiques avec Plotly. Interface en français.

| Page | Contenu |
|---|---|
| Vue générale | Mesures, période, pannes, durée, répartition par statut, qualité |
| Analyse des pannes | Choix d'une panne, avant/pendant/après, évolution avec zones de panne colorées, classement des écarts |
| Surveillance des capteurs | Choix de la variable, de la période, du type de fenêtre |
| Comparaison des pannes | Les 4 pannes superposées en heures relatives |

- Indiquer les unités et signaler les fenêtres incomplètes.
- Ne pas relier les points à travers un trou de données.
- Sous chaque graphique, une courte aide à la lecture. Les conclusions chiffrées doivent venir des données, pas d'un texte écrit à l'avance.
- Utiliser `st.cache_data`. Afficher un message clair si les résultats manquent.

---

## 11. Structure du projet

Le dossier `projet-bigdata` est une **copie** de `mon-cluster`, sans les fichiers des anciens TP.

```
projet-bigdata/
├── compose.yaml, Dockerfile, requirements-jupyter.txt          # cluster
├── data/
│   └── metropt/MetroPT3.csv     
├── output/results/              # Parquet agrégés lus par le dashboard
├── notebooks/
│   ├── 01_preparation.ipynb     # PySpark
│   ├── 02_kpi.ipynb             # exécute les requêtes, explain()
│   └── sql/{kpi_fenetres.sql, kpi_pannes.sql}
├── dashboard/app.py
├── requirements.txt             # dashboard
└── README.md
```

- Les notebooks lisent les fichiers `sql/*.sql` et les exécutent avec `spark.sql(...)`, une requête à la fois. Il n'y a pas de copie ailleurs.
- Avant de supprimer un fichier du cluster, vérifier dans `compose.yaml` qu'il n'est pas utilisé.

---

## 12. Environnement technique : cluster multi-nœuds (exigence du professeur)

- Cluster Docker des TP 4 et 5 (`mon-cluster`) : Spark Standalone (1 master, 2 workers), HDFS et JupyterLab. Ne pas modifier le `docker-compose` sans accord.
- Démarrage : `docker compose stop resourcemanager nodemanager-1 nodemanager-2`, puis `docker compose --profile hdfs up -d`.
- Session : `.master("spark://spark-master:7077")`, `.config("spark.executor.memory", "512m")`, fuseau `UTC`, `shuffle.partitions = 8`. Cela remplace `local[2]` de la section 7.
- Données dans `hdfs://namenode:8020/user/etudiant/metropt/` (`MetroPT3.csv`, `clean`, `annotated`, `results`). La taille de bloc est réglée à 128 Mo dans `compose.yaml`, qui contient aussi la configuration HDFS.
- La table des pannes est créée dans le notebook avec `spark.createDataFrame`.
- Code dans `01_preparation.ipynb` et `02_kpi.ipynb`, avec `MODE = "sample"` ou `"full"` et des tests `assert`. Requêtes dans `notebooks/sql/`. Cela remplace les scripts `src/*.py`, `--sample/--full` et `pytest`.
- Spark 4.1.3 (image du cluster). Les résultats agrégés sont écrits en Parquet dans HDFS (`results/<nom_du_kpi>`), puis copiés avec `hdfs dfs -get` dans `output/results/` (vider ce dossier avant de recopier). Le dashboard Streamlit, sous Windows, les lit avec `pandas.read_parquet` (pandas et pyarrow dans `requirements.txt`). Cela remplace tout export CSV ou `data/results/` cité ailleurs.
- Chemins dans les conteneurs : notebooks `/opt/kit/notebooks`, CSV `/data/metropt/` (NameNode).
- Copie des Parquet vers Windows : `hdfs dfs -get` depuis le NameNode vers `/output/parquet/`.
- HDFS n'a pas de volume persistant : `docker compose down` efface son contenu.
- Preuves de distribution à montrer : 2 workers ALIVE (port 8080), tâches réparties sur les executors (port 4040), blocs sur les DataNodes (`hdfs fsck`), `Exchange` dans `explain()`.
- Limite à déclarer dans le README : tous les nœuds sont des conteneurs sur une seule machine physique.

---

## 13. Documentation

Un seul document : `README.md` (source et licence des données, limites, schéma, installation, commandes de traitement, de test et du dashboard, explication courte du plan Spark).

L'agent ne rédige ni rapport ni scénario de démonstration.

---

## 14. Répartition et phases

Demander d'abord qui travaille (Personne 1 ou Personne 2) et ne réaliser que sa partie. Une phase à la fois.

| Phase | Qui | Travail | Terminée quand |
|---|---|---|---|
| 0 | Personne 1 | Test d'écriture Parquet sur le cluster | 1 516 948 lignes relues (ou écart expliqué) |
| 1 | Personne 1 | Lecture avec schéma, exploration | Colonnes, lignes et fréquence affichées |
| 2 | Personne 1 | Nettoyage et Parquet | Comptes cohérents |
| 3 | Personne 1 | Annotation des pannes | Tests de bornes réussis |
| 4 | Personne 1 | KPI globaux, fenêtres, `explain()` | Tests à la main réussis |
| 5 | Personne 2 | Comparaisons et classement des capteurs | Résultats exportés |
| 6 | Personne 2 | Dashboard | Pages principales fonctionnelles |
| 7 | Personnes 1 et 2 | README et relance complète | Rejouable en suivant le README |

La Personne 1 transmet à la Personne 2 le dossier complet avec le code qui tourne. La Personne 2 le relance sur sa machine avant de continuer. Les deux doivent pouvoir expliquer tout le projet.
