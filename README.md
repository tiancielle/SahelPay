# SahelPay - Plateforme Big Data (Spark, Kafka, GraphX, GraphFrames)

Projet du module Ecosysteme Big Data 2 - EMSI, 5e annee IASD (groupe 3), 2026-2027.
Binome : Hiba NASRI et Malak SABIR.

Chaine : `producer.py -> Kafka -> Spark Structured Streaming -> MinIO (Bronze/Silver/Gold) -> GraphX / GraphFrames`

Console de demonstration : **SahelPay Ops** (http://localhost:8050). C'est un **bonus de demonstration, hors du perimetre du sujet** : elle n'est demandee par aucune partie et le pipeline Spark fonctionne sans elle (voir plus bas).

## Avancement

| Jalon | Contenu | Etat |
|---|---|---|
| 1 (29/11/2026) | Parties 1 a 3 : cluster, RDD, DataFrames/SQL | termine |
| 2 (20/12/2026) | Parties 4 a 6 : streaming, pipeline Bronze/Silver/Gold, graphes | termine |

## Versions

| Composant | Version |
|---|---|
| Spark | 3.5.3 (image `apache/spark:3.5.3-python3`, Java 11, Python 3.8, **Scala 2.12.18**) |
| PySpark (Jupyter) | 3.5.3 (celui de `/opt/spark/python`, identique au cluster) |
| Kafka | 3.7.0 (mode KRaft) ; connecteur `spark-sql-kafka-0-10_2.12:3.5.3` |
| Delta Lake | `delta-spark_2.12:3.2.0` |
| S3A | `hadoop-aws:3.3.4`, `aws-java-sdk-bundle:1.12.262` |
| GraphFrames | `graphframes:graphframes:0.8.3-spark3.5-s_2.12` (depot https://repos.spark-packages.org) |
| GraphX | inclus dans Spark 3.5.3 (Scala 2.12) |
| MinIO | fork `pgsty/minio:latest` (client `mcli` dans le conteneur `minio`) |

Compatibilite : le suffixe `spark3.5-s_2.12` de GraphFrames doit correspondre a la version de Spark (3.5) et de Scala (2.12) du cluster.
GraphFrames n'est pas sur Maven Central : `scripts/spark_session.py` ajoute le depot spark-packages (`spark.jars.repositories`) et charge le paquet avec `get_spark(..., extra_packages=[...])`. Le module Python `graphframes` est fourni dans le jar.

## Lancement

```bash
docker compose up -d --build     # premiere fois : quelques minutes
docker compose ps                # tous les services "running" (kafka-init peut etre "exited (0)")
```

| Service | URL |
|---|---|
| Spark Master UI | http://localhost:8080 |
| Spark UI du Driver (pendant un job) | http://localhost:4040 (onglet Structured Streaming : `/StreamingQuery/`) |
| JupyterLab | http://localhost:8888 |
| Console MinIO (minioadmin / minioadmin) | http://localhost:9001 |
| SahelPay Ops (console de demonstration) | http://localhost:8050 |

Le topic Kafka `transactions` (3 partitions) est cree automatiquement. Le bucket `lake` se cree dans la console MinIO.

## Procedure de depart (etape 0 de `CAPTURES.md`)

Avant une execution complete des Parties 4 a 6 : repartir d'un topic et d'un lac propres. **Une seule fois, producteur arrete et aucun notebook en cours.** Commandes PowerShell, dans l'ordre (si la creation repond « already exists », attendre 10 s, supprimer et recreer encore une fois) :

```powershell
# 1. Topic Kafka : suppression puis recreation (3 partitions)
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic transactions
Start-Sleep -Seconds 5
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic transactions --partitions 3 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic transactions

# 2. MinIO : sorties du streaming et TOUS les checkpoints (une erreur sur un dossier absent est sans gravite)
docker exec minio mcli rm --recursive --force local/lake/bronze/transactions_raw/
docker exec minio mcli rm --recursive --force local/lake/silver/transactions_clean/
docker exec minio mcli rm --recursive --force local/lake/gold/kpi_city_10min/
docker exec minio mcli rm --recursive --force local/lake/checkpoints/

# 3. Verifications : il ne doit rester que bronze/history, bronze/reference, silver/transactions_history (+ gold/graph_*)
docker exec minio mcli ls --recursive local/lake/ | Select-String -NotMatch "graph_"
curl.exe -s http://localhost:8080/json/ | Select-String activeapps
```

Ne pas toucher a `bronze/history/`, `bronze/reference/` ni `silver/transactions_history/` (Jalon 1 et Partie 6). Ne pas refaire cette etape entre la Partie 4 et la Partie 5.

## Donnees

```bash
# historique (Parties 2, 3 et 6), depuis le conteneur jupyter
docker exec jupyter python /workspace/scripts/producer.py --mode file --n 50000

# copie dans MinIO (le client mcli est dans le conteneur minio)
docker cp data/transactions_history.jsonl minio:/tmp/
docker exec minio mcli alias set local http://localhost:9000 minioadmin minioadmin
docker exec minio mcli cp /tmp/transactions_history.jsonl local/lake/bronze/history/
docker cp data/merchants.json minio:/tmp/
docker exec minio mcli cp /tmp/merchants.json local/lake/bronze/reference/
```

Flux temps reel (Parties 4 et 5) : le producteur est lance par les notebooks (`--mode kafka --rate 20 --bootstrap kafka:29092`).
En mode Kafka, chaque lancement prefixe ses identifiants (`TX-MMJJhhmm-00000001`) pour que `tx_id` reste unique d'un lancement a l'autre.

Scenarios injectes par le producteur (verifies en Partie 6) : appareil partage `D-SHARED01` (wallets `W-90001..W-90012`), cycle `W-91001 -> W-91002 -> W-91003 -> W-91001`, collecteur `W-92000` (sources `W-92001..W-92040`).

Partie 6, a savoir :
- le graphe est construit depuis le **Silver historique de la Partie 3** (`lake/silver/transactions_history/`, un seul lancement du producteur), pas depuis le Silver du streaming (plusieurs lancements, appareils tires au hasard a chaque lancement) ;
- les seuils de detection ont ete fixes **apres observation des donnees** et en connaissant les scenarios injectes : ils ne sont pas independants de la verite terrain, les taux de faux positifs mesures sont donc optimistes ;
- GraphX calcule `degrees`, `connectedComponents` et `pageRank` sur le **graphe des transferts** demande par le sujet (2 054 wallets, 4 480 aretes `TRANSFERS_TO`) ; degres et composantes sont aussi calcules sur le graphe complet, pour comparaison (seul le graphe complet relie les 12 wallets de l'appareil partage, qui ne se font aucun virement) ;
- la regle `chaine` (compte -> compte -> commercant, >= 2 000 MAD sur les deux aretes) ne trouve aucun cas : aucun scenario de ce type n'est injecte et les montants generes (log-normaux, mediane ~90 MAD) depassent rarement ce seuil sur les deux aretes a la fois.

## Ordre d'execution

**Une seule application Spark a la fois** (une session prend les 4 coeurs). Chaque notebook se termine par l'arret des requetes, du producteur puis `spark.stop()` : faire les captures Spark UI **avant** cette derniere cellule. Liste des captures : `CAPTURES.md`.

| Etape | Fichier | Partie | Contenu |
|---|---|---|---|
| 1 | `notebooks/partie1.ipynb` | 1 | SparkSession sur le cluster, MinIO, Kafka |
| 2 | `notebooks/partie2.ipynb` | 2 | RDD : totaux par ville, top 5, lineage, doublons |
| 3 | `notebooks/partie3.ipynb` | 3 | DataFrames, SQL, jointure, UDF, Parquet partitionne, `explain(True)` |
| 4 | `notebooks/partie4.ipynb` | 4 | Structured Streaming Kafka : console, Bronze JSON, `complete`, watermark |
| 5 | `notebooks/partie5.ipynb` | 5 | deduplication, jointure stream-static, Silver Parquet, fenetres, Gold Delta, test de reprise |
| 6 | `notebooks/partie6_preparation.ipynb` | 6 | sommets / aretes depuis le Silver, export `lake/gold/graph_model/` |
| 7 | `graphx/run_graphx.sh` (voir ci-dessous) | 6 | GraphX Scala : degres, composantes connexes, PageRank |
| 8 | `notebooks/partie6_graphframes.ipynb` | 6 | GraphFrames : motifs, anomalies, export, comparaison GraphX, visualisation |

Avant une execution complete : procedure de depart ci-dessus (etape 0 de `CAPTURES.md`). La Partie 5 relit tout le topic depuis le debut et dure au moins ~35 min.

## Console SahelPay Ops (bonus de demonstration, hors perimetre du sujet)

Cette console n'est demandee par aucune partie du sujet : c'est un ajout pour rendre la chaine visible pendant la soutenance. Elle ne remplace pas Spark (elle lit le topic et le lac, et publie dans le topic) et elle **ne conclut jamais a la fraude** : une regle produit une alerte « a examiner », et l'analyste peut mettre un dossier en revue ou le classer faux positif.

Service `app` du `docker-compose.yml` (image du conteneur jupyter, demarre avec les autres) : `app/server.py` (bibliotheque standard Python + `kafka-python` + `pyarrow`) sert l'application web `app/static/` (HTML, CSS, JavaScript sans framework). Connexion de demonstration pre-remplie.

| Page | Contenu |
|---|---|
| Tableau de bord | KPI des 10 dernieres minutes relus depuis le topic `transactions`, debit, statuts, villes, canaux, meilleurs commercants ; fenetres de la table Gold `kpi_city_10min` lues dans le journal Delta |
| Transactions | recherche, filtres ; fiche avec le cycle de vie, la partition et l'offset Kafka de chaque statut |
| Centre d'alertes | regles de la Partie 6 (memes seuils) sur les 15 dernieres minutes du flux + resultats batch de `gold/graph_analysis` ; cas a examiner ; actions mettre en revue / faux positif / rouvrir |
| Commercants | les 300 commercants, par categorie et par ville |
| Pipeline & Data lake | offsets par partition, workers et applications Spark (API du Master), fichiers des couches du lac |
| Simulation | demarrage / arret de `producer.py --mode kafka`, injection des 3 scenarios de fraude simules, terminal de paiement |

Regles de la plateforme simulee : un paiement > 5 000 MAD est refuse (INITIATED -> AUTHORIZED -> REJECTED) ; un wallet mis en revue par l'equipe conformite voit ses paiements suivants suspendus (INITIATED -> REJECTED) jusqu'a la levee de la revue. Ces evenements sont publies dans le topic.
Limites : les regles temps reel sont calculees en Python (pas par Spark), la liste des wallets en revue est gardee en memoire, et la console ecrit dans le meme topic que le pipeline : ne pas l'utiliser pendant une execution officielle de la Partie 5.

```bash
docker compose up -d app        # si le service n'est pas deja demarre
docker logs -f sahelpay-app     # journal du serveur
```

## Lancer le code Scala (GraphX)

```bash
docker exec jupyter bash /workspace/graphx/run_graphx.sh
```

`run_graphx.sh` lance `spark-shell` sur le cluster (`spark://spark-master:7077`) depuis le conteneur jupyter, avec les paquets S3A. `spark-shell` compile `graphx/SahelPayGraphX.scala` a la volee (Scala 2.12 de Spark 3.5.3, pas besoin de sbt), puis `graphx/run_graphx.scala` appelle `SahelPayGraphX.main` et quitte.
Entree : `lake/gold/graph_model/` ; sortie : `lake/gold/graphx_results/{degrees,components,pagerank,timings}` (`degrees` et `components` ont une colonne `perimetre` : `TRANSFERS_TO` ou `complet`).
Perimetre : le graphe des transferts (wallets + aretes `TRANSFERS_TO`), obtenu par `subgraph(epred, vpred)` ; sans `vpred`, les appareils et commercants resteraient dans le sous-graphe comme sommets isoles.

## Organisation du lac (MinIO, bucket `lake`)

```
bronze/history/                    historique JSON (Parties 2-3)
bronze/reference/merchants.json    referentiel commercants
bronze/transactions_raw/           JSON brut du streaming (Partie 4)
silver/transactions_history/       historique nettoye, Parquet par city (Partie 3)
silver/transactions_clean/         streaming nettoye, Parquet par city et event_date (Partie 5)
gold/kpi_city_10min/               KPI par ville et fenetre de 10 min, Delta (Partie 5)
gold/graph_model/                  sommets et aretes du graphe (Partie 6)
gold/graphx_results/               resultats GraphX (Partie 6)
gold/graph_analysis/               anomalies, Parquet partitionne par anomaly_type (Partie 6)
checkpoints/                       un checkpoint par requete streaming (dont rejet_sliding/ et sessions_device/
                                   pour les sinks memory de la Partie 5 : sans checkpoint, l'etat restait dans /tmp)
```

## Structure du depot

```
docker-compose.yml
jupyter/Dockerfile       image du Driver (PySpark + Jupyter)
scripts/                 producer.py, spark_session.py
notebooks/               un notebook par partie
graphx/                  programme Scala GraphX et son lanceur
app/                     console SahelPay Ops : server.py + static/ (index.html, style.css, app.js)
data/                    merchants.json, historique genere (ignore par git)
report/                  rapport, soutenance, captures/
CAPTURES.md              captures a faire, dans l'ordre
```

## Arret

```bash
docker compose stop      # garde les donnees
docker compose down -v   # supprime aussi les volumes (repart de zero)
```
