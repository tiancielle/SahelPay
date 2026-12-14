# Captures à faire pour le Jalon 2

Toutes les images vont dans `report/captures/`, avec le nom indiqué. Les sorties en ligne de commande peuvent aussi être collées dans un `.txt` du même nom.

Règles :
- Une seule application Spark à la fois. Vérifier `activeapps` vide : `curl.exe -s http://localhost:8080/json/ | Select-String activeapps`.
- La Spark UI `http://localhost:4040` n'existe que tant que la session du notebook est ouverte : faire ces captures **avant** la cellule d'arrêt (`spark.stop()`).
- Enchaîner **Partie 4 puis Partie 5 sans attendre plus de 3 heures** : la Partie 5 relit les messages de la Partie 4, ce qui remplit tout de suite le Gold.

Les fichiers `report/captures/*_test_*.txt` sont les sorties texte des tests faits avant ton exécution (13/12/2026). Ils servent de secours, pas de preuve de ton exécution.

---

## Partie 4 : `notebooks/partie4.ipynb`

Exécuter les cellules une par une jusqu'à la section 9 incluse, **sans** la dernière cellule. La cellule de la section 8 peut durer jusqu'à ~10 min.

| # | Moment | Ce qu'on affiche | Commande / URL | Fichier |
|---|---|---|---|---|
| 4.1 | après la section 7, ~1 min plus tard | plusieurs `Batch: N` successifs (console `append` + tableau ville × statut `complete`) | PowerShell : `docker logs --tail 80 jupyter` | `partie4_console_batchs.png` |
| 4.2 | pendant que les requêtes tournent | onglet **Structured Streaming** : la liste des 5 requêtes | `http://localhost:4040/StreamingQuery/` | `partie4_sparkui_streaming.png` |
| 4.3 | idem | clic sur `watermark_10min` : graphiques de débit et de durée des batchs | idem, puis clic sur la requête | `partie4_sparkui_watermark.png` |
| 4.4 | après la cellule `lastProgress` | sortie : débit, `eventTime` (watermark), état | JupyterLab | `partie4_lastprogress.png` |
| 4.5 | après la section 8 | historique du watermark + tableau `IGNORE / COMPTE` des retardataires | JupyterLab | `partie4_retardataires_watermark.png` |
| 4.6 | après la section 9 | fichiers JSON du Bronze | `docker exec minio mcli ls --recursive local/lake/bronze/transactions_raw/` | `partie4_mcli_bronze.png` |
| 4.7 | idem | checkpoint du Bronze (`offsets/`, `commits/`) | `docker exec minio mcli ls --recursive local/lake/checkpoints/bronze_raw/` | `partie4_mcli_checkpoint.png` |
| 4.8 | idem | nombre de lignes Bronze par partition Kafka | JupyterLab (section 9) | `partie4_bronze_partitions.png` |

Ensuite : dernière cellule (arrêt), puis vérifier `activeapps` vide.

---

## Partie 5 : `notebooks/partie5.ipynb`

À lancer juste après la Partie 4. `RESET = True` repart de zéro pour Silver, Gold et leurs checkpoints. Durée : ~15 min.

| # | Moment | Ce qu'on affiche | Commande / URL | Fichier |
|---|---|---|---|---|
| 5.1 | après « Aperçu du Silver » | jointure (P2M tous avec catégorie), 0 doublon, `amount_band` | JupyterLab | `partie5_silver_apercu.png` |
| 5.2 | après « Aperçu des fenêtres » | fenêtres sliding (taux de rejet) et session (`D-SHARED01`) | JupyterLab | `partie5_fenetres_sliding_session.png` |
| 5.3 | après 8.1 | contenu de `checkpoints/silver_clean/offsets/N` + comptages avant | JupyterLab | `partie5_checkpoint_offsets.png` |
| 5.4 | pendant 8.2 (2 min d'arrêt) | les fichiers du checkpoint | `docker exec minio mcli ls --recursive local/lake/checkpoints/silver_clean/` | `partie5_mcli_checkpoint.png` |
| 5.5 | après 8.3 | `startOffset` du 1er batch = offsets du checkpoint (`True`) | JupyterLab | `partie5_reprise_offset.png` |
| 5.6 | pendant 8.4/8.5 (requêtes actives) | consumer groups : vide pour Spark | `docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list` puis `... --describe --all-groups` | `partie5_consumer_groups_spark.png` |
| 5.7 | idem | consommateur classique pour comparaison (`CURRENT-OFFSET`, `LAG`) | `docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic transactions --group sahelpay-demo-cli --from-beginning --max-messages 500 > $null` puis `docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group sahelpay-demo-cli` | `partie5_consumer_groups_classique.png` |
| 5.8 | après 8.5 (avant l'arrêt final) | onglet Structured Streaming → `silver_clean` : le trou pendant l'arrêt puis le gros batch de rattrapage | `http://localhost:4040/StreamingQuery/` | `partie5_sparkui_reprise.png` |
| 5.9 | après 8.6 | bilan : 0 perdu, 0 écrit deux fois | JupyterLab | `partie5_sans_perte_ni_doublon.png` |
| 5.10 | après 8.7 | tableau avant / après | JupyterLab | `partie5_avant_apres.png` |
| 5.11 | après la section 9 | `DESCRIBE HISTORY` du Gold (+ aperçu du Gold) | JupyterLab | `partie5_describe_history.png` |
| 5.12 | idem | arborescence Silver (city=…/event_date=…) | `docker exec minio mcli ls --recursive local/lake/silver/transactions_clean/` | `partie5_mcli_silver.png` |
| 5.13 | idem | Gold Delta (`_delta_log/`) | `docker exec minio mcli ls --recursive local/lake/gold/kpi_city_10min/` | `partie5_mcli_gold.png` |
| 5.14 | idem | lac complet (Bronze, Silver, Gold) : capture obligatoire | `docker exec minio mcli ls --recursive local/lake/ \| Select-String -NotMatch "_spark_metadata\|/state/\|part-0000[1-9]"` | `lake_mcli_ls_complet.png` |

Ensuite : dernière cellule (arrêt), puis vérifier `activeapps` vide.

---

## Partie 6 : préparation → GraphX → GraphFrames (dans cet ordre)

| # | Moment | Ce qu'on affiche | Commande / URL | Fichier |
|---|---|---|---|---|
| 6.1 | `partie6_preparation.ipynb`, après la section 4 | **modèle du graphe** : sommets par type, arêtes par relation, 0 arête orpheline | JupyterLab | `partie6_modele_graphe.png` |
| 6.2 | après la dernière cellule de la préparation | sommets et arêtes exportés | `docker exec minio mcli ls --recursive local/lake/gold/graph_model/` | `partie6_mcli_graph_model.png` |
| 6.3 | pendant `run_graphx.sh` (~1 min) | l'application GraphX sur le cluster | `http://localhost:8080` (Running Applications : `SahelPay-Partie6-GraphX`) | `partie6_graphx_cluster.png` |
| 6.4 | fin de `run_graphx.sh` | **résultat GraphX** : top in-degrés, composantes connexes, top PageRank, temps | PowerShell : `docker exec jupyter bash /workspace/graphx/run_graphx.sh` | `partie6_resultat_graphx.png` |
| 6.5 | `partie6_graphframes.ipynb`, après la section 2 | GraphFrame : comptes par type, triplets = arêtes | JupyterLab | `partie6_graphframe_controles.png` |
| 6.6 | après 5.1 et 5.2 | **motifs GraphFrames** : appareil partagé, cycles (avec les 5 cycles fortuits sans seuil) | JupyterLab | `partie6_motifs_find.png` |
| 6.7 | idem | onglet **SQL / DataFrame** : le plan d'un `find` (motif = jointures) | `http://localhost:4040/SQL/` | `partie6_sparkui_plan_motif.png` |
| 6.8 | après la section 6 | **liste des cas suspects** (règle, valeur, seuil) | JupyterLab | `partie6_anomalies.png` |
| 6.9 | après la section 7 | scénarios retrouvés et faux positifs | JupyterLab | `partie6_scenarios_faux_positifs.png` |
| 6.10 | après la section 8 | **comparaison des degrés** GraphX / GraphFrames, composantes, temps, PageRank | JupyterLab | `partie6_comparaison_graphx_graphframes.png` |
| 6.11 | après la section 6 | **exports Parquet** partitionnés par `anomaly_type` | `docker exec minio mcli ls --recursive local/lake/gold/graph_analysis/` | `partie6_mcli_graph_analysis.png` |
| 6.12 | après la section 9 | visualisation du sous-graphe suspect (image déjà enregistrée par le notebook) | fichier `report/captures/partie6_sous_graphes.png` | déjà créé |

Ensuite : dernière cellule (arrêt).
