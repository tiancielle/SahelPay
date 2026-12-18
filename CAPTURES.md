# Captures à faire pour le Jalon 2

Toutes les images vont dans `report/captures/`, avec le nom indiqué. Les sorties en ligne de commande peuvent aussi être collées dans un `.txt` du même nom.

Règles :
- Une seule application Spark à la fois. Vérifier `activeapps` vide : `curl.exe -s http://localhost:8080/json/ | Select-String activeapps`.
- La Spark UI `http://localhost:4040` n'existe que tant que la session du notebook est ouverte : faire ces captures **avant** la cellule d'arrêt (`spark.stop()`).
- Ordre : **étape 0 → Partie 4 → Partie 5 → Partie 6**. La Partie 5 relit tout le topic depuis le début (`earliest`), donc aussi les messages de la Partie 4 : le topic doit être propre (étape 0).

Les fichiers `report/captures/*_test_*.txt` sont les sorties texte des tests faits avant ton exécution (13/12/2026). Ils servent de secours, pas de preuve de ton exécution.

---

## Étape 0 : repartir de zéro (avant la Partie 4)

Supprime les messages de test de Kafka et les sorties de test de MinIO. **À faire une seule fois, avec le producteur arrêté et aucun notebook en cours.** Commandes PowerShell, dans l'ordre (si la création répond « already exists », la suppression n'était pas finie : attendre 10 s, supprimer et recréer encore une fois) :

```powershell
# 1. Topic Kafka : suppression puis recréation (3 partitions)
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic transactions
Start-Sleep -Seconds 5
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic transactions --partitions 3 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic transactions

# 2. MinIO : sorties du streaming et TOUS les checkpoints (un message d'erreur sur un dossier absent est sans gravité)
docker exec minio mcli rm --recursive --force local/lake/bronze/transactions_raw/
docker exec minio mcli rm --recursive --force local/lake/silver/transactions_clean/
docker exec minio mcli rm --recursive --force local/lake/gold/kpi_city_10min/
docker exec minio mcli rm --recursive --force local/lake/checkpoints/

# 3. Vérifications : il ne doit rester que bronze/history, bronze/reference, silver/transactions_history (+ gold/graph_* de la Partie 6, réécrits ensuite)
docker exec minio mcli ls --recursive local/lake/ | Select-String -NotMatch "graph_"
curl.exe -s http://localhost:8080/json/ | Select-String activeapps
```

Ne pas toucher à `bronze/history/`, `bronze/reference/` ni `silver/transactions_history/` (Jalon 1 et Partie 6).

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

À lancer après la Partie 4. `RESET = True` repart de zéro pour Silver, Gold et leurs checkpoints. **Ne pas refaire l'étape 0 entre la Partie 4 et la Partie 5** : supprimer le topic ou les checkpoints pendant que des requêtes tournent les fait échouer (`offset was changed`, `No such file … checkpoints`).
**Durée minimale : ~35 min, ne pas raccourcir** (`ATTENTE_MIN = 25` : 25 min de producteur actif avant le test d'arrêt, puis l'arrêt (attente de 2 min dans le code, ~2 min 50 s mesurées avec les comptages faits pendant l'arrêt) et le rattrapage). En dessous, presque aucune fenêtre Gold de 10 min n'a le temps de se fermer (test final : 8 fenêtres fermées à 5 et 10 min, 28 à 25 min ; voir plus bas).

| # | Moment | Ce qu'on affiche | Commande / URL | Fichier |
|---|---|---|---|---|
| 5.1 | après « Aperçu du Silver » | jointure (P2M tous avec catégorie), 0 doublon, `amount_band` | JupyterLab | `partie5_silver_apercu.png` |
| 5.2 | après « Aperçu des fenêtres » | fenêtres sliding (taux de rejet) et session par appareil | JupyterLab | `partie5_fenetres_sliding_session.png` |
| 5.3 | après 8.1 | contenu de `checkpoints/silver_clean/offsets/N` + comptages avant | JupyterLab | `partie5_checkpoint_offsets.png` |
| 5.4 | pendant 8.2 (arrêt) | les fichiers du checkpoint | `docker exec minio mcli ls --recursive local/lake/checkpoints/silver_clean/` | `partie5_mcli_checkpoint.png` |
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

### Ce qu'il faut s'attendre à voir (test final du 14/12 et exécution officielle du 16/12)

Les nombres changent d'une exécution à l'autre (données aléatoires), mais l'ordre de grandeur et les contrôles restent les mêmes.

| Contrôle | Test final (14/12) | Exécution officielle (16/12, 10:49) |
|---|---|---|
| Fenêtres Gold fermées à 5 / 10 / 15 / 20 / 25 min | 8 / 8 / 18 / 18 / 28 | non relevé |
| Fenêtres dans le Gold à la fin | 28 (le rattrapage n'en ferme pas de nouvelle : il faut que le temps des événements avance de 10 min) | 30 (30 avant et après la reprise) |
| Versions `DESCRIBE HISTORY` | 54 (0 à 53, une par micro-batch ; l'affichage s'arrête à 50 lignes) ; 3 versions écrivent des lignes (v4 : 8, v25 : 10, v45 : 10) | 51 (0 à 50) ; v1, v21 et v40 écrivent 10 lignes chacune |
| Reprise | batch 52 démarre exactement aux offsets du checkpoint (`True`), 2 556 lignes lues | batch 47 démarre exactement aux offsets du checkpoint (`True`), 4 313 lignes lues ; 3 237 messages produits pendant l'arrêt |
| Bilan Kafka → Silver | 33 358 messages = 32 222 Silver + 636 doublons + 500 retards > 10 min (écartés par conception) + 0 perdu | 34 597 messages = 33 477 Silver + 654 doublons + 466 retards > 10 min + 0 perdu |
| Gold recalculé depuis le Silver | 1 fenêtre sur 28 diffère de +1 (expliqué ci-dessous) | 7 fenêtres sur 30 diffèrent (±1, sauf les fenêtres de 10:30 du démarrage : 59 contre 55) ; écart net de 5 événements sur 13 371 |

**Fenêtre Gold à +1 (prouvée sur ce run)** : Tanger [00:00, 00:10), Gold 4 / Silver 3. L'événement en plus est `TX-12140018-00000288` (AUTHORIZED, event_time 00:07:03, arrivé à 00:19:01, 12 min de retard). En Spark 3.5, un opérateur avec état filtre les retards avec le watermark du batch **précédent**. Le Gold l'a lu dans son batch 1, dont le watermark précédent était vide (1970) : il l'a gardé. Le Silver l'a lu dans son batch 2, avec un watermark précédent de 00:08:37 > 00:07:03 : il l'a écarté. Les deux requêtes ont leur propre checkpoint, donc des découpages en batchs et des watermarks différents. Sources : `report/captures/partie5_test_final_analyse_ecart.txt` (offsets et `batchWatermarkMs` lus dans les deux checkpoints). Les 2 fenêtres à +1 du test du 13/12 ne peuvent plus être vérifiées (données supprimées), mais le mécanisme attendu est le même.

**Exécution officielle (hypothèse non vérifiée)** : le même mécanisme est l'explication la plus probable des 7 fenêtres en écart, mais il n'a pas été vérifié événement par événement. Ce qui est établi : les fichiers `offsets/0` des deux checkpoints montrent que le premier batch du Gold, sans watermark, a lu 157 messages de plus que celui du Silver, et chaque requête juge ses retardataires avec le watermark du batch précédent **de sa requête**.

**Correctif du 16/12** : les fenêtres glissantes et les sessions (sinks `memory`) ont maintenant leur propre checkpoint dans MinIO (`checkpoints/rejet_sliding/`, `checkpoints/sessions_device/`, supprimés par `RESET`). Sans cela, Spark utilisait un checkpoint temporaire dans `/tmp`, local à chaque conteneur, et la requête plantait (`1.delta does not exist`) quand une tâche passait sur l'autre Worker.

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

---

## Console de démonstration SahelPay Ops (`app/`, http://localhost:8050)

À faire **après** les Parties 4 à 6 (la console publie dans le topic `transactions`). Les captures sont prises automatiquement avec Playwright (Edge), fenêtre de 1600 × 1000.

| Fichier | Ce qu'on voit |
|---|---|
| `app_connexion.png` | écran de connexion (compte fictif `hiba.nasri@sahelpay.ma`) |
| `app_tableau_de_bord.png` (refaite le 18/12) | KPI des 10 dernières minutes, débit du topic, statuts, villes, commerçants, alertes, fenêtres Gold |
| `app_transactions.png` | liste des transactions relues depuis Kafka (filtres, pagination) |
| `app_fiche_transaction.png` | fiche d'une transaction : cycle de vie avec partition et offset de chaque statut |
| `app_fraude.png` | centre d'alertes (ancien libellé « centre de fraude » sur la capture) : les 3 dossiers à examiner (appareil partagé, cycle, collecteur) avec règle, seuil et réseau |
| `app_fraude_bloque.png`, `app_fraude_dossiers.png` | après « Mettre en revue » sur `D-SHARED01` : wallets en revue et paiements suspendus (refaites le 18/12, version recadrée pour le rapport) |
| `app_fraude_graphe.png` | onglet « Analyse de graphe » : résultats batch de `gold/graph_analysis` (Partie 6) |
| `app_paiement_refuse.png` | terminal de paiement : paiement de `W-90003` (en revue) revenu de Kafka en REJECTED |
| `app_commercants.png` | 300 commerçants, par catégorie et par ville |
| `app_pipeline.png` | architecture, offsets Kafka par partition, cluster Spark, couches du lac |
| `app_simulation.png` | trafic automatique, injection des scénarios, terminal de paiement, journal |
