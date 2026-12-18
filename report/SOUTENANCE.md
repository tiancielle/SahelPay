# Soutenance SahelPay (10 minutes) : déroulé et questions probables

Binôme : Hiba NASRI et Malak SABIR, groupe 5 IASD 3.
Support : 11 slides (points clés, un schéma ou une capture par slide). Le sujet demande une démonstration du pipeline streaming et de l'analyse de graphes : chaque slide renvoie à un écran réel.

## Avant la soutenance (la veille ou 1 h avant)

La Partie 5 dure au moins 35 min : elle ne peut pas être exécutée pendant les 10 minutes. On l'exécute **avant**, et on montre ses sorties.

1. `docker compose up -d` puis `docker compose ps` : tout est « running », y compris `sahelpay-app`.
2. Procédure de départ (README, étape 0 de `CAPTURES.md`) : topic `transactions` recréé, MinIO et checkpoints nettoyés.
3. Exécuter dans l'ordre : `partie4.ipynb`, `partie5.ipynb`, `partie6_preparation.ipynb`, `docker exec jupyter bash /workspace/graphx/run_graphx.sh`, `partie6_graphframes.ipynb`. Enregistrer les notebooks avec leurs sorties.
4. Onglets ouverts : les slides, JupyterLab (notebooks 4, 5, 6 sur les bonnes cellules), Spark Master `http://localhost:8080`, SahelPay Ops `http://localhost:8050` (connecté).
   Ne pas utiliser la console pendant l'exécution officielle de la Partie 5 : elle publie dans le même topic.
5. Un terminal PowerShell dans le dossier du dépôt, commandes ci-dessous prêtes à copier.
6. Juste avant de passer : `curl.exe -s http://localhost:8080/json/ | Select-String activeapps` doit être vide.

Plan B si le direct échoue : notebooks déjà exécutés, captures de `report/captures/`, rapport PDF.

## Déroulé chronométré (10 minutes)

| Temps | Qui | Slide | À montrer | Points à dire |
|---|---|---|---|---|
| 0:00 – 0:15 | Hiba | 1 · Titre | | SahlPay, binôme, sujet |
| 0:15 – 1:00 | Hiba | 2 · Architecture | `docker compose ps`, puis `http://localhost:8080` (2 workers ALIVE, 4 cœurs) | producteur → Kafka (3 partitions) → Spark (2 workers) → MinIO Bronze / Silver / Gold → graphes ; un notebook à la fois |
| 1:00 – 1:45 | Malak | 3 · Structured Streaming | `partie4.ipynb` : sortie console (ou `docker logs --tail 40 jupyter`) | table infinie, micro-batch ; append / update / complete ; 19 évén./s reçus, jusqu'à 247 traités ; Bronze 7 874 lignes |
| 1:45 – 2:45 | Malak | 4 · Watermark | `partie4.ipynb`, section 8 (tableau COMPTE / IGNORE) | `TX-12140953-00002668`, 14,9 min de retard, compté. Deux causes ensemble : watermark du batch **précédent** (09:49:44) ; fenêtre fermée seulement quand sa **fin** (09:50) passe sous le watermark. 130 retards > 10 min, 13 rejets prédits, 3 réels |
| 2:45 – 3:30 | Hiba | 5 · Pipeline | `partie5.ipynb`, section 0 | déduplication (tx_id, status) avec watermark ; `dropDuplicatesWithinWatermark` car `dropDuplicates` n'évince l'état que si event_time est dans les clés ; jointure stream-static ; Silver Parquet ; 3 fenêtres |
| 3:30 – 4:15 | Hiba | 6 · Gold Delta | `partie5.ipynb`, section 9 (`DESCRIBE HISTORY`) ; `docker exec minio mcli ls --recursive local/lake/gold/kpi_city_10min/` | 30 fenêtres, 51 versions, un commit par batch ; 23 / 30 identiques au recalcul ; 1 écart **prouvé** (14/12), les 7 du 16/12 = **hypothèse non vérifiée** |
| 4:15 – 5:15 | Hiba | 7 · Reprise | `partie5.ipynb`, sections 8.1, 8.3 (`True`), 8.6 ; `docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list` | arrêt ~2 min 50 s (3 237 messages) ; batch 47 repart à l'offset du checkpoint ; 0 perdu, 0 doublon ; 3 ingrédients de l'exactly-once ; console : aucune garantie de reprise après panne ; aucun groupe Spark dans Kafka |
| 5:15 – 6:15 | Malak | 8 · GraphFrames | `partie6_graphframes.ipynb`, sections 5 à 7 | 5 181 sommets, 17 320 arêtes ; motifs `find` ; 3 scénarios retrouvés, 0 faux positif ; seuils fixés en connaissant les scénarios |
| 6:15 – 7:00 | Malak | 9 · GraphX | `report/captures/partie6_resultat_graphx.txt` (ou relancer `run_graphx.sh`, ~1 min) ; section 8 du notebook | graphe des transferts (2 054 wallets, 4 480 arêtes) : mêmes degrés, 43 composantes de mêmes tailles des deux côtés ; graphe complet gardé pour comparaison ; PageRank : 19 / 20 comptes normaux |
| 7:00 – 9:15 | Malak | 10 · SahelPay Ops (bonus) | `http://localhost:8050` : (1) Simulation → démarrer le trafic, tableau de bord ; (2) injecter « appareil partagé » ; (3) Centre d'alertes : cas à examiner, règle et seuil → « Mettre en revue » ; (4) terminal de paiement, payeur `W-90003` : INITIATED → REJECTED, motif « mis en revue » ; (5) fiche : partition et offset Kafka ; puis « Rouvrir le dossier » et arrêter le trafic | bonus hors périmètre du sujet ; lit le topic et le lac, ne remplace pas Spark ; jamais de conclusion automatique de fraude |
| 9:15 – 10:00 | Hiba | 11 · Bilan | | exactly-once = 3 ingrédients ; watermark = compromis ; graphes = cas à examiner ; limites ; questions |

## Questions probables et réponses courtes

1. **Qu'est-ce que l'exactly-once en Structured Streaming ?**
   Chaque message affecte le résultat une seule fois, même après une panne. Trois ingrédients : source rejouable (Kafka, relisible depuis un offset), checkpoint (offsets écrits avant le batch, commit après) et sink idempotent ou transactionnel (Delta : un commit atomique par batch, `queryId` + `epochId` ; Parquet : journal `_spark_metadata`).

2. **Et le sink console ?**
   Aucune garantie de reprise après panne : le sink console n'est pas tolérant aux pannes. Il n'a ni transaction ni identifiant de batch : un batch rejoué est réaffiché, et ce qui est affiché ne peut pas être annulé.

3. **Que contient un checkpoint ?**
   `offsets/N` : la plage d'offsets du batch N, écrite **avant** de le traiter (avec le watermark et la configuration) ; `commits/N` : écrit **après** succès ; `state/` : l'état des agrégations et de la déduplication ; `metadata` : l'id de la requête.

4. **Pourquoi `kafka-consumer-groups.sh` ne montre rien pour Spark ?**
   Spark 3.5 assigne lui-même les partitions et ne commite aucun offset dans Kafka : les offsets qui font foi sont dans le checkpoint. Un consommateur classique commite dans `__consumer_offsets` et `--describe` affiche `CURRENT-OFFSET` et `LAG`.

5. **Qu'est-ce que le watermark ?**
   La tolérance au retard : plus grand `event_time` vu − 10 min, recalculé à la fin de chaque batch. Il ferme les fenêtres, purge l'état et écarte les événements trop en retard.

6. **Un événement en retard de 15 min est-il perdu ?**
   Pas forcément. Deux règles agissent ensemble : Spark le juge avec le watermark du batch **précédent**, et sa fenêtre n'est fermée que quand sa **fin** passe sous ce watermark. Notre exemple (14,9 min) a été compté : watermark précédent 09:49:44, fin de fenêtre 09:50. Les sinks sans état (Bronze, console append) reçoivent tout.

7. **Pourquoi `dropDuplicatesWithinWatermark` et pas `dropDuplicates(["tx_id","status"])` comme dans la consigne ?**
   Avec `dropDuplicates`, Spark n'évince une clé de l'état que si la colonne du watermark (`event_time`) fait partie des clés. Avec (tx_id, status) seules, l'état grossirait sans fin ; ajouter event_time ne retirerait plus que les doublons au même instant exact. `dropDuplicatesWithinWatermark` garde les clés de la consigne et purge l'état.

8. **Tumbling, sliding, session ?**
   Tumbling : fenêtres fixes contiguës (10 min). Sliding : 10 min, nouvelle fenêtre toutes les 5 min, un événement est dans 2 fenêtres. Session : se ferme après 5 min sans activité de la clé (`device_id`).

9. **append, update, complete ?**
   append : lignes définitives (fenêtre fermée). update : lignes nouvelles ou modifiées du batch. complete : toute la table à chaque batch. Avec déduplication puis agrégation, Spark 3.5 n'accepte que append.

10. **Micro-batch ou continu ?**
    Micro-batch : latence de l'ordre de la seconde, toutes les opérations, exactly-once. Continu : ~1 ms mais at-least-once et pas d'agrégation. Il nous faut des agrégations : micro-batch.

11. **Comment avez-vous prouvé « sans perte ni doublon » ?**
    Relecture batch du topic jusqu'aux offsets du checkpoint : chaque message est dans le Silver, ou doublon retiré, ou écarté par le watermark. 34 597 = 33 477 + 654 + 466 + 0 perdu ; autant d'offsets distincts que de lignes.

12. **Combien de temps a duré l'arrêt ?**
    Environ 2 min 50 s : l'attente du notebook est de 2 min, plus les comptages faits pendant l'arrêt. 3 237 messages à ~19 par seconde le confirment.

13. **Pourquoi le Gold ne concorde-t-il pas exactement avec le Silver ?**
    Deux requêtes, deux checkpoints, deux suites de watermarks. Prouvé sur un cas (test du 14/12, Tanger : `TX-12140018-00000288` gardé par le premier batch du Gold, sans watermark, et écarté par le Silver). Pour les 7 fenêtres du 16/12, c'est une hypothèse non vérifiée. En production : Gold calculé à partir du Silver.

14. **Sur quel graphe avez-vous calculé degrees, connectedComponents et pageRank ?**
    Sur le graphe des transferts demandé par le sujet : 2 054 wallets, 4 480 arêtes `TRANSFERS_TO` (`subgraph(epred, vpred)`). 43 composantes : 1 971, 39 (collecteur et sources), 3 (cycle), 2 (deux comptes normaux) et 39 wallets isolés. Le graphe complet (4 composantes) est gardé pour comparaison : les 12 wallets de `D-SHARED01` n'y sont reliés que par `USES_DEVICE`.

15. **GraphX ou GraphFrames ?**
    GraphX : RDD, Scala, `VertexId` Long, Pregel. GraphFrames : DataFrames, Python, motifs `find`, Catalyst. Mêmes degrés et mêmes composantes sur le graphe des transferts. GraphFrames 0.8.3 pour Spark 3.5 / Scala 2.12, ajouté par `spark.jars.packages`.

16. **Un fort PageRank prouve-t-il une fraude ?**
    Non : 19 des 20 premiers comptes sont normaux. C'est un indicateur de structure pour prioriser un examen.

17. **Comment avez-vous choisi les seuils ?**
    Après observation des distributions et en connaissant les scénarios : les 0 faux positif sont optimistes. Sans seuil, le motif cycle donne 5 cycles fortuits sur 6. Il faudrait fixer les seuils sur une période et les tester sur une autre.

18. **Votre interface fait-elle partie du sujet ? Conclut-elle à la fraude ?**
    Non aux deux. C'est un bonus de démonstration : un serveur Python qui relit le topic et le lac, applique les règles de la Partie 6 sur 15 min et publie dans Kafka. Une alerte est un cas « à examiner » ; l'analyste peut mettre un dossier en revue (paiements suspendus) ou le classer faux positif.

19. **Limites du projet ?**
    Petite échelle (4 cœurs, ~20 évén./s) ; seuils non indépendants des scénarios ; petits fichiers Parquet ; Gold calculé à côté du Silver ; graphe construit sur l'historique, pas en continu.

Rappels du Jalon 1 :
- **Shuffle** : redistribution des données par clé (dépendance wide), coupe le job en stages ; `reduceByKey` pré-agrège localement.
- **Catalyst** : plan logique → plan optimisé (pushdown, pruning) → plan physique (BroadcastHashJoin sous 10 Mo). Une UDF Python est une boîte noire.
