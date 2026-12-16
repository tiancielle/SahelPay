# Soutenance SahelPay (10 minutes) : déroulé de la démo et questions probables

Binôme : Hiba NASRI et Malak SABIR, groupe 5 IASD 3.

## Avant la soutenance (la veille ou 1 h avant)

La Partie 5 dure au moins 35 min : elle ne peut pas être exécutée pendant les 10 minutes. On l'exécute **avant**, et on montre ses sorties.

1. `docker compose up -d` puis `docker compose ps` : tout est « running », y compris `sahelpay-app` (console SahelPay Ops).
2. Étape 0 de `CAPTURES.md` : topic `transactions` recréé, MinIO et checkpoints nettoyés.
3. Exécuter dans l'ordre : `partie4.ipynb`, `partie5.ipynb`, `partie6_preparation.ipynb`, `docker exec jupyter bash /workspace/graphx/run_graphx.sh`, `partie6_graphframes.ipynb`. Enregistrer les notebooks avec leurs sorties.
4. Garder dans des onglets : JupyterLab (notebooks 4, 5, 6 ouverts sur les bonnes cellules), Spark Master `http://localhost:8080`, SahelPay Ops `http://localhost:8050` (connecté, page Tableau de bord), la figure `report/captures/partie6_sous_graphes.png`, le rapport PDF.
   Ne pas utiliser la console pendant l'exécution officielle de la Partie 5 : ses paiements et scénarios sont publiés dans le même topic.
5. Préparer un terminal PowerShell dans le dossier du dépôt, les commandes ci-dessous prêtes à copier.
6. Juste avant de passer : `curl.exe -s http://localhost:8080/json/ | Select-String activeapps` doit être vide (aucune session ouverte), pour pouvoir lancer la démo en direct.

Plan B si le direct échoue (réseau, Docker) : montrer les notebooks déjà exécutés, les captures de `report/captures/` (dont `app_*.png` pour la console) et le rapport.

## Déroulé chronométré

| Temps | Qui | Ce qu'on montre | Commande / écran | Ce qu'on dit |
|---|---|---|---|---|
| 0:00 – 1:00 | Hiba | Architecture | Figure 1 du rapport, puis `docker compose ps` | « SahlPay : paiements mobiles. Chaîne producteur → Kafka → Spark Structured Streaming → lac MinIO Bronze/Silver/Gold → graphes. 7 conteneurs, Spark 3.5.3 en standalone, 2 workers × 2 cœurs. » |
| 1:00 – 1:30 | Hiba | Cluster | `http://localhost:8080` : 2 workers ALIVE, 4 cœurs | « Une application prend les 4 cœurs : un seul notebook à la fois. » |
| 1:30 – 3:00 | Malak | **Partie 4 en direct** | Ouvrir `partie4.ipynb`, exécuter sections 1 à 4 (producteur, session, `readStream`, console). Puis `docker logs --tail 40 jupyter` | « Le producteur envoie ~20 événements/s. Spark voit le topic comme une table infinie et traite un micro-batch toutes les 10 s : voici `Batch: 1`, `Batch: 2`… La sortie console n'apparaît pas dans la cellule mais dans les logs du conteneur. » |
| 3:00 – 3:45 | Malak | Watermark | Sortie déjà exécutée de la section 8 (tableau IGNORE / COMPTE et tableau des watermarks par batch) | « Watermark = plus grand event_time vu − 10 min. Une fenêtre est fermée quand sa fin ≤ watermark. Exemple mesuré : `TX-12140953-00002668`, 14,9 min de retard, fenêtre [09:40, 09:50), lu au batch 26 dont le watermark est 09:50:00. On le prédisait ignoré, mais Spark 3.5 juge un retardataire avec le watermark du batch précédent (09:49:44) : il a été compté. Spark n'a ignoré que 3 événements, au batch 27. » Puis **arrêter** la démo Partie 4 (dernière cellule). |
| 3:45 – 5:30 | Hiba | **Partie 5 : pipeline et reprise** | `partie5.ipynb` déjà exécuté : sections 8.1 (offsets/N), 8.3 (`startOffset` = checkpoint, `True`), 8.6 (bilan), 9 (`DESCRIBE HISTORY`). En direct : `docker exec minio mcli ls --recursive local/lake/silver/transactions_clean/ \| Select-Object -First 8` et `docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list` | « Déduplication `(tx_id, status)` avec watermark, jointure stream-static, Silver Parquet par ville et date, Gold Delta. On a arrêté les requêtes pendant 2 min, le producteur a continué : au redémarrage, Spark repart exactement de l'offset du checkpoint, 0 message perdu, 0 écrit deux fois. Chaque batch = une version Delta avec son epochId : c'est ce qui rend le sink idempotent. Et Kafka ne connaît aucun groupe : Spark ne commite pas ses offsets dans Kafka, la vérité est dans le checkpoint. » |
| 5:30 – 6:15 | Malak | **GraphX (Scala)** | Sortie enregistrée `report/captures/partie6_resultat_graphx.txt` (le relancer prend ~1 min : `docker exec jupyter bash /workspace/graphx/run_graphx.sh`) | « Le graphe : wallets, appareils, commerçants ; arêtes USES_DEVICE, PAYS, TRANSFERS_TO agrégées. GraphX exige des VertexId Long : on hache l'id métier. Degrés, composantes connexes, PageRank sur les virements. » |
| 6:15 – 7:30 | Malak | **GraphFrames** | `partie6_graphframes.ipynb` : motifs 5.1 / 5.2, liste des anomalies (section 6), section 7, figure des sous-graphes | « Motifs `find` : appareil partagé, cycle A→B→C→A, collecteur. Les 3 scénarios injectés sont retrouvés. Sans seuil, le motif cycle donne 6 cycles dont 5 fortuits : d'où un seuil de 3 virements par arête. Nos seuils ont été fixés après observation, les faux positifs mesurés sont donc optimistes. Mêmes degrés en GraphX et GraphFrames. PageRank : 19 comptes normaux sur le top 20, la centralité n'est pas une preuve. » |
| 7:30 – 9:30 | Hiba | **Simulation : SahelPay Ops** | `http://localhost:8050`. (1) Tableau de bord : trafic en direct relu depuis Kafka, Gold Delta. (2) Simulation → « Injecter » appareil partagé : le compteur du Centre de fraude passe au rouge. (3) Centre de fraude : dossier `D-SHARED01`, réseau, règle et seuil → « Bloquer 12 wallets ». (4) Simulation → terminal de paiement, payeur `W-90003` : la fiche passe INITIATED → REJECTED, motif « wallet bloqué ». (5) Clic sur le n° de transaction : partition et offset Kafka de chaque statut. (6) Pipeline : offsets par partition, cluster Spark, couches du lac. | « Le professeur a parlé de simulation : voici le back-office qu'utiliserait l'équipe fraude. Il ne remplace pas Spark : il relit le topic et le lac, et publie dans Kafka. Les règles sont celles de la Partie 6, avec les mêmes seuils, appliquées aux 15 dernières minutes du flux. Bloquer un dossier produit de vrais événements REJECTED dans le topic. » Puis « Rouvrir le dossier » pour revenir à l'état initial. |
| 9:30 – 10:00 | Hiba | Bilan | Conclusion du rapport | « Ce qui marche : pipeline exactly-once prouvé offset par offset, détection des 3 scénarios. Limites : petite échelle, seuils non indépendants, petits fichiers Parquet, Silver et Gold calculés par deux requêtes indépendantes. » |

## Fiche : 17 questions probables et réponses courtes

1. **Qu'est-ce que l'exactly-once en Structured Streaming ?**
   Chaque message de la source affecte le résultat une seule fois, même après une panne. Il faut trois ingrédients : une source rejouable (Kafka, relisible depuis un offset), un checkpoint (offsets écrits avant le batch, commit après) et un sink idempotent ou transactionnel (Delta : un commit atomique par batch, identifié par `queryId` + `epochId` ; Parquet : journal `_spark_metadata`).

2. **Pourquoi la console n'est-elle pas exactly-once ?**
   Elle n'a ni transaction ni identifiant de batch : un batch rejoué après une panne est réaffiché, et une sortie déjà affichée ne peut pas être annulée. Au mieux at-least-once.

3. **Que contient un checkpoint ?**
   `offsets/N` : la plage d'offsets Kafka du batch N, écrite **avant** de le traiter (avec le watermark et la configuration) ; `commits/N` : écrit **après** succès ; `state/` : l'état des agrégations et de la déduplication ; `metadata` : l'id de la requête. Un batch présent dans `offsets/` mais pas dans `commits/` est rejoué avec exactement les mêmes offsets.

4. **Pourquoi `kafka-consumer-groups.sh` ne montre rien pour Spark ?**
   Spark 3.5 assigne lui-même les partitions et lit les offsets avec un client d'administration : il n'entre dans aucun groupe et ne commite aucun offset dans Kafka. Les offsets qui font foi sont dans le checkpoint. Un consommateur classique, lui, commite dans `__consumer_offsets` et `--describe` affiche `CURRENT-OFFSET` et `LAG`.

5. **Qu'est-ce que le watermark ?**
   La tolérance au retard : watermark = plus grand `event_time` vu − 10 min, recalculé à la fin de chaque batch. Il permet à Spark de fermer les fenêtres (fin ≤ watermark), de purger l'état et d'écarter les événements trop en retard. Détail Spark 3.5 : un opérateur avec état compare un retardataire au watermark du batch **précédent** de sa requête.

6. **Un événement en retard de 15 min est-il perdu ?**
   Pas forcément. Avec des fenêtres de 10 min, il est compté si sa fenêtre est encore ouverte (fin > watermark), ignoré sinon. Un retard ≤ 10 min est toujours compté. Les sinks sans état (Bronze, console append) reçoivent tout.

7. **Tumbling, sliding, session ?**
   Tumbling : fenêtres fixes contiguës (10 min). Sliding : longueur 10 min, nouvelle fenêtre toutes les 5 min, un événement est dans 2 fenêtres. Session : se ferme après 5 min sans activité de la clé (ici `device_id`), durée variable.

8. **append, update, complete ?**
   append : seulement les lignes définitives (une fenêtre une fois fermée). update : les lignes nouvelles ou modifiées du batch. complete : toute la table résultat à chaque batch (agrégations seulement). Avec déduplication puis agrégation (deux opérateurs avec état), Spark 3.5 n'accepte que append.

9. **Micro-batch ou continu ?**
   Micro-batch : un lot toutes les N secondes, latence de l'ordre de la seconde, toutes les opérations, exactly-once. Continu : latence ~1 ms mais at-least-once et pas d'agrégation. On a besoin d'agrégations et d'exactly-once, donc micro-batch.

10. **Pourquoi Delta Lake pour le Gold ?**
    Écritures atomiques (journal `_delta_log`), historique des versions (`DESCRIBE HISTORY`, time travel), idempotence des batchs de streaming via `epochId`. Un dossier Parquet simple n'a pas de transactions.

11. **Comment avez-vous prouvé « sans perte ni doublon » ?**
    Relecture batch de tout le topic jusqu'aux offsets du checkpoint, puis on rend compte de chaque message : présent dans le Silver, ou doublon d'une clé déjà présente, ou écarté par le watermark (par conception), sinon perdu. Résultat : 0 perdu, et autant d'offsets distincts que de lignes (aucun écrit deux fois).

12. **GraphX ou GraphFrames ?**
    GraphX : RDD, Scala, `VertexId` Long, Pregel, pas d'optimiseur. GraphFrames : DataFrames, Python, ids quelconques, motifs `find`, optimisé par Catalyst. Mêmes degrés et mêmes composantes sur notre graphe. GraphFrames 0.8.3 pour Spark 3.5 / Scala 2.12, ajouté par `spark.jars.packages` depuis le dépôt spark-packages.

13. **Un fort PageRank prouve-t-il une fraude ?**
    Non. La centralité décrit une position dans le réseau (gros commerçant, compte très actif). Dans notre top 20 PageRank, un seul compte vient d'un scénario injecté (le collecteur). C'est un indicateur pour prioriser, pas une preuve.

14. **Comment avez-vous choisi les seuils, et quels faux positifs ?**
    Après observation des distributions de degrés et en connaissant les scénarios : ils ne sont pas indépendants, donc les faux positifs mesurés (0 avec seuils) sont optimistes. Sans seuil, le motif cycle donne 5 cycles fortuits sur 6. Il faudrait fixer les seuils sur une période et les tester sur une autre.

15. **Quelles sont les limites du projet ?**
    Petite échelle (4 cœurs, ~20 événements/s), donc mesures de temps indicatives ; seuils non indépendants des scénarios ; nombreux petits fichiers Parquet en streaming (à compacter) ; Silver et Gold calculés par deux requêtes indépendantes (légers écarts possibles sur les retardataires limites, il vaudrait mieux calculer le Gold à partir du Silver) ; graphe construit sur l'historique batch, pas en continu.

16. **Pourquoi le Gold ne concorde-t-il pas exactement avec le Silver ?** (exécution officielle : 7 fenêtres sur 30, écart net de 5 événements sur 13 371)
    Silver et Gold sont deux requêtes, chacune avec son checkpoint et ses micro-batchs. D'après les fichiers `offsets/0`, le premier batch du Gold, sans watermark, a lu 157 messages de plus que celui du Silver. Or Spark 3.5 juge un retardataire avec le watermark du batch précédent **de sa requête** : un événement en retard d'environ 10 min peut être gardé par l'une et écarté par l'autre. Les écarts sont tous sur des fenêtres qui contiennent de tels événements, surtout les fenêtres de 10:30 du démarrage (59 contre 55). En production, on calculerait le Gold à partir du Silver.

17. **Votre interface fait-elle les calculs avec Spark ?**
    Non. SahelPay Ops (service `app`, port 8050) est un serveur Python qui relit le topic avec `kafka-python` et lit le lac avec `pyarrow` (journal Delta pour le Gold, Parquet pour l'analyse de graphe). Elle applique les règles de la Partie 6 en Python sur les 15 dernières minutes, pour la démonstration. Les résultats officiels viennent des notebooks. Elle publie dans Kafka les paiements du terminal, les scénarios injectés et les refus des wallets bloqués ; la liste des wallets bloqués est gardée en mémoire.

Questions de rappel du Jalon 1 (si on nous interroge) :
- **Shuffle** : redistribution des données par clé entre executors (dépendance wide), coupe le job en stages ; `reduceByKey` pré-agrège localement, contrairement à `groupByKey`.
- **Catalyst** : optimiseur des DataFrames (plan logique → plan optimisé avec pushdown et pruning → plan physique, par exemple BroadcastHashJoin sous 10 Mo). Une UDF Python est une boîte noire pour lui.
