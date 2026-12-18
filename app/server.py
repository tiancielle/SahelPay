"""SahelPay Ops - back-office de la plateforme de paiement (interface de simulation du projet).

Serveur HTTP (bibliotheque standard + kafka-python + pyarrow) :
  - sert l'application web (app/static) ;
  - lit le topic Kafka "transactions" en continu : flux en direct, fiches transaction, KPI,
    regles de detection de la Partie 6 appliquees aux 15 dernieres minutes ;
  - publie dans Kafka les paiements saisis dans le terminal de paiement et les fraudes injectees ;
  - lance / arrete le producteur (scripts/producer.py) pour le trafic automatique ;
  - gere les dossiers d'alerte : un wallet mis en revue voit ses paiements suivants suspendus
    (aucune conclusion automatique de fraude : la decision revient a l'equipe conformite) ;
  - lit dans MinIO la couche Gold (Delta kpi_city_10min), l'analyse de graphe et l'etat du lac.

Lancement : service "app" du docker-compose -> http://localhost:8050
"""
import json, os, random, signal, subprocess, sys, threading, time
from collections import OrderedDict, defaultdict, deque
from datetime import datetime, timezone
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from urllib.parse import urlparse, parse_qs
from urllib.request import urlopen

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pyarrow.dataset as ds

ROOT = os.path.dirname(os.path.abspath(__file__))
WORKSPACE = os.path.dirname(ROOT)
sys.path.insert(0, os.path.join(WORKSPACE, "scripts"))
import producer as P  # identifiants des scenarios de fraude (les memes que la Partie 6)

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC = "transactions"
SPARK_MASTER = os.environ.get("SPARK_MASTER_UI", "http://spark-master:8080/json/")
S3 = pafs.S3FileSystem(endpoint_override=os.environ.get("MINIO_ENDPOINT", "minio:9000"), scheme="http",
                       access_key="minioadmin", secret_key="minioadmin")
GOLD, GRAPH = "lake/gold/kpi_city_10min", "lake/gold/graph_analysis"
FENETRE_S = 15 * 60
MAX_TX = 30000

# Seuils identiques a la Partie 6 (partie6_graphframes.ipynb, section 4)
SEUIL_APPAREIL, SEUIL_CYCLE, SEUIL_COLL_EMETTEURS, SEUIL_COLL_MOYENNE = 3, 3, 20, 100.0

MERCHANTS = [json.loads(l) for l in open(os.path.join(WORKSPACE, "data", "merchants.json"), encoding="utf-8") if l.strip()]
MERCHANT_BY_ID = {m["merchant_id"]: m for m in MERCHANTS}

lock = threading.Lock()
recents = deque(maxlen=500)              # derniers evenements recus
fenetre = deque()                        # (arrivee_s, evenement) sur FENETRE_S
txs = OrderedDict()                      # tx_id -> fiche (une ligne par transaction, tous statuts)
total_recus = [0]
debut = time.time()
etat = {"kafka": False, "producteur": None, "taux": 0, "lancement": None}
bloques = {}                             # wallet -> {"depuis", "motif"}
dossiers = {}                            # "type|entite" -> {"statut", "maj", "par"}
journal = deque(maxlen=60)               # actions de l'equipe (simulation, dossiers, paiements)
compteur = [0]
_producer = None


def kafka_producer():
    global _producer
    if _producer is None:
        _producer = KafkaProducer(bootstrap_servers=BOOTSTRAP, key_serializer=lambda k: k.encode(),
                                  value_serializer=lambda v: json.dumps(v).encode(), linger_ms=5)
    return _producer


def iso_now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def tracer(texte, niveau="info"):
    journal.appendleft({"t": time.time(), "texte": texte, "niveau": niveau})


def nouveau_tx_id():
    # format du producteur (TX-MMJJHHMM-...) : accepte par la section 3.1 de la Partie 5
    compteur[0] += 1
    return "TX-" + datetime.now(timezone.utc).strftime("%m%d%H%M") + f"-A{compteur[0]:07d}"


# ------------------------------------------------------------------ lecture du topic
def enregistrer(ev, t):
    f = txs.get(ev["tx_id"])
    if f is None:
        f = {"tx_id": ev["tx_id"], "type": ev.get("type"), "payeur": ev.get("payer_wallet"),
             "beneficiaire": ev.get("payee_id"), "appareil": ev.get("device_id"), "ville": ev.get("city"),
             "canal": ev.get("channel"), "montant": float(ev.get("amount_mad") or 0), "debut": t,
             "statuts": [], "origine": "terminal" if "-A" in ev["tx_id"] else "flux"}
        txs[ev["tx_id"]] = f
        while len(txs) > MAX_TX:
            txs.popitem(last=False)
    if not any(s["statut"] == ev["status"] for s in f["statuts"]):      # doublon (tx_id, status) ignore
        f["statuts"].append({"statut": ev["status"], "t": t, "event_time": ev.get("event_time"),
                             "partition": ev["_p"], "offset": ev["_o"]})
    else:
        f["doublons"] = f.get("doublons", 0) + 1
    f["fin"] = t
    f["statut"] = f["statuts"][-1]["statut"]


def consommateur():
    while True:
        try:
            c = KafkaConsumer(bootstrap_servers=BOOTSTRAP, enable_auto_commit=False, group_id=None,
                              value_deserializer=lambda v: json.loads(v.decode()))
            parts = [TopicPartition(TOPIC, p) for p in (c.partitions_for_topic(TOPIC) or [])]
            c.assign(parts)
            fins = c.end_offsets(parts)
            for tp in parts:
                c.seek(tp, max(0, fins[tp] - 400))
            etat["kafka"] = True
            for msg in c:
                ev, t = msg.value, msg.timestamp / 1000.0
                if not isinstance(ev, dict) or "tx_id" not in ev or "status" not in ev:
                    continue
                ev["_t"], ev["_p"], ev["_o"] = t, msg.partition, msg.offset
                with lock:
                    recents.appendleft(ev)
                    fenetre.append((t, ev))
                    while fenetre and fenetre[0][0] < time.time() - FENETRE_S:
                        fenetre.popleft()
                    enregistrer(ev, t)
                    total_recus[0] += 1
        except Exception as e:
            etat["kafka"] = False
            print("consommateur :", e, flush=True)
            time.sleep(5)


def snapshot():
    with lock:
        return list(fenetre)


# ------------------------------------------------------------------ indicateurs temps reel
def kpi():
    evs = snapshot()
    now = time.time()
    vus = set()
    villes = defaultdict(lambda: {"tx": 0, "completed": 0, "montant": 0.0, "rejets": 0})
    statuts = defaultdict(int)
    types = defaultdict(int)
    canaux = defaultdict(int)
    wallets = set()
    marchands = defaultdict(lambda: {"tx": 0, "montant": 0.0})
    serie = [0] * 60
    for t, e in evs:
        k = int((now - t) // 10)
        if 0 <= k < 60:
            serie[59 - k] += 1
        if now - t > 600 or (e["tx_id"], e["status"]) in vus:
            continue
        vus.add((e["tx_id"], e["status"]))
        statuts[e["status"]] += 1
        v = villes[e.get("city", "?")]
        if e["status"] == "INITIATED":
            v["tx"] += 1
            types[e["type"]] += 1
            canaux[e.get("channel", "?")] += 1
            wallets.add(e["payer_wallet"])
        elif e["status"] == "COMPLETED":
            v["completed"] += 1
            v["montant"] += float(e.get("amount_mad", 0))
            if e["type"] == "P2M":
                m = marchands[e["payee_id"]]
                m["tx"] += 1; m["montant"] += float(e["amount_mad"])
        elif e["status"] == "REJECTED":
            v["rejets"] += 1
    liste_villes = sorted(({"ville": k, **v, "montant": round(v["montant"], 2)} for k, v in villes.items()),
                          key=lambda x: -x["tx"])
    tx = sum(v["tx"] for v in liste_villes)
    completed = sum(v["completed"] for v in liste_villes)
    montant = sum(v["montant"] for v in liste_villes)
    top = sorted(marchands.items(), key=lambda kv: -kv[1]["montant"])[:6]
    return {
        "serie": serie, "debit": round(sum(serie[-3:]) / 30.0, 1), "tx_10min": tx,
        "montant_10min": round(montant, 2), "panier_moyen": round(montant / completed, 2) if completed else 0,
        "taux_rejet": round(statuts["REJECTED"] / tx, 4) if tx else 0, "taux_succes": round(completed / tx, 4) if tx else 0,
        "wallets_actifs": len(wallets), "villes": liste_villes, "statuts": dict(statuts), "types": dict(types),
        "canaux": dict(canaux), "total_recus": total_recus[0],
        "top_marchands": [{"id": k, "nom": MERCHANT_BY_ID.get(k, {}).get("name", k),
                           "categorie": MERCHANT_BY_ID.get(k, {}).get("category", ""),
                           "ville": MERCHANT_BY_ID.get(k, {}).get("city", ""), "tx": v["tx"],
                           "montant": round(v["montant"], 2)} for k, v in top],
        "dossiers_ouverts": sum(1 for a in alertes() if a["dossier"] == "ouvert"),
        "wallets_bloques": len(bloques),
    }


def alertes():
    """Regles de la Partie 6 appliquees au flux des 15 dernieres minutes, avec l'etat du dossier."""
    evs = snapshot()
    vus = set()
    appareil = defaultdict(set)
    virements = defaultdict(lambda: [0, 0.0])
    rejets_bloques = defaultdict(int)
    dernier = defaultdict(float)
    for t, e in evs:
        if (e["tx_id"], e["status"]) in vus:
            continue
        vus.add((e["tx_id"], e["status"]))
        appareil[e["device_id"]].add(e["payer_wallet"])
        dernier[e["device_id"]] = max(dernier[e["device_id"]], t)
        if e["status"] == "REJECTED" and e["payer_wallet"] in bloques:
            rejets_bloques[e["payer_wallet"]] += 1
        if e["type"] == "P2P" and e["status"] == "COMPLETED":
            v = virements[(e["payer_wallet"], e["payee_id"])]
            v[0] += 1; v[1] += float(e["amount_mad"])
            dernier[e["payee_id"]] = max(dernier[e["payee_id"]], t)
    out = []
    for d, ws in appareil.items():
        if len(ws) >= SEUIL_APPAREIL:
            out.append({"type": "appareil_partage", "entite": d, "valeur": len(ws), "seuil": SEUIL_APPAREIL,
                        "regle": f"Un appareil utilisé par au moins {SEUIL_APPAREIL} wallets distincts",
                        "detail": f"{len(ws)} wallets distincts utilisent l'appareil {d}",
                        "wallets": sorted(ws), "centre": d, "aretes": [[w, d, 1] for w in sorted(ws)], "vu": dernier[d]})
    entrants = defaultdict(lambda: [set(), 0, 0.0])
    for (a, b), (n, m) in virements.items():
        entrants[b][0].add(a); entrants[b][1] += n; entrants[b][2] += m
    for b, (srcs, n, m) in entrants.items():
        if len(srcs) >= SEUIL_COLL_EMETTEURS and m / n < SEUIL_COLL_MOYENNE:
            out.append({"type": "collecteur", "entite": b, "valeur": len(srcs), "seuil": SEUIL_COLL_EMETTEURS,
                        "regle": f"Au moins {SEUIL_COLL_EMETTEURS} émetteurs distincts et montant moyen < {SEUIL_COLL_MOYENNE:.0f} MAD",
                        "detail": f"{len(srcs)} émetteurs, {n} virements, moyenne {m / n:.2f} MAD",
                        "wallets": sorted(srcs) + [b], "centre": b,
                        "aretes": [[s, b, virements[(s, b)][0]] for s in sorted(srcs)], "vu": dernier[b]})
    forts = {k: v for k, v in virements.items() if v[0] >= SEUIL_CYCLE}
    succ = defaultdict(set)
    for a, b in forts:
        succ[a].add(b)
    for a in list(succ):
        for b in list(succ[a]):
            for c in list(succ.get(b, ())):
                if a in succ.get(c, ()) and a < b and a < c and b != c:
                    trio = [(a, b), (b, c), (c, a)]
                    mont = sum(forts[x][1] for x in trio)
                    out.append({"type": "cycle", "entite": f"{a}>{b}>{c}>{a}",
                                "valeur": min(forts[x][0] for x in trio), "seuil": SEUIL_CYCLE,
                                "regle": f"Circuit A→B→C→A avec au moins {SEUIL_CYCLE} virements sur chaque arête",
                                "detail": f"{mont:,.2f} MAD ont circulé dans la boucle".replace(",", " "),
                                "wallets": [a, b, c], "centre": None,
                                "aretes": [[x, y, forts[(x, y)][0]] for x, y in trio], "vu": dernier[b]})
    for a in out:
        d = dossiers.get(a["type"] + "|" + a["entite"], {})
        a["dossier"] = d.get("statut", "ouvert")
        a["maj"] = d.get("maj")
        a["rejets"] = sum(rejets_bloques[w] for w in a["wallets"])
    out.sort(key=lambda a: -a["vu"])
    return out


def recherche(q):
    texte = (q.get("q", [""])[0] or "").strip().upper()
    ville, typ, statut = (q.get(k, [""])[0] for k in ("ville", "type", "statut"))
    page, taille = int(q.get("page", ["1"])[0]), min(int(q.get("taille", ["25"])[0]), 100)
    with lock:
        fiches = list(reversed(txs.values()))
    res = []
    for f in fiches:
        if ville and f["ville"] != ville: continue
        if typ and f["type"] != typ: continue
        if statut and f["statut"] != statut: continue
        if texte and texte not in f["tx_id"] and texte not in (f["payeur"] or "") and texte not in (f["beneficiaire"] or "") \
                and texte not in (f["appareil"] or "").upper():
            continue
        res.append(f)
    debut_i = (page - 1) * taille
    lignes = [{**f, "beneficiaire_nom": MERCHANT_BY_ID.get(f["beneficiaire"], {}).get("name"),
               "bloque": f["payeur"] in bloques} for f in res[debut_i:debut_i + taille]]
    return {"total": len(res), "page": page, "taille": taille, "lignes": lignes}


def fiche_tx(tx_id):
    with lock:
        f = txs.get(tx_id)
        if not f:
            return {"erreur": "transaction introuvable dans la fenêtre de lecture"}
        f = json.loads(json.dumps(f))
        autres = [x for x in reversed(txs.values()) if x["payeur"] == f["payeur"] and x["tx_id"] != tx_id][:8]
    m = MERCHANT_BY_ID.get(f["beneficiaire"])
    return {**f, "marchand": m, "bloque": f["payeur"] in bloques,
            "historique_payeur": [{k: x[k] for k in ("tx_id", "type", "beneficiaire", "montant", "statut", "debut")} for x in autres]}


def fiche_wallet(w):
    with lock:
        lignes = [x for x in reversed(txs.values()) if x["payeur"] == w or x["beneficiaire"] == w][:30]
    envoye = sum(x["montant"] for x in lignes if x["payeur"] == w and x["statut"] == "COMPLETED")
    recu = sum(x["montant"] for x in lignes if x["beneficiaire"] == w and x["statut"] == "COMPLETED")
    return {"wallet": w, "bloque": bloques.get(w), "appareils": sorted({x["appareil"] for x in lignes if x["payeur"] == w}),
            "envoye": round(envoye, 2), "recu": round(recu, 2), "transactions": lignes}


def stats_marchands():
    with lock:
        fiches = list(txs.values())
    st = defaultdict(lambda: {"tx": 0, "completed": 0, "montant": 0.0, "clients": set(), "rejets": 0})
    for f in fiches:
        if f["type"] != "P2M":
            continue
        s = st[f["beneficiaire"]]
        s["tx"] += 1; s["clients"].add(f["payeur"])
        if f["statut"] in ("COMPLETED", "REVERSED"):
            s["completed"] += 1; s["montant"] += f["montant"]
        if f["statut"] == "REJECTED":
            s["rejets"] += 1
    out = []
    for m in MERCHANTS:
        s = st.get(m["merchant_id"], {"tx": 0, "completed": 0, "montant": 0.0, "clients": set(), "rejets": 0})
        out.append({**m, "tx": s["tx"], "completed": s["completed"], "montant": round(s["montant"], 2),
                    "clients": len(s["clients"]), "rejets": s["rejets"]})
    cats = defaultdict(lambda: {"tx": 0, "montant": 0.0, "marchands": 0})
    for m in out:
        c = cats[m["category"]]
        c["tx"] += m["tx"]; c["montant"] += m["montant"]; c["marchands"] += 1
    return {"marchands": out, "categories": sorted(({"categorie": k, **v, "montant": round(v["montant"], 2)}
                                                    for k, v in cats.items()), key=lambda x: -x["montant"])}


# ------------------------------------------------------------------ MinIO, Kafka, Spark
cache = {}


def en_cache(cle, duree, fn):
    v = cache.get(cle)
    if v and time.time() - v[0] < duree:
        return v[1]
    try:
        r = fn()
    except Exception as e:
        r = {"erreur": str(e)[:200]}
    cache[cle] = (time.time(), r)
    return r


def lire_gold():
    logs = sorted(f.path for f in S3.get_file_info(pafs.FileSelector(GOLD + "/_delta_log")) if f.path.endswith(".json"))
    actifs = set()
    for p in logs:
        with S3.open_input_stream(p) as f:
            for l in f.read().decode().splitlines():
                a = json.loads(l)
                if "add" in a:
                    actifs.add(a["add"]["path"])
                elif "remove" in a:
                    actifs.discard(a["remove"]["path"])
    if not actifs:
        return {"versions": len(logs), "fenetres": [], "lignes": 0, "derniere": []}
    t = pq.ParquetDataset([f"{GOLD}/{p}" for p in actifs], filesystem=S3).read().to_pylist()
    par_f = defaultdict(lambda: {"nb_tx": 0, "nb_completed": 0, "montant": 0.0, "villes": 0})
    for r in t:
        k = (r["window_start"].isoformat(), r["window_end"].isoformat())
        par_f[k]["nb_tx"] += r["nb_tx"]; par_f[k]["nb_completed"] += r["nb_completed"]
        par_f[k]["montant"] += r["montant_completed_mad"]; par_f[k]["villes"] += 1
    fen = [{"debut": k[0], "fin": k[1], **v, "montant": round(v["montant"], 2)} for k, v in sorted(par_f.items())]
    derniere = fen[-1]["debut"] if fen else None
    villes = sorted(({"ville": r["city"], "nb_tx": r["nb_tx"], "nb_completed": r["nb_completed"],
                      "montant": round(r["montant_completed_mad"], 2)}
                     for r in t if r["window_start"].isoformat() == derniere), key=lambda x: -x["nb_tx"])
    return {"versions": len(logs), "lignes": len(t), "fenetres": fen[-12:], "derniere": villes}


def lire_graphe():
    t = ds.dataset(GRAPH, filesystem=S3, format="parquet", partitioning="hive").to_table().to_pylist()
    return [{"type": r["anomaly_type"], "entite": r["entity_id"], "valeur": r["valeur"],
             "regle": r["regle"], "detail": r["motif"], "wallets": r["wallets"]} for r in t]


def lire_lac():
    couches = []
    for nom, chemin, role in [("Bronze", "lake/bronze/transactions_raw", "JSON brut du streaming (Partie 4)"),
                              ("Bronze · historique", "lake/bronze/history", "50 000 événements (Jalon 1)"),
                              ("Silver", "lake/silver/transactions_clean", "Parquet dédupliqué, enrichi (Partie 5)"),
                              ("Silver · historique", "lake/silver/transactions_history", "Parquet partitionné par ville (Partie 3)"),
                              ("Gold · KPI", "lake/gold/kpi_city_10min", "Delta, fenêtres de 10 min (Partie 5)"),
                              ("Gold · graphe", "lake/gold/graph_model", "sommets et arêtes (Partie 6)"),
                              ("Gold · anomalies", "lake/gold/graph_analysis", "cas suspects motivés (Partie 6)"),
                              ("Checkpoints", "lake/checkpoints", "offsets, commits, état des requêtes")]:
        try:
            fs = [f for f in S3.get_file_info(pafs.FileSelector(chemin, recursive=True)) if f.type == pafs.FileType.File]
            maj = max((f.mtime for f in fs if f.mtime), default=None)
            couches.append({"nom": nom, "chemin": "s3a://" + chemin, "role": role, "fichiers": len(fs),
                            "octets": sum(f.size or 0 for f in fs), "maj": maj.isoformat() if maj else None})
        except Exception:
            couches.append({"nom": nom, "chemin": "s3a://" + chemin, "role": role, "fichiers": 0, "octets": 0, "maj": None})
    return couches


def lire_kafka():
    c = KafkaConsumer(bootstrap_servers=BOOTSTRAP, group_id=None)
    try:
        parts = [TopicPartition(TOPIC, p) for p in sorted(c.partitions_for_topic(TOPIC) or [])]
        deb, fin = c.beginning_offsets(parts), c.end_offsets(parts)
        return [{"partition": tp.partition, "debut": deb[tp], "fin": fin[tp], "messages": fin[tp] - deb[tp]} for tp in parts]
    finally:
        c.close()


def lire_spark():
    d = json.load(urlopen(SPARK_MASTER, timeout=2))
    return {"statut": d.get("status"), "workers": [{"id": w["id"], "etat": w["state"], "coeurs": w["cores"],
                                                     "coeurs_utilises": w["coresused"], "memoire": w["memory"]}
                                                    for w in d.get("workers", [])],
            "coeurs": d.get("cores"), "coeurs_utilises": d.get("coresused"),
            "actives": [{"nom": a["name"], "coeurs": a["cores"], "depuis": a["starttime"]} for a in d.get("activeapps", [])],
            "terminees": [{"nom": a["name"], "etat": a["state"], "duree_s": round(a["duration"] / 1000)}
                          for a in d.get("completedapps", [])[-6:]][::-1]}


def statut_systeme():
    s = {"kafka": etat["kafka"], "minio": False, "spark": False, "spark_apps": [], "workers": 0}
    try:
        S3.get_file_info("lake"); s["minio"] = True
    except Exception:
        pass
    try:
        d = json.load(urlopen(SPARK_MASTER, timeout=2))
        s["spark"] = d.get("status") == "ALIVE"
        s["workers"] = d.get("aliveworkers", 0)
        s["spark_apps"] = [a["name"] for a in d.get("activeapps", [])]
    except Exception:
        pass
    p = etat["producteur"]
    s["simulation"] = p is not None and p.poll() is None
    s["taux"] = etat["taux"] if s["simulation"] else 0
    s["lancement"] = etat["lancement"] if s["simulation"] else None
    s["wallets_bloques"] = len(bloques)
    return s


# ------------------------------------------------------------------ actions
def publier(tx, statuts, pause=0.6):
    def run():
        p = kafka_producer()
        for st in statuts:
            p.send(TOPIC, key=tx["tx_id"], value={**tx, "status": st, "event_time": iso_now()})
            p.flush()
            time.sleep(pause)
    threading.Thread(target=run, daemon=True).start()


def payer(corps):
    montant = round(float(corps.get("montant") or 0), 2)
    payeur = str(corps.get("payeur") or "W-10777").strip().upper()
    if montant <= 0:
        return {"erreur": "Montant invalide"}
    if not payeur.startswith("W-"):
        return {"erreur": "Wallet payeur invalide (format W-xxxxx)"}
    if corps.get("type") == "P2M":
        m = MERCHANT_BY_ID.get(corps.get("marchand"))
        if not m:
            return {"erreur": "Commerçant inconnu"}
        tx = {"type": "P2M", "payee_id": m["merchant_id"], "city": m["city"]}
        libelle = m["name"]
    else:
        dest = str(corps.get("destinataire") or "").strip().upper()
        if not dest.startswith("W-") or dest == payeur:
            return {"erreur": "Bénéficiaire invalide (format W-xxxxx, différent du payeur)"}
        tx = {"type": "P2P", "payee_id": dest, "city": corps.get("ville") or "Casablanca"}
        libelle = dest
    tx = {"tx_id": nouveau_tx_id(), "type": tx["type"], "payer_wallet": payeur, "payee_id": tx["payee_id"],
          "device_id": corps.get("appareil") or "D-ops" + payeur[-3:], "city": tx["city"],
          "channel": corps.get("canal") or "APP", "amount_mad": montant}
    if payeur in bloques:
        statuts, motif = ["INITIATED", "REJECTED"], "wallet mis en revue par l'équipe conformité : paiement suspendu"
    elif montant > 5000:
        statuts, motif = ["INITIATED", "AUTHORIZED", "REJECTED"], "plafond de 5 000 MAD par opération dépassé"
    else:
        statuts, motif = ["INITIATED", "AUTHORIZED", "COMPLETED"], None
    publier(tx, statuts)
    tracer(f"Paiement {tx['tx_id']} : {payeur} → {libelle}, {montant:.2f} MAD" + (f" (refusé : {motif})" if motif else ""),
           "alerte" if motif else "info")
    return {"tx_id": tx["tx_id"], "attendu": statuts, "motif": motif, "libelle": libelle}


def injecter(scenario):
    rng, lots = random.Random(), []
    if scenario == "appareil_partage":
        for w in P.SHARED_DEVICE_WALLETS:
            m = rng.choice(MERCHANTS)
            lots.append({"type": "P2M", "payer_wallet": w, "payee_id": m["merchant_id"], "device_id": P.SHARED_DEVICE,
                         "city": "Casablanca", "channel": "APP", "amount_mad": round(rng.uniform(20, 300), 2)})
    elif scenario == "cycle":
        a, b, c = P.CYCLE_WALLETS
        for _ in range(SEUIL_CYCLE):
            for x, y in ((a, b), (b, c), (c, a)):
                lots.append({"type": "P2P", "payer_wallet": x, "payee_id": y, "device_id": "D-cyc" + x[-3:],
                             "city": "Casablanca", "channel": "APP", "amount_mad": round(rng.uniform(900, 1100), 2)})
    elif scenario == "collecteur":
        for s in P.COLLECTOR_SOURCES[:25]:
            lots.append({"type": "P2P", "payer_wallet": s, "payee_id": P.COLLECTOR_WALLET, "device_id": "D-col" + s[-3:],
                         "city": "Casablanca", "channel": "USSD", "amount_mad": round(rng.uniform(10, 50), 2)})
    else:
        return {"erreur": "Scénario inconnu"}

    def run():
        p = kafka_producer()
        for tx in lots:
            tx = {"tx_id": nouveau_tx_id(), **tx}
            st = ["INITIATED", "REJECTED"] if tx["payer_wallet"] in bloques else ["INITIATED", "AUTHORIZED", "COMPLETED"]
            for s in st:
                p.send(TOPIC, key=tx["tx_id"], value={**tx, "status": s, "event_time": iso_now()})
            p.flush()
            time.sleep(0.12)
    threading.Thread(target=run, daemon=True).start()
    tracer(f"Scénario « {scenario} » injecté : {len(lots)} transactions publiées dans Kafka", "alerte")
    return {"scenario": scenario, "transactions": len(lots)}


def simulation(action, taux=20):
    p = etat["producteur"]
    if action == "start":
        if p is None or p.poll() is not None:
            taux = max(1, min(int(taux), 200))
            etat["producteur"] = subprocess.Popen(
                [sys.executable, "-u", os.path.join(WORKSPACE, "scripts", "producer.py"), "--mode", "kafka",
                 "--rate", str(taux), "--bootstrap", BOOTSTRAP,
                 "--merchants", os.path.join(WORKSPACE, "data", "merchants.json")],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            etat["taux"], etat["lancement"] = taux, time.time()
            tracer(f"Trafic automatique démarré à {taux} événements/s (scripts/producer.py)")
    elif p is not None and p.poll() is None:
        p.send_signal(signal.SIGINT)
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            p.kill()
        tracer("Trafic automatique arrêté")
    return statut_systeme()


def action_dossier(corps):
    typ, entite, action = corps.get("type"), corps.get("entite"), corps.get("action")
    wallets = [w for w in (corps.get("wallets") or []) if str(w).startswith("W-")]
    cle = f"{typ}|{entite}"
    if action == "bloquer":
        for w in wallets:
            bloques[w] = {"depuis": time.time(), "motif": f"{typ} {entite}"}
        dossiers[cle] = {"statut": "bloque", "maj": time.time()}
        tracer(f"Dossier {typ} {entite} : {len(wallets)} wallet(s) mis en revue", "alerte")
    elif action == "faux_positif":
        dossiers[cle] = {"statut": "faux_positif", "maj": time.time()}
        tracer(f"Dossier {typ} {entite} classé faux positif")
    elif action == "rouvrir":
        for w in wallets:
            bloques.pop(w, None)
        dossiers.pop(cle, None)
        tracer(f"Dossier {typ} {entite} rouvert, revue levée")
    else:
        return {"erreur": "Action inconnue"}
    return {"ok": True, "wallets_bloques": len(bloques)}


# ------------------------------------------------------------------ HTTP
class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *a, **k):
        super().__init__(*a, directory=os.path.join(ROOT, "static"), **k)

    def log_message(self, *a):
        pass

    def _json(self, obj, code=200):
        b = json.dumps(obj, default=str).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(b)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(b)

    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)
        routes = {
            "/api/etat": statut_systeme,
            "/api/kpi": kpi,
            "/api/alertes": alertes,
            "/api/gold": lambda: en_cache("gold", 20, lire_gold),
            "/api/graphe": lambda: en_cache("graphe", 60, lire_graphe),
            "/api/marchands": stats_marchands,
            "/api/journal": lambda: list(journal),
            "/api/bloques": lambda: [{"wallet": w, **v} for w, v in bloques.items()],
            "/api/pipeline": lambda: {"kafka": en_cache("kafka", 4, lire_kafka), "spark": en_cache("spark", 4, lire_spark),
                                      "lac": en_cache("lac", 45, lire_lac), "consommes": total_recus[0],
                                      "depuis": debut},
        }
        try:
            if u.path in routes:
                return self._json(routes[u.path]())
            if u.path == "/api/flux":
                with lock:
                    return self._json(list(recents)[:int(q.get("n", ["40"])[0])])
            if u.path == "/api/transactions":
                return self._json(recherche(q))
            if u.path == "/api/tx":
                return self._json(fiche_tx(q.get("id", [""])[0]))
            if u.path == "/api/wallet":
                return self._json(fiche_wallet(q.get("id", [""])[0].upper()))
        except Exception as e:
            return self._json({"erreur": str(e)[:200]}, 500)
        if u.path.startswith("/api/"):
            return self._json({"erreur": "route inconnue"}, 404)
        return super().do_GET()

    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0) or 0)
        try:
            corps = json.loads(self.rfile.read(n) or b"{}")
        except ValueError:
            corps = {}
        u = urlparse(self.path).path
        try:
            if u == "/api/payer":
                return self._json(payer(corps))
            if u == "/api/injecter":
                return self._json(injecter(corps.get("scenario")))
            if u == "/api/simulation":
                return self._json(simulation(corps.get("action"), corps.get("taux", 20)))
            if u == "/api/dossier":
                return self._json(action_dossier(corps))
        except Exception as e:
            return self._json({"erreur": str(e)[:200]}, 500)
        self._json({"erreur": "route inconnue"}, 404)


if __name__ == "__main__":
    threading.Thread(target=consommateur, daemon=True).start()
    port = int(os.environ.get("PORT", 8050))
    print(f"SahelPay Ops : http://localhost:{port}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
