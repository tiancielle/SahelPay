// SahelPay - Partie 6 : analyse du graphe avec GraphX (Scala)
//
// Entree  : lake/gold/graph_model/vertices et edges (Parquet, produits par partie6_preparation.ipynb)
// Sortie  : lake/gold/graphx_results/{degrees,components,pagerank,timings} (Parquet)
// Perimetre : degres, composantes connexes et PageRank sur le graphe des transferts (wallets + TRANSFERS_TO) ;
//             degres et composantes aussi sur le graphe complet, pour comparaison.
// Lancement : docker exec jupyter bash /workspace/graphx/run_graphx.sh
//
// GraphX travaille sur des RDD : un sommet = (VertexId: Long, attribut), une arete = Edge(srcId, dstId, attribut).

import org.apache.spark.graphx.{Edge, Graph, VertexId}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.col

object SahelPayGraphX {

  val Modele    = "s3a://lake/gold/graph_model/"
  val Resultats = "s3a://lake/gold/graphx_results/"

  // mesure le temps d'un calcul (en secondes) ; le calcul doit se terminer par une action
  def chrono[T](etiquette: String, mesures: scala.collection.mutable.ArrayBuffer[(String, Double)])(calcul: => T): T = {
    val t0 = System.nanoTime()
    val r = calcul
    val s = (System.nanoTime() - t0) / 1e9
    mesures += ((etiquette, s))
    println(f"[temps] $etiquette%-40s $s%8.2f s")
    r
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("SahelPay-Partie6-GraphX").getOrCreate()
    import spark.implicits._
    val mesures = scala.collection.mutable.ArrayBuffer[(String, Double)]()

    // ---------- 1. Lecture du modele et construction du graphe ----------
    val vDF = spark.read.parquet(Modele + "vertices")
    val eDF = spark.read.parquet(Modele + "edges")

    // sommets : (vid, (id metier, type))
    val sommets: RDD[(VertexId, (String, String))] =
      vDF.select("vid", "id", "type").as[(Long, String, String)].rdd.map { case (vid, id, t) => (vid, (id, t)) }
    // aretes : Edge(src_vid, dst_vid, (relation, nb_tx, montant))
    val aretes: RDD[Edge[(String, Long, Double)]] =
      eDF.select("src_vid", "dst_vid", "relationship", "nb_tx", "montant_mad")
         .as[(Long, Long, String, Long, Double)].rdd
         .map { case (s, d, rel, n, m) => Edge(s, d, (rel, n, m)) }

    val graphe = Graph(sommets, aretes).cache()
    chrono("construction (comptage sommets + aretes)", mesures) {
      println(s"sommets = ${graphe.vertices.count()} | aretes = ${graphe.edges.count()}")
    }

    // graphe des transferts demande par le sujet : les 2 054 wallets et les seules aretes TRANSFERS_TO.
    // vpred retire les appareils et les commercants : sans lui, subgraph garde les 5 181 sommets
    // et chaque appareil ou commercant deviendrait une composante isolee.
    val transferts = graphe.subgraph(
      epred = t => t.attr._1 == "TRANSFERS_TO",
      vpred = (_, attr) => attr._2 == "wallet").cache()
    println(s"graphe des transferts : ${transferts.vertices.count()} sommets (wallets) | ${transferts.edges.count()} aretes TRANSFERS_TO")

    // ---------- 2. Degres (graphe complet et sous-graphe des virements) ----------
    def degres(g: Graph[(String, String), (String, Long, Double)], perimetre: String) = {
      val in  = g.inDegrees      // VertexRDD[Int] : seulement les sommets qui ont au moins une arete entrante
      val out = g.outDegrees
      g.vertices.leftOuterJoin(in).leftOuterJoin(out).map {
        case (vid, (((id, t), i), o)) => (perimetre, vid, id, t, i.getOrElse(0), o.getOrElse(0))
      }.toDF("perimetre", "vid", "id", "type", "in_degree", "out_degree")
    }
    val degDF = chrono("degres in/out (2 perimetres)", mesures) {
      val d = degres(graphe, "complet").union(degres(transferts, "TRANSFERS_TO")).cache()
      d.count(); d
    }
    println("Top 5 des in-degres sur les virements (comptes qui recoivent de nombreux emetteurs distincts) :")
    degDF.filter(col("perimetre") === "TRANSFERS_TO").orderBy(col("in_degree").desc).show(5, false)
    println("Top 5 des appareils par nombre de wallets (in-degre, graphe complet) :")
    degDF.filter(col("perimetre") === "complet" && col("type") === "device").orderBy(col("in_degree").desc).show(5, false)

    // ---------- 3. Composantes connexes (aretes vues sans direction) ----------
    // (a) sur le graphe des transferts, comme le demande le sujet ;
    // (b) sur le graphe complet, garde pour comparaison : les liens USES_DEVICE et PAYS relient
    //     des wallets qui ne se font aucun virement (par exemple les 12 wallets de D-SHARED01).
    def composantes(g: Graph[(String, String), (String, Long, Double)], perimetre: String) =
      g.connectedComponents().vertices                    // (vid, plus petit vid de sa composante)
        .join(g.vertices).map { case (vid, (comp, (id, t))) => (perimetre, vid, id, t, comp) }
        .toDF("perimetre", "vid", "id", "type", "component")
    val ccT = chrono("connectedComponents (transferts)", mesures) {
      val c = composantes(transferts, "TRANSFERS_TO").cache(); c.count(); c
    }
    val ccC = chrono("connectedComponents (graphe complet)", mesures) {
      val c = composantes(graphe, "complet").cache(); c.count(); c
    }
    for ((nom, cc) <- Seq(("graphe des transferts", ccT), ("graphe complet", ccC))) {
      val tailles = cc.groupBy("component").count()
      println(s"Composantes connexes, $nom : ${tailles.count()} composantes, dont " +
        s"${tailles.filter(col("count") === 1).count()} sommets isoles (taille 1)")
      tailles.groupBy(col("count").as("taille")).count().orderBy(col("taille").desc).show(10, false)
    }
    val ccDF = ccT.union(ccC)

    // ---------- 4. PageRank sur le graphe des virements ----------
    val prDF = chrono("pageRank (virements, tol=0.0001)", mesures) {
      val pr = transferts.pageRank(0.0001).vertices
        .join(transferts.vertices).map { case (vid, (rank, (id, t))) => (vid, id, t, rank) }
        .toDF("vid", "id", "type", "pagerank").cache()
      pr.count(); pr
    }
    println("Top 10 PageRank (virements) : centralite = indicateur de structure, pas une preuve de fraude")
    prDF.orderBy(col("pagerank").desc).show(10, false)

    // ---------- 5. Export des resultats ----------
    degDF.write.mode("overwrite").parquet(Resultats + "degrees")
    ccDF.write.mode("overwrite").parquet(Resultats + "components")
    prDF.write.mode("overwrite").parquet(Resultats + "pagerank")
    mesures.toSeq.toDF("etape", "secondes").write.mode("overwrite").parquet(Resultats + "timings")
    println(s"resultats ecrits dans $Resultats")
  }
}
