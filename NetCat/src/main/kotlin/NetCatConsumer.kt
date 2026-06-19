import org.apache.spark.SparkConf
import org.apache.spark.streaming.Durations
import org.apache.spark.streaming.api.java.JavaStreamingContext
import org.apache.spark.streaming.api.java.JavaDStream

fun main() {
    // 1. Dezactivăm log-urile INFO inutile ca să vedem doar textul nostru curat
    org.apache.logging.log4j.LogManager.getLogger("org").apply {
        if (this is org.apache.logging.log4j.core.Logger) {
            this.level = org.apache.logging.log4j.Level.WARN
        }
    }

    // 2. Configurare Spark local (folosește 2 thread-uri: unul pt a asculta, unul pt a procesa)
    val sparkConf = SparkConf().setMaster("local[2]").setAppName("NetcatFilterStreaming")
    val streamingContext = JavaStreamingContext(sparkConf, Durations.seconds(1))

    // 3. Dicționarul / Blacklist-ul (Cuvintele pe care vrem să le ștergem)
    val blacklist = listOf("stricat", "eroare", "defect", "bad", "test")

    println("Spark pornește... Ascult pe localhost:9999...")

    // 4. Conectare la fluxul TCP generat de Netcat
    val liniiStream: JavaDStream<String> = streamingContext.socketTextStream("localhost", 9999)

    // 5. Procesarea: Curățăm fiecare linie primită
    val liniiCuratate = liniiStream.map { linie ->
        linie.split(" ")
            .filter { cuvant -> !blacklist.contains(cuvant.lowercase().trim()) }
            .joinToString(" ")
    }

    // 6. Afișăm rezultatul în consola Spark
    liniiCuratate.foreachRDD { rdd ->
        if (!rdd.isEmpty) {
            println("\n--- [FLUX FILTRAT SIMULTAN] ---")
            rdd.collect().forEach { linieFiltrata ->
                println(linieFiltrata)
            }
            println("-------------------------------\n")
        }
    }

    // 7. Pornire motor de streaming
    streamingContext.start()
    streamingContext.awaitTermination()
}