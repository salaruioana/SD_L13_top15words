import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.serialization.StringDeserializer // Import corect!
import org.apache.spark.SparkConf
import org.apache.spark.api.java.JavaPairRDD
import org.apache.spark.api.java.JavaRDD
import org.apache.spark.api.java.Optional
import org.apache.spark.api.java.function.Function2
import org.apache.spark.api.java.function.PairFunction
import org.apache.spark.streaming.Durations
import org.apache.spark.streaming.api.java.JavaInputDStream
import org.apache.spark.streaming.api.java.JavaStreamingContext
import org.apache.spark.streaming.kafka010.ConsumerStrategies
import org.apache.spark.streaming.kafka010.KafkaUtils
import org.apache.spark.streaming.kafka010.LocationStrategies
import scala.Tuple2
import java.util.HashMap
import java.util.ArrayList

@Suppress("DEPRECATION", "UNCHECKED_CAST")
fun main() {
    // Curățăm consola de log-uri INFO
    org.apache.logging.log4j.LogManager.getLogger("org").apply {
        if (this is org.apache.logging.log4j.core.Logger) {
            this.level = org.apache.logging.log4j.Level.WARN
        }
    }

    // 1. Parametrii Kafka cu StringDeserializer corectat
    val kafkaParams = HashMap<String, Any>()
    kafkaParams["bootstrap.servers"] = "localhost:9092"
    kafkaParams["key.deserializer"] = StringDeserializer::class.java
    kafkaParams["value.deserializer"] = StringDeserializer::class.java
    kafkaParams["group.id"] = "spark_wordcount_group"
    kafkaParams["auto.offset.reset"] = "latest"
    kafkaParams["enable.auto.commit"] = "true"

    val sparkConf = SparkConf().setMaster("local[2]").setAppName("KafkaSparkWordCount")
    val streamingContext = JavaStreamingContext(sparkConf, Durations.seconds(1))

    // Checkpoint folder pentru starea globală
    streamingContext.checkpoint("./spark-checkpoint")

    val topics = ArrayList<String>()
    topics.add("words")

    val stream: JavaInputDStream<ConsumerRecord<String, String>> = KafkaUtils.createDirectStream(
        streamingContext,
        LocationStrategies.PreferConsistent(),
        ConsumerStrategies.Subscribe(topics, kafkaParams)
    )

    // Extragere text brut cu tipuri explicite
    val wordsStream = stream.map { record: ConsumerRecord<String, String> -> record.value() }

    // Pasul A: Transformare în perechi (cuvânt, 1) utilizând clasă anonimă explicită
    val wordPairs = wordsStream.mapToPair(object : PairFunction<String, String, Int> {
        override fun call(cuvant: String): Tuple2<String, Int> {
            return Tuple2(cuvant, 1)
        }
    })

    // Pasul B: Memoria globală - updateStateByKey cu tipurile scrise complet pe interfață
    val globalWordCounts = wordPairs.updateStateByKey(object : Function2<List<Int>, Optional<Int>, Optional<Int>> {
        override fun call(newValues: List<Int>, state: Optional<Int>): Optional<Int> {
            val sum = newValues.sum() + state.orElse(0)
            return Optional.of(sum)
        }
    })

    // Pasul C: Sortare și afișare Top 15
    globalWordCounts.foreachRDD { rdd: JavaPairRDD<String, Int> ->
        if (!rdd.isEmpty) {
            // Inversăm (cuvânt, total) -> (total, cuvânt) folosind PairFunction adaptat pentru JavaPairRDD
            val swappedPairs = rdd.mapToPair(object : PairFunction<Tuple2<String, Int>, Int, String> {
                override fun call(pereche: Tuple2<String, Int>): Tuple2<Int, String> {
                    return Tuple2(pereche._2, pereche._1)
                }
            })

            val sortedWords = swappedPairs.sortByKey(false)
            val top15 = sortedWords.take(15)

            println("\n=== TOP 15 ISTORIC GLOBAL (TOATĂ CARTEA) ===")
            for (tuple in top15) {
                println("Cuvânt: '${tuple._2}' -> Apariții Totale: ${tuple._1}")
            }
            println("========================================================\n")
        }
    }

    streamingContext.start()
    streamingContext.awaitTermination()
}