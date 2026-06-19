->L13: Spark
	->Abordare: Hadoop este ideal pentru procesări masive de tip batch (la finalul zilei), în timp ce Spark excelează și la procesări în timp real (stream processing). 
	->Hadoop este un ecosistem întreg de Big Data care se ocupă și de stocare, și de procesare. Spark este doar un motor de procesare rapidă. El nu are propriul sistem de stocare a datelor, motiv pentru care se conectează adesea la HDFS (sistemul de fișiere al Hadoop), baze de date SQL/NoSQL sau Kafka
	->RDD (Resilient Distributed Dataset: Este abstractizarea de bază în Spark. Reprezintă o colecție de date imutabilă, împărțită pe mai multe noduri dintr-un cluster, pe care poți face operații în paralel.
->Transformările (ex: map, filter, flatMap) sunt leneșe (lazy) – Spark doar le notează într-un plan, nu le execută pe loc.
->Acțiunile (ex: reduce, collect, show) sunt cele care dau efectiv startul calculelor.
	->Shared Variables: 
		->Broadcast variables: Pentru a trimite un set de date read-only (la care doar să aibă acces) în memoria fiecărui nod.
		->Acumulatori (Accumulators): Variabile în care nodurile pot doar să adauge informație (cum ar fi contoare sau sume). 
->Un DataFrame este, conceptual, o tabelă dintr-o bază de date relațională (cu linii și coloane denumite), dar extrem de optimizată. Îți permite să rulezi interogări SQL direct peste fișiere JSON, text sau baze de date precum MySQL. 
	->Spark Streaming: Rulează procesări în timp real. El primește un flux continuu de date (de exemplu din Kafka), le împarte în bucățele mici (loturi / batches) și le trimite către motorul Spark pentru a fi procesate rapid.
->Există mai multe surse de date pentru Spark Streaming: 
TCP: val lines: JavaReceiverInputDStream = streamingContext.socketTextStream("localhost", 9999)  fișiere text: streamingContext.textFileStream(dataDirectory)  
flux de fișiere streamingContext.fileStream(dataDirectory)

-> MAVEN_OPTS="--add-exports=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED" mvn clean compile exec:java

-> ca sa rulezi ala cu wordcounter

-porneste etcd
-porneste kafka
-creaza topic words

Asta in consola kotlin:
 MAVEN_OPTS="--add-exports=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED" mvn clean compile exec:java

+din folderul proiectului într-un terminal python3 producer.py

