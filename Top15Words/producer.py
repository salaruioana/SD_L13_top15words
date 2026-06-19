import time
from kafka import KafkaProducer

# Conectare la serverul local Kafka
producer = KafkaProducer(bootstrap_servers='localhost:9092')
topic_name = 'words'

print("Producer-ul a pornit. Trimitem cuvinte...")

# Citim un fișier text linie cu linie (creează un fișier numit text_exemplu.txt cu niște paragrafe)
with open("text.txt", "r", encoding="utf-8") as file:
    for linie in file:
        # Curățăm linia și o spargem în cuvinte după spații
        cuvinte = linie.strip().split()
        for cuvant in cuvinte:
            # Eliminăm semnele de punctuație de bază ca să numărăm cuvintele curate
            cuvant_curat = cuvant.strip(".,!?;:()\"'").lower()
            if cuvant_curat:
                # Trimitem cuvântul convertit în bytes
                producer.send(topic_name, cuvant_curat.encode('utf-8'))
                print(f"Trimis: {cuvant_curat}")
                time.sleep(0.05) # Pauză de 50ms între cuvinte ca să vedem efectul de „streaming”

print("Toate cuvintele au fost trimise.")