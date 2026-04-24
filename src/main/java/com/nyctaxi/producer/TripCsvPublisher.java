package com.nyctaxi.producer;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import java.nio.file.*;
import java.util.stream.Stream;

@Component
public class TripCsvPublisher implements CommandLineRunner {

    private final KafkaTemplate<String, String> kafka;

    @Value("${app.csv-path:/data/train.csv}")
    String csvPath;

    @Value("${app.topic:taxi-trips}")
    String topic;

    public TripCsvPublisher(KafkaTemplate<String, String> kafka) {
        this.kafka = kafka;
    }

    @Override
    public void run(String... args) throws Exception {
        System.out.println("Producer iniciando. csvPath=" + csvPath + " topic=" + topic);
        long total = 0, sent = 0, skipped = 0;
        try (Stream<String> lines = Files.lines(Paths.get(csvPath))) {
            var it = lines.skip(1).limit(100_000).iterator();
            while (it.hasNext()) {
                total++;
                String l = it.next();
                String[] c = l.split(",");
                if (c.length < 8) { skipped++; continue; }
                String json = """
                    {"key":"%s","fare":%s,"pickup_datetime":"%s","pickup_lon":%s,"pickup_lat":%s,"dropoff_lon":%s,"dropoff_lat":%s,"passengers":%s}
                    """.formatted(c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]).trim();
                kafka.send(topic, c[0], json);
                sent++;
                if (sent % 10000 == 0) System.out.println("Enviadas: " + sent);
            }
        }
        kafka.flush();
        System.out.println("Producer finalizou. total=" + total + " sent=" + sent + " skipped=" + skipped);
    }
}
