import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class Consumer {

    private static float totalPrice = 0;
    private static int count = 0;
    private static final int MAX_RETRIES = 3;

    public static void main(String[] args) {

        Properties consumerProps = new Properties();
        consumerProps.put("bootstrap.servers", "localhost:9092");
        consumerProps.put("group.id", "order-group");
        consumerProps.put("key.deserializer", StringDeserializer.class.getName());
        consumerProps.put("value.deserializer", StringDeserializer.class.getName());
        consumerProps.put("auto.offset.reset", "earliest");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
        consumer.subscribe(Collections.singletonList("order-topic"));

        
        Properties producerProps = new Properties();
        producerProps.put("bootstrap.servers", "localhost:9092");
        producerProps.put("key.serializer", StringSerializer.class.getName());
        producerProps.put("value.serializer", StringSerializer.class.getName());
        KafkaProducer<String, String> dlqProducer = new KafkaProducer<>(producerProps);

        while (true) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

            for (ConsumerRecord<String, String> record : records) {
                String raw = record.value();
                Order order = null;
                boolean success = false;
                int retries = 0;

                while (!success && retries < MAX_RETRIES) {
                    try {
                        // Parse raw string into Order if needed
                        if (order == null) {
                            order = parseOrderFromString(raw);
                            if (order == null) throw new RuntimeException("Failed to parse order");
                        }

                        if (order.getPrice() < 0) throw new RuntimeException("Invalid price");

                        totalPrice += order.getPrice();
                        count++;
                        float avg = totalPrice / count;

                        System.out.printf("Order: %s | Product: %s | Price: %.2f | Avg: %.2f%n",
                                order.getOrderId(), order.getProduct(), order.getPrice(), avg);

                        success = true;
                    } catch (Exception e) {
                        retries++;
                        String id = (order != null && order.getOrderId() != null) ? order.getOrderId() : record.key();
                        System.err.println("Error processing " + id + ", retry " + retries);
                        if (retries >= MAX_RETRIES) {
                            // send raw payload to DLQ to preserve original content
                            String key = (order != null && order.getOrderId() != null) ? order.getOrderId() : record.key();
                            dlqProducer.send(new ProducerRecord<>("order-dlq", key, raw));
                            System.err.println("Sent to DLQ: " + key);
                        }
                    }
                }
            }
        }
    }

    private static Order parseOrderFromString(String s) {
        if (s == null) return null;
        try {
            String t = s.trim();
            if (t.startsWith("{")) t = t.substring(1, t.length() - 1);
            String[] parts = t.split(",");
            Order order = new Order();
            for (String p : parts) {
                String[] kv = p.split(":", 2);
                if (kv.length != 2) continue;
                String key = kv[0].trim().replaceAll("\"", "");
                String val = kv[1].trim().replaceAll("\"", "");
                if (key.equals("orderId") || key.equals("id")) order.setOrderId(val);
                else if (key.equals("product")) order.setProduct(val);
                else if (key.equals("price") || key.equals("quantity")) {
                    try {
                        order.setPrice(Float.parseFloat(val));
                    } catch (NumberFormatException ex) {
                        order.setPrice(0f);
                    }
                }
            }
            return order;
        } catch (Exception e) {
            return null;
        }
    }
}
