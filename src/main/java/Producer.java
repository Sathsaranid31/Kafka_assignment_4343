import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.Random;

public class Producer {
    public static void main(String[] args) {

        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        // Use StringSerializer for both key and value to avoid Schema Registry dependency
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        Random rand = new Random();
        String[] products = {"Item1", "Item2", "Item3"};

        for (int i = 1; i <= 10; i++) {
            Order order = Order.newBuilder()
                    .setOrderId("ORD-" + i)
                    .setProduct(products[rand.nextInt(products.length)])
                    .setPrice(rand.nextFloat() * 100)
                    .build();

            // Serialize Order as a simple string (JSON-like) to avoid Avro/Schema Registry
            String value = String.format("{\"orderId\":\"%s\",\"product\":\"%s\",\"price\":%.2f}",
                    order.getOrderId(), order.getProduct(), order.getPrice());

            ProducerRecord<String, String> record = new ProducerRecord<>("order-topic", order.getOrderId(), value);

            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    System.err.println("Error sending: " + exception.getMessage());
                } else {
                    System.out.println("Sent: " + value + " to partition " + metadata.partition() + " offset " + metadata.offset());
                }
            });
        }

        // flush and close producer
        producer.flush();
        producer.close();
    }
}
