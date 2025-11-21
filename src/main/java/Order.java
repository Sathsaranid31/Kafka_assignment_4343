import org.apache.avro.specific.SpecificRecordBase;
import org.apache.avro.Schema;
import org.apache.avro.specific.SpecificRecord;

@SuppressWarnings("all")
public class Order extends SpecificRecordBase implements SpecificRecord {

    public static final Schema SCHEMA$ = new Schema.Parser().parse(
        "{\"type\":\"record\",\"name\":\"Order\",\"namespace\":\"\",\"fields\":[" +
        "{\"name\":\"orderId\",\"type\":\"string\"}," +
        "{\"name\":\"product\",\"type\":\"string\"}," +
        "{\"name\":\"price\",\"type\":\"float\"}" +
        "]}"
    );

    private String orderId;
    private String product;
    private float price;

    public Order() {}

    public String getOrderId() { return orderId; }
    public void setOrderId(String orderId) { this.orderId = orderId; }

    public String getProduct() { return product; }
    public void setProduct(String product) { this.product = product; }

    public float getPrice() { return price; }
    public void setPrice(float price) { this.price = price; }

    @Override
    public Schema getSchema() { return SCHEMA$; }

    @Override
    public Object get(int field) {
        switch (field) {
            case 0: return orderId;
            case 1: return product;
            case 2: return price;
            default: throw new org.apache.avro.AvroRuntimeException("Bad index");
        }
    }

    @Override
    public void put(int field, Object value) {
        switch (field) {
            case 0: orderId = value.toString(); break;
            case 1: product = value.toString(); break;
            case 2: price = (Float) value; break;
            default: throw new org.apache.avro.AvroRuntimeException("Bad index");
        }
    }

    public static Builder newBuilder() { return new Builder(); }

    public static class Builder {
        private final Order order = new Order();
        public Builder setOrderId(String orderId) { order.setOrderId(orderId); return this; }
        public Builder setProduct(String product) { order.setProduct(product); return this; }
        public Builder setPrice(float price) { order.setPrice(price); return this; }
        public Order build() { return order; }
    }

    @Override
    public String toString() {
        return "Order{" + "orderId='" + orderId + '\'' +
               ", product='" + product + '\'' +
               ", price=" + price + '}';
    }
}
