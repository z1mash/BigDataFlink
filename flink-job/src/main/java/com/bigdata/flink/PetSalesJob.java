package com.bigdata.flink;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class PetSalesJob {

    static final String PG_URL = System.getenv().getOrDefault(
            "POSTGRES_URL", "jdbc:postgresql://postgres:5432/petshop");
    static final String PG_USER = System.getenv().getOrDefault("POSTGRES_USER", "postgres");
    static final String PG_PASS = System.getenv().getOrDefault("POSTGRES_PASSWORD", "postgres");
    static final String KAFKA_BROKERS = System.getenv().getOrDefault(
            "KAFKA_BOOTSTRAP_SERVERS", "kafka:29092");
    static final String KAFKA_TOPIC = System.getenv().getOrDefault("KAFKA_TOPIC", "pet-sales");

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers(KAFKA_BROKERS)
                .setTopics(KAFKA_TOPIC)
                .setGroupId("flink-pet-sales")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<SaleRecord> records = env
                .fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "Kafka Source")
                .map(new JsonToSaleRecord());

        JdbcConnectionOptions connOpts = new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                .withUrl(PG_URL)
                .withDriverName("org.postgresql.Driver")
                .withUsername(PG_USER)
                .withPassword(PG_PASS)
                .build();

        JdbcExecutionOptions execOpts = JdbcExecutionOptions.builder()
                .withBatchSize(100)
                .withBatchIntervalMs(2000)
                .withMaxRetries(3)
                .build();

        // dim_customer
        records.addSink(JdbcSink.sink(
                "INSERT INTO dim_customer (customer_id, first_name, last_name, age, email, country, postal_code, pet_type, pet_name, pet_breed) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (customer_id) DO NOTHING",
                (stmt, r) -> {
                    stmt.setInt(1, parseInt(r.saleCustomerId));
                    stmt.setString(2, r.customerFirstName);
                    stmt.setString(3, r.customerLastName);
                    stmt.setInt(4, parseInt(r.customerAge));
                    stmt.setString(5, r.customerEmail);
                    stmt.setString(6, r.customerCountry);
                    stmt.setString(7, r.customerPostalCode);
                    stmt.setString(8, r.customerPetType);
                    stmt.setString(9, r.customerPetName);
                    stmt.setString(10, r.customerPetBreed);
                },
                execOpts, connOpts));

        // dim_seller
        records.addSink(JdbcSink.sink(
                "INSERT INTO dim_seller (seller_id, first_name, last_name, email, country, postal_code) " +
                "VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (seller_id) DO NOTHING",
                (stmt, r) -> {
                    stmt.setInt(1, parseInt(r.saleSellerId));
                    stmt.setString(2, r.sellerFirstName);
                    stmt.setString(3, r.sellerLastName);
                    stmt.setString(4, r.sellerEmail);
                    stmt.setString(5, r.sellerCountry);
                    stmt.setString(6, r.sellerPostalCode);
                },
                execOpts, connOpts));

        // dim_product
        records.addSink(JdbcSink.sink(
                "INSERT INTO dim_product (product_id, name, category, price, weight, color, size, brand, material, description, rating, reviews, release_date, expiry_date, pet_category) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (product_id) DO NOTHING",
                (stmt, r) -> {
                    stmt.setInt(1, parseInt(r.saleProductId));
                    stmt.setString(2, r.productName);
                    stmt.setString(3, r.productCategory);
                    stmt.setBigDecimal(4, parseBigDecimal(r.productPrice));
                    stmt.setBigDecimal(5, parseBigDecimal(r.productWeight));
                    stmt.setString(6, r.productColor);
                    stmt.setString(7, r.productSize);
                    stmt.setString(8, r.productBrand);
                    stmt.setString(9, r.productMaterial);
                    stmt.setString(10, r.productDescription);
                    stmt.setBigDecimal(11, parseBigDecimal(r.productRating));
                    stmt.setInt(12, parseInt(r.productReviews));
                    stmt.setString(13, r.productReleaseDate);
                    stmt.setString(14, r.productExpiryDate);
                    stmt.setString(15, r.petCategory);
                },
                execOpts, connOpts));

        // dim_store
        records.addSink(JdbcSink.sink(
                "INSERT INTO dim_store (store_id, name, location, city, state, country, phone, email) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (store_id) DO NOTHING",
                (stmt, r) -> {
                    stmt.setInt(1, parseInt(r.id));
                    stmt.setString(2, r.storeName);
                    stmt.setString(3, r.storeLocation);
                    stmt.setString(4, r.storeCity);
                    stmt.setString(5, r.storeState);
                    stmt.setString(6, r.storeCountry);
                    stmt.setString(7, r.storePhone);
                    stmt.setString(8, r.storeEmail);
                },
                execOpts, connOpts));

        // dim_supplier
        records.addSink(JdbcSink.sink(
                "INSERT INTO dim_supplier (supplier_id, name, contact, email, phone, address, city, country) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (supplier_id) DO NOTHING",
                (stmt, r) -> {
                    stmt.setInt(1, parseInt(r.id));
                    stmt.setString(2, r.supplierName);
                    stmt.setString(3, r.supplierContact);
                    stmt.setString(4, r.supplierEmail);
                    stmt.setString(5, r.supplierPhone);
                    stmt.setString(6, r.supplierAddress);
                    stmt.setString(7, r.supplierCity);
                    stmt.setString(8, r.supplierCountry);
                },
                execOpts, connOpts));

        // dim_date
        records.addSink(JdbcSink.sink(
                "INSERT INTO dim_date (date_id, full_date, day, month, year) " +
                "VALUES (?, ?, ?, ?, ?) ON CONFLICT (date_id) DO NOTHING",
                (stmt, r) -> {
                    int[] parts = parseDate(r.saleDate);
                    stmt.setInt(1, parseInt(r.id));
                    stmt.setString(2, r.saleDate);
                    stmt.setInt(3, parts[0]);
                    stmt.setInt(4, parts[1]);
                    stmt.setInt(5, parts[2]);
                },
                execOpts, connOpts));

        // fact_sales
        records.addSink(JdbcSink.sink(
                "INSERT INTO fact_sales (source_id, customer_id, seller_id, product_id, store_id, supplier_id, date_id, quantity, total_price) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (stmt, r) -> {
                    stmt.setInt(1, parseInt(r.id));
                    stmt.setInt(2, parseInt(r.saleCustomerId));
                    stmt.setInt(3, parseInt(r.saleSellerId));
                    stmt.setInt(4, parseInt(r.saleProductId));
                    stmt.setInt(5, parseInt(r.id));
                    stmt.setInt(6, parseInt(r.id));
                    stmt.setInt(7, parseInt(r.id));
                    stmt.setInt(8, parseInt(r.saleQuantity));
                    stmt.setBigDecimal(9, parseBigDecimal(r.saleTotalPrice));
                },
                execOpts, connOpts));

        env.execute("Pet Sales Star Schema Job");
    }

    static int parseInt(String s) {
        if (s == null || s.isBlank()) return 0;
        try { return Integer.parseInt(s.trim()); } catch (NumberFormatException e) { return 0; }
    }

    static java.math.BigDecimal parseBigDecimal(String s) {
        if (s == null || s.isBlank()) return java.math.BigDecimal.ZERO;
        try { return new java.math.BigDecimal(s.trim()); } catch (NumberFormatException e) { return java.math.BigDecimal.ZERO; }
    }

    // parses M/D/YYYY -> [day, month, year]
    static int[] parseDate(String s) {
        if (s == null || s.isBlank()) return new int[]{1, 1, 2000};
        try {
            String[] p = s.trim().split("/");
            return new int[]{Integer.parseInt(p[1]), Integer.parseInt(p[0]), Integer.parseInt(p[2])};
        } catch (Exception e) { return new int[]{1, 1, 2000}; }
    }

    static class JsonToSaleRecord implements MapFunction<String, SaleRecord> {
        private final ObjectMapper mapper = new ObjectMapper();
        @Override
        public SaleRecord map(String value) throws Exception {
            return mapper.readValue(value, SaleRecord.class);
        }
    }
}
