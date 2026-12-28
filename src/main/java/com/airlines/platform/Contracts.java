package com.airlines.platform;

import java.io.IOException;
import java.io.InputStream;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.springframework.core.io.ClassPathResource;

public final class Contracts {
    private static final ConcurrentMap<String, Schema> SCHEMAS = new ConcurrentHashMap<>();

    private Contracts() {}

    public static Schema schema(String name) {
        return SCHEMAS.computeIfAbsent(name, Contracts::loadSchema);
    }

    private static Schema loadSchema(String name) {
        try (InputStream input = new ClassPathResource("avro/" + name + ".avsc").getInputStream()) {
            return new Schema.Parser().parse(input);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot load Avro schema " + name, e);
        }
    }

    public static GenericRecord record(String name, Map<String, ?> fields) {
        GenericRecord record = new GenericData.Record(schema(name));
        fields.forEach(record::put);
        return record;
    }
}
