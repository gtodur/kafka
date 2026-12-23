package com.kafka.orders;

import java.io.IOException;
import java.io.InputStream;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

// Turns an OrderCreated into an Avro record that follows the schema file. The schema is read from the classpath, so
// which version we publish is just a property (app.avro.schema-resource). No generated classes: a GenericRecord is
// a bag of named fields checked against the schema.
@Component
public class OrderAvro {

	private final Schema schema;

	public OrderAvro(@Value("${app.avro.schema-resource}") String schemaResource) throws IOException {
		try (InputStream in = getClass().getResourceAsStream(schemaResource)) {
			if (in == null) {
				throw new IllegalStateException("Avro schema not found on the classpath: " + schemaResource);
			}
			this.schema = new Schema.Parser().parse(in);
		}
	}

	public GenericRecord toRecord(OrderCreated event) {
		GenericRecord record = new GenericData.Record(schema);
		record.put("orderId", event.orderId());
		record.put("customerId", event.customerId());
		record.put("sku", event.sku());
		record.put("quantity", event.quantity());
		// Only the v2 schema has this field. Putting a field the schema doesn't know would be an error, so check first.
		if (schema.getField("currency") != null) {
			record.put("currency", event.currency() != null ? event.currency() : "EUR");
		}
		// Only the v3 (breaking) schema has this field. Every order is simply tagged "web" for the experiment.
		if (schema.getField("channel") != null) {
			record.put("channel", "web");
		}
		return record;
	}
}
