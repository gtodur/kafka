package com.kafka.notification;

import org.apache.avro.generic.GenericRecord;

// This service's own view of the order.created event: just the fields it uses. The wire format is Avro, and the
// registry supplies the writer's schema, so this copy only has to know the field NAMES it reads.
public record OrderCreated(String orderId, String customerId, String sku, int quantity, String currency) {

	// Reads by field name. If the producer adds a field (a compatible change), this code keeps working untouched.
	public static OrderCreated from(GenericRecord record) {
		return new OrderCreated(
				record.get("orderId").toString(),
				record.get("customerId").toString(),
				record.get("sku").toString(),
				(Integer) record.get("quantity"),
				currencyOf(record));
	}

	// Step 6b: this service ADOPTS the new field. Messages written with the v1 schema have no "currency" at all, and a
	// GenericRecord only holds the writer's fields, so we apply the default ourselves. (With generated classes and a
	// reader schema, Avro would fill the default in for us.)
	private static String currencyOf(GenericRecord record) {
		return record.getSchema().getField("currency") != null ? record.get("currency").toString() : "EUR";
	}
}
