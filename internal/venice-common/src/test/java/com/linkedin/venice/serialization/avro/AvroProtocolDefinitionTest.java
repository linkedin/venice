package com.linkedin.venice.serialization.avro;

import static com.linkedin.venice.serialization.avro.AvroProtocolDefinition.KAFKA_MESSAGE_ENVELOPE;
import static com.linkedin.venice.serialization.avro.AvroProtocolDefinition.SERVER_ADMIN_RESPONSE;

import com.linkedin.venice.serializer.SerializerDeserializerFactory;
import com.linkedin.venice.utils.Utils;
import java.io.IOException;
import java.util.List;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericRecordBuilder;
import org.testng.Assert;
import org.testng.annotations.Test;


public class AvroProtocolDefinitionTest {
  private static final String METADATA_DISABLE_FIELD = "storeMetaSystemStoreExplicitlyDisabled";

  @Test
  public void testGetSerializer() {
    Assert.assertNotNull(KAFKA_MESSAGE_ENVELOPE.getSerializer());
    Assert.assertNotNull(SERVER_ADMIN_RESPONSE.getSerializer());
  }

  @Test
  public void testStoreMetaValueV51V52WireCompatibility() throws IOException {
    Schema v51 = Utils.getSchemaFromResource("avro/StoreMetaValue/v51/StoreMetaValue.avsc");
    Schema v52 = Utils.getSchemaFromResource("avro/StoreMetaValue/v52/StoreMetaValue.avsc");

    GenericRecord upgraded = readStoreProperties(v51, v52, storeProperties(v51).build());
    Assert.assertEquals(upgraded.get(METADATA_DISABLE_FIELD), false);

    GenericRecord older = readStoreProperties(v52, v51, storeProperties(v52).set(METADATA_DISABLE_FIELD, true).build());
    Assert.assertNull(older.getSchema().getField(METADATA_DISABLE_FIELD));

    for (GenericRecord properties: List.of(upgraded, older)) {
      Assert.assertEquals(properties.get("owner").toString(), "test-owner");
      Assert.assertEquals(properties.get("activeActiveReplicationEnabled"), true);
    }
  }

  private static GenericRecordBuilder storeProperties(Schema schema) {
    Schema properties = schema.getField("storeProperties").schema().getTypes().get(1);
    return new GenericRecordBuilder(properties).set("name", "test-store")
        .set("owner", "test-owner")
        .set("createdTime", 1L)
        .set("activeActiveReplicationEnabled", true);
  }

  private static GenericRecord readStoreProperties(Schema writer, Schema reader, GenericRecord properties) {
    GenericRecord value = new GenericRecordBuilder(writer).set("storeProperties", properties).build();
    byte[] bytes = SerializerDeserializerFactory.getAvroGenericSerializer(writer).serialize(value);
    return (GenericRecord) SerializerDeserializerFactory.<GenericRecord>getAvroGenericDeserializer(writer, reader)
        .deserialize(bytes)
        .get("storeProperties");
  }
}
