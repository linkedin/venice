import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;


/**
 * Writes the schemas and the push data of compute-store, the store the end-to-end test runs read compute against,
 * into the directory given: keySchema.avsc, valueSchema.avsc, and data/compute_records.avro with keys "member1" to
 * "member20". tests/e2e.rs derives each member from its number the same way.
 *
 * <p>The value schema has what a compute result schema has to carry over exactly: a string with
 * avro.java.string, a logical type, and a record that one field defines and another only refers to.
 *
 * <pre>java -cp venice-push-job-all.jar ComputeStoreData.java OUTPUT_DIR</pre>
 */
public class ComputeStoreData {
  static final String VALUE_SCHEMA = "{\"type\": \"record\", \"name\": \"Member\","
      + " \"namespace\": \"com.example.compute\", \"fields\": ["
      + "{\"name\": \"name\", \"type\": {\"type\": \"string\", \"avro.java.string\": \"String\"}},"
      + "{\"name\": \"joined\", \"type\": {\"type\": \"int\", \"logicalType\": \"date\"}},"
      + "{\"name\": \"home\", \"type\": {\"type\": \"record\", \"name\": \"Address\", \"fields\": ["
      + "{\"name\": \"city\", \"type\": \"string\", \"default\": \"unknown\"},"
      + "{\"name\": \"kind\", \"type\": {\"type\": \"enum\", \"name\": \"Kind\", \"namespace\": \"com.example.other\","
      + " \"symbols\": [\"HOME\", \"WORK\"]}}]}},"
      + "{\"name\": \"work\", \"type\": [\"null\", \"Address\"], \"default\": null},"
      + "{\"name\": \"embedding\", \"type\": {\"type\": \"array\", \"items\": \"float\"}},"
      + "{\"name\": \"nullable_embedding\", \"type\": [\"null\", {\"type\": \"array\", \"items\": \"float\"}],"
      + " \"default\": null},"
      + "{\"name\": \"tags\", \"type\": {\"type\": \"map\", \"values\": \"string\"}}]}";

  static final int MEMBERS = 20;

  public static void main(String[] args) throws Exception {
    File out = new File(args[0]);
    File data = new File(out, "data");
    if (!data.isDirectory() && !data.mkdirs()) {
      throw new IllegalStateException("cannot create " + data);
    }
    Files.write(new File(out, "keySchema.avsc").toPath(), "\"string\"".getBytes(StandardCharsets.UTF_8));
    Files.write(new File(out, "valueSchema.avsc").toPath(), VALUE_SCHEMA.getBytes(StandardCharsets.UTF_8));

    Schema member = new Schema.Parser().parse(VALUE_SCHEMA);
    Schema address = member.getField("home").schema();
    Schema keyValue = Schema.createRecord("KeyValue", null, "com.example.compute", false);
    keyValue.setFields(
        Arrays.asList(
            new Schema.Field("key", Schema.create(Schema.Type.STRING), null, (Object) null),
            new Schema.Field("value", member, null, (Object) null)));

    try (DataFileWriter<GenericRecord> writer = new DataFileWriter<>(new GenericDatumWriter<>(keyValue))) {
      writer.create(keyValue, new File(data, "compute_records.avro"));
      for (int i = 1; i <= MEMBERS; i++) {
        GenericRecord value = new GenericData.Record(member);
        value.put("name", "member " + i);
        value.put("joined", 19000 + i);
        value.put("home", address(address, "city " + i, "HOME"));
        value.put("work", i % 2 == 1 ? address(address, "office " + i, "WORK") : null);
        value.put("embedding", Arrays.asList((float) i, (float) i + 1, (float) i + 2));
        value.put("nullable_embedding", i % 3 == 0 ? null : Arrays.asList(1.0f, (float) i));
        Map<String, String> tags = new HashMap<>();
        for (int t = 0; t < i % 4; t++) {
          tags.put("t" + t, "v" + t);
        }
        value.put("tags", tags);

        GenericRecord record = new GenericData.Record(keyValue);
        record.put("key", "member" + i);
        record.put("value", value);
        writer.append(record);
      }
    }
  }

  static GenericRecord address(Schema schema, String city, String kind) {
    GenericRecord address = new GenericData.Record(schema);
    address.put("city", city);
    address.put("kind", new GenericData.EnumSymbol(schema.getField("kind").schema(), kind));
    return address;
  }
}
