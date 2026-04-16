package rotr.streams;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;

/** Converts Schema Registry / Avro {@link OrderSubmitted} records to the JSON used by {@link OrderValidateTransformer}. */
final class AvroConverters {

  static String orderSubmittedToJson(GenericRecord rec) throws Exception {
    ObjectNode o = JsonUtil.M.createObjectNode();
    o.put("playerId", utf8(rec.get("playerId")));
    o.put("unitId", utf8(rec.get("unitId")));
    o.put("orderType", utf8(rec.get("orderType")));
    o.set("payload", JsonUtil.M.nullNode());
    o.put("turn", toInt(rec.get("turn")));
    o.put("timestamp", toLong(rec.get("timestamp")));
    return JsonUtil.M.writeValueAsString(o);
  }

  private static String utf8(Object v) {
    if (v == null) {
      return "";
    }
    if (v instanceof Utf8 u) {
      return u.toString();
    }
    return v.toString();
  }

  private static int toInt(Object v) {
    if (v == null) {
      return -1;
    }
    if (v instanceof Integer i) {
      return i;
    }
    if (v instanceof Long l) {
      return l.intValue();
    }
    return Integer.parseInt(v.toString());
  }

  private static long toLong(Object v) {
    if (v == null) {
      return 0L;
    }
    if (v instanceof Long l) {
      return l;
    }
    if (v instanceof Integer i) {
      return i.longValue();
    }
    return Long.parseLong(v.toString());
  }
}
