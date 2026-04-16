package rotr.streams;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

final class JsonUtil {
  public static final ObjectMapper M = new ObjectMapper();

  static String unitId(String json) {
    try {
      JsonNode n = M.readTree(json);
      return n.path("unitId").asText("");
    } catch (Exception e) {
      return "";
    }
  }

  static int orderTurn(String json) {
    try {
      return M.readTree(json).path("turn").asInt(-1);
    } catch (Exception e) {
      return -1;
    }
  }

  static int sessionTurn(String sessionJson) {
    try {
      return M.readTree(sessionJson).path("turn").asInt(-999);
    } catch (Exception e) {
      return -999;
    }
  }

  static String orderType(String json) {
    try {
      return M.readTree(json).path("orderType").asText("");
    } catch (Exception e) {
      return "";
    }
  }

  static ObjectNode parseObject(String json) throws Exception {
    JsonNode n = M.readTree(json);
    if (!(n instanceof ObjectNode)) {
      throw new IllegalArgumentException("not object");
    }
    return (ObjectNode) n;
  }
}
