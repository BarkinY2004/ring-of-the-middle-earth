package rotr.streams;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Transformer;
import org.apache.kafka.streams.processor.ProcessorContext;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;

/**
 * Topology 1 rules (spec §11) + Topology 2 routeRiskScore (§12), using global stores populated from
 * game.session and game.events.* topics.
 */
final class OrderValidateTransformer implements Transformer<String, String, KeyValue<String, String>> {
  static final String STORE_SESSION = "g-session";
  static final String STORE_UNITS = "g-units";
  static final String STORE_PATHS = "g-paths";
  static final String STORE_REGIONS = "g-regions";
  static final String STORE_DEDUP = "dedup-store";

  private final MapGraph map = new MapGraph();
  private ProcessorContext context;
  private KeyValueStore<String, String> dedup;

  @Override
  @SuppressWarnings("deprecation")
  public void init(ProcessorContext context) {
    this.context = context;
    this.dedup = context.getStateStore(STORE_DEDUP);
  }

  @Override
  public KeyValue<String, String> transform(String unitId, String orderJson) {
    if (orderJson == null || orderJson.isBlank()) {
      return dlqKv(unitId, "EMPTY_ORDER", orderJson);
    }
    ReadOnlyKeyValueStore<String, String> session = context.getStateStore(STORE_SESSION);
    ReadOnlyKeyValueStore<String, String> units = context.getStateStore(STORE_UNITS);
    ReadOnlyKeyValueStore<String, String> paths = context.getStateStore(STORE_PATHS);
    ReadOnlyKeyValueStore<String, String> regions = context.getStateStore(STORE_REGIONS);

    String sessionJson = session.get("state");
    if (sessionJson == null || sessionJson.isBlank()) {
      sessionJson = "{\"turn\":1}";
    }
    int curTurn = JsonUtil.sessionTurn(sessionJson);
    int ot = JsonUtil.orderTurn(orderJson);
    if (curTurn != -999 && ot != curTurn) {
      return dlqKv(unitId, "WRONG_TURN", orderJson);
    }

    JsonNode order;
    try {
      order = JsonUtil.M.readTree(orderJson);
    } catch (Exception e) {
      return dlqKv(unitId, "INTERNAL", orderJson);
    }

    String playerId = order.path("playerId").asText("");
    String uid = order.path("unitId").asText(unitId);
    String unitJson = units.get(uid);
    if (unitJson == null || unitJson.isBlank()) {
      return dlqKv(unitId, "NOT_YOUR_UNIT", orderJson);
    }
    JsonNode unit = MapGraph.readJson(unitJson);
    if (unit == null) {
      return dlqKv(unitId, "NOT_YOUR_UNIT", orderJson);
    }

    String notYour = notYourUnit(sessionJson, playerId, unit);
    if (notYour != null) {
      return dlqKv(unitId, notYour, orderJson);
    }

    String type = order.path("orderType").asText("").toUpperCase().replace('-', '_');
    String err =
        switch (type) {
          case "MAIA_ABILITY" -> validateMaia(order, unit, paths);
          case "BLOCK_PATH", "SEARCH_PATH" -> validatePathEndpoint(order, unit, paths);
          case "ATTACK_REGION" -> validateAttack(order, unit, regions);
          case "ASSIGN_ROUTE", "REDIRECT_UNIT" -> validateRouteOrders(order, unit, paths);
          default -> null;
        };
    if (err != null) {
      return dlqKv(unitId, err, orderJson);
    }

    String dedupKey = ot + ":" + uid;
    if (dedup.get(dedupKey) != null) {
      return dlqKv(unitId, "DUPLICATE_UNIT_ORDER", orderJson);
    }
    dedup.put(dedupKey, "1");

    ObjectNode out = (ObjectNode) order.deepCopy();
    if ("ASSIGN_ROUTE".equals(type) || "REDIRECT_UNIT".equals(type)) {
      int risk = scoreRoute(out, unit, paths, units, regions);
      out.put("routeRiskScore", risk);
    } else {
      out.putNull("routeRiskScore");
    }
    try {
      return KeyValue.pair(unitId, JsonUtil.M.writeValueAsString(out));
    } catch (JsonProcessingException e) {
      return dlqKv(unitId, "INTERNAL", orderJson);
    }
  }

  private static KeyValue<String, String> dlqKv(String unitId, String code, String raw) {
    try {
      return KeyValue.pair(
          unitId == null ? "" : unitId,
          "DLQ:"
              + JsonUtil.M.writeValueAsString(
                  java.util.Map.of("errorCode", code, "rawPayload", raw == null ? "" : raw)));
    } catch (Exception e) {
      return KeyValue.pair(unitId == null ? "" : unitId, "DLQ:{\"errorCode\":\"" + code + "\"}");
    }
  }

  private static String notYourUnit(String sessionJson, String playerId, JsonNode unit) {
    JsonNode s;
    try {
      s = JsonUtil.M.readTree(sessionJson);
    } catch (Exception e) {
      return null;
    }
    String light = s.path("lightPlayerId").asText("");
    String dark = s.path("darkPlayerId").asText("");
    if (light.isEmpty() && dark.isEmpty()) {
      return null;
    }
    String side = unit.path("side").asText("");
    boolean okLight = playerId.equals(light) && "FREE_PEOPLES".equals(side);
    boolean okDark = playerId.equals(dark) && "SHADOW".equals(side);
    if (okLight || okDark) {
      return null;
    }
    return "NOT_YOUR_UNIT";
  }

  private String validateMaia(JsonNode order, JsonNode unit, ReadOnlyKeyValueStore<String, String> paths) {
    if (!"Maia".equals(unit.path("class").asText())) {
      return null;
    }
    if (unit.path("cooldown").asInt(0) > 0) {
      return "ABILITY_ON_COOLDOWN";
    }
    String pid = order.path("targetPathId").asText("");
    if (pid.isEmpty()) {
      return "UNIT_NOT_ADJACENT";
    }
    String reg = map.syntheticRingRegion(unit);
    if (reg.isEmpty() && !"RingBearer".equals(unit.path("class").asText())) {
      reg = unit.path("region").asText("");
    }
    if (!map.atEndpoint(reg, pid)) {
      return "UNIT_NOT_ADJACENT";
    }
    String pjson = paths.get(pid);
    if (pjson == null) {
      return "UNIT_NOT_ADJACENT";
    }
    return null;
  }

  private String validatePathEndpoint(
      JsonNode order, JsonNode unit, ReadOnlyKeyValueStore<String, String> paths) {
    String pid = order.path("pathId").asText("");
    if (pid.isEmpty()) {
      return "UNIT_NOT_ADJACENT";
    }
    String reg = map.syntheticRingRegion(unit);
    if (reg.isEmpty() && !"RingBearer".equals(unit.path("class").asText())) {
      reg = unit.path("region").asText("");
    }
    if (!map.atEndpoint(reg, pid)) {
      return "UNIT_NOT_ADJACENT";
    }
    if (paths.get(pid) == null) {
      return "UNIT_NOT_ADJACENT";
    }
    return null;
  }

  private String validateAttack(
      JsonNode order, JsonNode unit, ReadOnlyKeyValueStore<String, String> regions) {
    String target = order.path("targetRegion").asText("");
    if (target.isEmpty()) {
      return "INVALID_TARGET";
    }
    String reg = unit.path("region").asText("");
    if ("RingBearer".equals(unit.path("class").asText())) {
      return "INVALID_TARGET";
    }
    if (reg.isEmpty() || !map.adjacent(reg, target)) {
      return "INVALID_TARGET";
    }
    String rjson = regions.get(target);
    if (rjson == null) {
      return "INVALID_TARGET";
    }
    JsonNode r = MapGraph.readJson(rjson);
    if (r == null) {
      return "INVALID_TARGET";
    }
    String atkSide = unit.path("side").asText("");
    String ctrl = r.path("controlledBy").asText("");
    if (atkSide.equals(ctrl)) {
      return "INVALID_TARGET";
    }
    return null;
  }

  private String validateRouteOrders(JsonNode order, JsonNode unit, ReadOnlyKeyValueStore<String, String> paths) {
    List<String> pids = new ArrayList<>();
    if (order.has("pathIds")) {
      for (JsonNode n : order.path("pathIds")) {
        pids.add(n.asText());
      }
    } else if (order.has("newPathIds")) {
      for (JsonNode n : order.path("newPathIds")) {
        pids.add(n.asText());
      }
    }
    if (pids.isEmpty()) {
      return null;
    }
    String start;
    if ("RingBearer".equals(unit.path("class").asText())) {
      start = map.syntheticRingRegion(unit);
      if (start.isEmpty()) {
        start = map.ringStart();
      }
    } else {
      start = unit.path("region").asText("");
    }
    if (start.isEmpty()) {
      return "INVALID_PATH";
    }
    String chainErr = map.validatePathChain(start, pids);
    if (chainErr != null) {
      return chainErr;
    }
    for (String pid : pids) {
      String st = pathStatus(paths, pid);
      if ("BLOCKED".equalsIgnoreCase(st)) {
        return "PATH_BLOCKED";
      }
    }
    return null;
  }

  private static String pathStatus(ReadOnlyKeyValueStore<String, String> paths, String pathId) {
    String raw = paths.get(pathId);
    JsonNode p = MapGraph.readJson(raw);
    if (p == null) {
      return "OPEN";
    }
    return p.path("status").asText("OPEN");
  }

  private int scoreRoute(
      ObjectNode order,
      JsonNode unitSnap,
      ReadOnlyKeyValueStore<String, String> paths,
      ReadOnlyKeyValueStore<String, String> units,
      ReadOnlyKeyValueStore<String, String> regions) {
    List<String> pids = new ArrayList<>();
    if (order.has("pathIds")) {
      for (JsonNode n : order.path("pathIds")) {
        pids.add(n.asText());
      }
    } else if (order.has("newPathIds")) {
      for (JsonNode n : order.path("newPathIds")) {
        pids.add(n.asText());
      }
    }
    if (pids.isEmpty()) {
      return 0;
    }
    String start;
    if ("RingBearer".equals(unitSnap.path("class").asText())) {
      start = map.syntheticRingRegion(unitSnap);
      if (start.isEmpty()) {
        start = map.ringStart();
      }
    } else {
      start = unitSnap.path("region").asText("");
    }
    if (start.isEmpty()) {
      return 0;
    }
    List<String> regionsVisited = new ArrayList<>();
    regionsVisited.add(start);
    String cur = start;
    for (String pid : pids) {
      MapGraph.PathInfo pi = map.path(pid);
      if (pi == null) {
        continue;
      }
      cur = step(cur, pi);
      regionsVisited.add(cur);
    }
    int sumThreat = 0;
    java.util.Set<String> seenDest = new java.util.HashSet<>();
    for (int i = 1; i < regionsVisited.size(); i++) {
      String dest = regionsVisited.get(i);
      if (!seenDest.add(dest)) {
        continue;
      }
      sumThreat += liveThreat(regions, dest);
    }
    int sumSurv = 0;
    int threatened = 0;
    int blocked = 0;
    for (String pid : pids) {
      String raw = paths.get(pid);
      JsonNode p = MapGraph.readJson(raw);
      int surv = p == null ? 0 : p.path("surveillanceLevel").asInt(0);
      sumSurv += surv;
      String st = p == null ? "OPEN" : p.path("status").asText("OPEN");
      if ("THREATENED".equalsIgnoreCase(st)) {
        threatened++;
      } else if ("BLOCKED".equalsIgnoreCase(st)) {
        blocked++;
      }
    }
    int npc = map.nazgulProximityCount(regionsVisited, units);
    return sumThreat + sumSurv * 3 + threatened * 2 + blocked * 5 + npc * 2;
  }

  private int liveThreat(ReadOnlyKeyValueStore<String, String> regions, String regionId) {
    String raw = regions.get(regionId);
    JsonNode r = MapGraph.readJson(raw);
    if (r != null && r.has("threatLevel")) {
      return r.path("threatLevel").asInt(map.threat(regionId));
    }
    return map.threat(regionId);
  }

  private static String step(String cur, MapGraph.PathInfo pi) {
    if (pi.from.equals(cur)) {
      return pi.to;
    }
    if (pi.to.equals(cur)) {
      return pi.from;
    }
    return cur;
  }

  @Override
  public void close() {}
}
