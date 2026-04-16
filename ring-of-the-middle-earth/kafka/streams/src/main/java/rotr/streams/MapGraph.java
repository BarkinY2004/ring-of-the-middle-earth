package rotr.streams;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Map + graph helpers loaded from classpath map.json (spec Part 1 §2). */
final class MapGraph {
  private static final ObjectMapper M = JsonUtil.M;

  private final Map<String, PathInfo> pathsById = new HashMap<>();
  private final Map<String, Integer> threatByRegion = new HashMap<>();
  private String ringBearerStart = "the-shire";

  MapGraph() {
    try (InputStream in = MapGraph.class.getResourceAsStream("/map.json")) {
      if (in == null) {
        return;
      }
      JsonNode root = M.readTree(in);
      for (JsonNode r : root.path("regions")) {
        String id = r.path("id").asText();
        threatByRegion.put(id, r.path("startThreat").asInt(0));
        if ("RING_BEARER_START".equals(r.path("specialRole").asText())) {
          ringBearerStart = id;
        }
      }
      for (JsonNode p : root.path("paths")) {
        String id = p.path("id").asText();
        pathsById.put(
            id,
            new PathInfo(
                id,
                p.path("from").asText(),
                p.path("to").asText(),
                p.path("cost").asInt(1)));
      }
    } catch (Exception ignored) {
    }
  }

  int threat(String regionId) {
    return threatByRegion.getOrDefault(regionId, 0);
  }

  String ringStart() {
    return ringBearerStart;
  }

  PathInfo path(String pathId) {
    return pathsById.get(pathId);
  }

  /** Ring Bearer true region from route prefix (spec: never on shared topic; derived from route). */
  String syntheticRingRegion(JsonNode unit) {
    if (!"RingBearer".equals(unit.path("class").asText())) {
      return unit.path("region").asText("");
    }
    JsonNode route = unit.path("route");
    int idx = unit.path("routeIdx").asInt(0);
    String cur = ringBearerStart;
    for (int i = 0; i < idx && i < route.size(); i++) {
      String pid = route.get(i).asText();
      PathInfo pi = pathsById.get(pid);
      if (pi == null) {
        return "";
      }
      cur = step(cur, pi);
    }
    return cur;
  }

  private static String step(String cur, PathInfo p) {
    if (p.from.equals(cur)) {
      return p.to;
    }
    if (p.to.equals(cur)) {
      return p.from;
    }
    return cur;
  }

  /** Whether region is an endpoint of pathId. */
  boolean atEndpoint(String region, String pathId) {
    PathInfo p = pathsById.get(pathId);
    if (p == null || region == null || region.isEmpty()) {
      return false;
    }
    return p.from.equals(region) || p.to.equals(region);
  }

  /** Graph hop distance (edges) between two regions. */
  int hopDistance(String from, String to) {
    if (from.equals(to)) {
      return 0;
    }
    record Q(String id, int d) {}
    ArrayList<Q> q = new ArrayList<>();
    q.add(new Q(from, 0));
    Set<String> seen = new HashSet<>();
    seen.add(from);
    int qi = 0;
    while (qi < q.size()) {
      Q cur = q.get(qi++);
      for (PathInfo e : pathsFrom(cur.id)) {
        String nxt = e.other(cur.id);
        if (seen.contains(nxt)) {
          continue;
        }
        int nd = cur.d + 1;
        if (nxt.equals(to)) {
          return nd;
        }
        seen.add(nxt);
        q.add(new Q(nxt, nd));
      }
    }
    return Integer.MAX_VALUE / 4;
  }

  private List<PathInfo> pathsFrom(String region) {
    List<PathInfo> out = new ArrayList<>();
    for (PathInfo p : pathsById.values()) {
      if (p.from.equals(region) || p.to.equals(region)) {
        out.add(p);
      }
    }
    return out;
  }

  /** Whether target is 1 hop from region (attack adjacency). */
  boolean adjacent(String region, String target) {
    return hopDistance(region, target) == 1;
  }

  /**
   * Validates pathIds form a contiguous walk from startRegion. Returns null if ok, else error
   * message.
   */
  String validatePathChain(String startRegion, List<String> pathIds) {
    String cur = startRegion;
    for (String pid : pathIds) {
      PathInfo p = pathsById.get(pid);
      if (p == null) {
        return "INVALID_PATH";
      }
      if (!p.from.equals(cur) && !p.to.equals(cur)) {
        return "INVALID_PATH";
      }
      cur = step(cur, p);
    }
    return null;
  }

  int nazgulProximityCount(
      List<String> routeRegions, org.apache.kafka.streams.state.ReadOnlyKeyValueStore<String, String> units) {
    Set<String> near = new HashSet<>();
    for (String r : routeRegions) {
      collectWithinHops(r, 2, near);
    }
    int cnt = 0;
    try (org.apache.kafka.streams.state.KeyValueIterator<String, String> it = units.all()) {
      while (it.hasNext()) {
        var n = it.next();
        JsonNode u = readJson(n.value);
        if (u == null || !"Nazgul".equals(u.path("class").asText())) {
          continue;
        }
        if (!"ACTIVE".equalsIgnoreCase(u.path("status").asText("ACTIVE"))) {
          continue;
        }
        String reg = u.path("region").asText("");
        if (reg.isEmpty()) {
          continue;
        }
        if (near.contains(reg)) {
          cnt++;
        }
      }
    } catch (Exception e) {
      return 0;
    }
    return cnt;
  }

  /** Regions within maxHops edge traversals from start (matches Go RegionsWithinHops). */
  private void collectWithinHops(String start, int maxHops, Set<String> acc) {
    acc.add(start);
    List<String> frontier = new ArrayList<>();
    frontier.add(start);
    for (int hop = 0; hop < maxHops; hop++) {
      List<String> next = new ArrayList<>();
      for (String r : frontier) {
        for (PathInfo p : pathsFrom(r)) {
          String nxt = p.other(r);
          if (acc.add(nxt)) {
            next.add(nxt);
          }
        }
      }
      frontier = next;
    }
  }

  static JsonNode readJson(String raw) {
    if (raw == null || raw.isBlank()) {
      return null;
    }
    try {
      return M.readTree(raw);
    } catch (Exception e) {
      return null;
    }
  }

  static final class PathInfo {
    final String id;
    final String from;
    final String to;
    final int cost;

    PathInfo(String id, String from, String to, int cost) {
      this.id = id;
      this.from = from;
      this.to = to;
      this.cost = cost;
    }

    String other(String endpoint) {
      if (from.equals(endpoint)) {
        return to;
      }
      return from;
    }
  }
}
