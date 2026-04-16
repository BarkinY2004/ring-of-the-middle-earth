const params = new URLSearchParams(window.location.search);
const side = params.get("side") === "dark" ? "dark" : "light";
const playerId = params.get("playerId") || (side === "dark" ? "dark" : "light");

const api = (path, opts) => fetch(path, opts);

const log = (el, obj) => {
  el.textContent = typeof obj === "string" ? obj : JSON.stringify(obj, null, 2);
};

document.getElementById("btn-start").onclick = async () => {
  const res = await api("/game/start", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ lightPlayerId: "light", darkPlayerId: "dark" }),
  });
  log(document.getElementById("out"), await res.json());
};

document.getElementById("btn-state").onclick = async () => {
  const res = await api("/game/state?side=" + encodeURIComponent(side));
  log(document.getElementById("out"), await res.json());
};

document.getElementById("btn-end-turn").onclick = async () => {
  const res = await api("/game/end-turn", { method: "POST" });
  log(document.getElementById("out"), await res.json());
};

document.getElementById("btn-order").onclick = async () => {
  const raw = document.getElementById("order-json").value;
  const res = await api("/order", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: raw,
  });
  const txt = await res.text();
  log(document.getElementById("out"), { status: res.status, body: txt });
};

document.getElementById("btn-available").onclick = async () => {
  const uid = document.getElementById("unit-id").value || "ring-bearer";
  const res = await api(
    "/orders/available?unitId=" + encodeURIComponent(uid) + "&playerId=" + encodeURIComponent(playerId)
  );
  log(document.getElementById("out"), await res.json());
};

document.getElementById("btn-routes").onclick = async () => {
  if (side === "dark") {
    log(document.getElementById("out"), "Route analysis is Light-only.");
    return;
  }
  const res = await api("/analysis/routes?side=light");
  log(document.getElementById("out"), await res.json());
};

document.getElementById("btn-intercept").onclick = async () => {
  if (side !== "dark") {
    log(document.getElementById("out"), "Intercept analysis is Dark-only.");
    return;
  }
  const res = await api("/analysis/intercept?side=dark");
  log(document.getElementById("out"), await res.json());
};

const es = new EventSource("/events?side=" + encodeURIComponent(side));
es.onmessage = (e) => {
  const pre = document.getElementById("sse-log");
  pre.textContent = (pre.textContent + "\n" + e.data).slice(-8000);
};
es.addEventListener("WorldStateSnapshot", (e) => {
  const pre = document.getElementById("sse-log");
  pre.textContent = (pre.textContent + "\n[snapshot] " + e.data).slice(-8000);
});
es.onerror = () => {
  const pre = document.getElementById("sse-log");
  pre.textContent += "\n[sse error]";
};
