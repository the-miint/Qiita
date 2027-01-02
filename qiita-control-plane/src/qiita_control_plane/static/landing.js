(function () {
  // Flip each status pill to reflect the corresponding entry in
  // /health.services. The landing page renders fully before this
  // runs, so a /health that hangs or 500s leaves the pills in
  // their initial "checking…" state instead of taking down the
  // page itself.
  //
  // The three pill IDs are pinned by qiita_control_plane.health's
  // _KEY_CP / _KEY_CO / _KEY_DP constants. Adding a fourth service
  // would extend both sides (the dict key on the CP and the pill
  // here); renaming a key is a breaking contract that needs a
  // template change alongside.
  var SERVICES = ["cp", "co", "dp"];

  // The health path comes from the page: the template sets it on this
  // script's tag from root_paths.HEALTH_PATH.
  var healthPath = document.currentScript.getAttribute("data-health-path");

  function findBadge(key) {
    return document.getElementById("status-badge-" + key);
  }

  // The pill's words come from the page, in its language: one
  // <template id="status-text-<status>"> per HealthStatus value and one
  // for "unknown" (qiita_control_plane.pages.landing).
  function statusText(status) {
    var template =
      document.getElementById("status-text-" + status) ||
      document.getElementById("status-text-unknown");
    return template.content.cloneNode(true);
  }

  function setBadge(badge, klass, status) {
    badge.classList.remove("status-unknown", "status-ok", "status-bad");
    badge.classList.add(klass);
    badge.replaceChildren(statusText(status));
  }

  // Map a per-service status string to a pill class + status word. The
  // alphabet (ok / degraded / unreachable / unconfigured) is pinned
  // on the wire by the HealthResponse / HealthStatus enum on the
  // CP side; adding a new value there requires a matching case
  // here. Unknown values fall through to the "bad" class and the
  // "unknown" word so a contract drift surfaces as visible failure
  // rather than silent success.
  function pillFor(status) {
    if (status === "ok") return ["status-ok", "ok"];
    if (status === "unconfigured") return ["status-unknown", "unconfigured"];
    if (status === "degraded") return ["status-bad", "degraded"];
    if (status === "unreachable") return ["status-bad", "unreachable"];
    return ["status-bad", "unknown"];
  }

  function applyServices(services) {
    SERVICES.forEach(function (key) {
      var badge = findBadge(key);
      if (!badge) return;
      var pair = pillFor(services[key]);
      setBadge(badge, pair[0], pair[1]);
    });
  }

  function markAllUnreachable() {
    SERVICES.forEach(function (key) {
      var badge = findBadge(key);
      if (badge) setBadge(badge, "status-bad", "unreachable");
    });
  }

  fetch(healthPath, { headers: { Accept: "application/json" } })
    .then(function (res) {
      if (!res.ok) throw new Error("status " + res.status);
      return res.json();
    })
    .then(function (data) {
      if (data && data.services && typeof data.services === "object") {
        applyServices(data.services);
        return;
      }
      // Pre-aggregate /health (legacy shape, just `status`). Show
      // every pill in the aggregate state so the page doesn't sit
      // in "checking…" forever; an operator updating a deploy can
      // tell from this that the CP is alive but the new shape
      // hasn't rolled out yet.
      var legacy = pillFor(data && data.status === "ok" ? "ok" : "degraded");
      SERVICES.forEach(function (key) {
        var badge = findBadge(key);
        if (badge) setBadge(badge, legacy[0], legacy[1]);
      });
    })
    .catch(function () {
      markAllUnreachable();
    });
})();
