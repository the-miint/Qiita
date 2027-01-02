(function () {
  // The idle warning of a page rendered for a browser session. The server ends
  // a session that has not been used for the idle limit; it reads the last use
  // from a timestamp that trails the latest request by up to the slack. So the
  // earliest the server can refuse is (page render - slack + limit), and the
  // warning comes `lead` seconds before that. The three values come from the
  // server's constants, on this script's tag (pages/rendering.py).
  //
  // The warning is a modal alert dialog (W3C APG, "Alert and Message Dialogs
  // Pattern" and "Dialog (Modal) Pattern"): while it shows, the rest of the page
  // is inert and dimmed (app.css), and Tab and Shift+Tab stay inside it. Escape
  // does what "Stay signed in" does. "Close" closes it without keeping the
  // session: it stays closed until the session check at the limit. When it
  // closes, the focus goes back to where it was. The keys are read on the
  // document while it shows, so they work wherever the focus is (a click on the
  // dialog's text moves it to the body).
  //
  // A request a page script makes without the refresh header counts as the
  // user's activity on the server, as a page load does (`records_use` in
  // auth/browser_session.py). When a script has put such a request's answer in
  // place, it dispatches `qiita-session-used` on the document with `detail.sent`,
  // the time it sent the request, and the warning is scheduled from then, as from
  // a page load (`schedule`). Only an answer put in place counts: a request
  // aborted or answered otherwise may not have reached the server, and scheduling
  // from it would promise time the server does not give; not counting it only
  // brings the warning earlier.
  var script = document.currentScript;
  var limit = Number(script.getAttribute("data-idle-limit-seconds")) * 1000;
  var slack = Number(script.getAttribute("data-idle-slack-seconds")) * 1000;
  var lead = Number(script.getAttribute("data-idle-warning-lead-seconds")) * 1000;
  var csrfHeader = script.getAttribute("data-csrf-header");
  var refreshHeader = script.getAttribute("data-refresh-header");
  var whoamiUrl = script.getAttribute("data-whoami-url");

  var warning = document.getElementById("idle-warning");
  var expired = document.getElementById("idle-expired");
  var form = document.getElementById("idle-warning-form");
  var close = document.getElementById("idle-warning-close");
  if (!warning || !expired || !form || !close || !(limit > 0)) return;

  var warnAt = 0;
  var expireAt = 0;
  var checking = false;
  // "Close" closed the warning; it is not shown again before the session check.
  var dismissed = false;
  // What had the focus when the warning opened, and the elements it made inert.
  var returnFocus = null;
  var madeInert = [];
  // Once the page shows the session as ended it stays so: an answer that arrives
  // later (an in-flight check, a "Stay signed in" post) changes nothing.
  var ended = false;
  // How many times `schedule` has run. A session check notes it when it starts.
  // If `schedule` runs again before the check answers (a "Stay signed in" post
  // succeeded meanwhile), the answer describes the session before that use, so
  // the check drops it.
  var generation = 0;
  // A "Stay signed in" post is waiting for its answer; another submit (a second
  // Escape, a held Escape's repeats, a second click) sends nothing until it ends.
  var posting = false;

  // `from` is when the server last recorded the session's use, at the latest.
  function schedule(from) {
    if (ended) return;
    generation += 1;
    expireAt = from - slack + limit;
    warnAt = expireAt - lead;
    dismissed = false;
    closeWarning();
  }

  function showExpired() {
    ended = true;
    closeWarning();
    expired.hidden = false;
    window.clearInterval(timer);
  }

  function showWarning() {
    if (ended || dismissed || !warning.hidden) return;
    returnFocus = document.activeElement;
    madeInert = [];
    var siblings = document.body.children;
    for (var i = 0; i < siblings.length; i++) {
      var element = siblings[i];
      if (element === warning || element.tagName === "SCRIPT" || element.inert) continue;
      element.inert = true;
      madeInert.push(element);
    }
    warning.hidden = false;
    document.addEventListener("keydown", onKeydown, true);
    var button = form.querySelector("button[type=submit]");
    if (button) button.focus();
  }

  // Hides the warning, if it shows, and gives the page back its focus.
  function closeWarning() {
    if (warning.hidden) return;
    warning.hidden = true;
    document.removeEventListener("keydown", onKeydown, true);
    madeInert.forEach(function (element) {
      element.inert = false;
    });
    madeInert = [];
    var back = returnFocus;
    returnFocus = null;
    if (back && back !== document.body && document.contains(back)) {
      back.focus();
    } else {
      var main = document.getElementById("main");
      if (main) main.focus();
    }
  }

  function tabbables() {
    return Array.prototype.filter.call(
      warning.querySelectorAll("a[href], button, input:not([type=hidden]), select, textarea"),
      function (element) {
        return !element.disabled;
      }
    );
  }

  function onKeydown(event) {
    if (event.key === "Escape") {
      event.preventDefault();
      // A repeat comes from a key held down since before, such as one pressed
      // before the warning showed; only a new press keeps the session.
      if (!event.repeat) form.requestSubmit();
      return;
    }
    if (event.key !== "Tab") return;
    var stops = tabbables();
    if (stops.length === 0) return;
    var first = stops[0];
    var last = stops[stops.length - 1];
    var inside = warning.contains(document.activeElement);
    if (event.shiftKey && (!inside || document.activeElement === first)) {
      event.preventDefault();
      last.focus();
    } else if (!event.shiftKey && (!inside || document.activeElement === last)) {
      event.preventDefault();
      first.focus();
    }
  }

  close.addEventListener("click", function () {
    dismissed = true;
    closeWarning();
  });

  function csrfValue() {
    return form.querySelector("input[type=hidden]").value;
  }

  function checkAgainLater() {
    if (ended) return;
    expireAt = Date.now() + slack;
    dismissed = false;
    showWarning();
  }

  // At the limit, ask the server whether the session still lives before saying
  // it ended: another tab of the same session may have kept it alive. The
  // refresh header keeps this check from counting as activity. The session has
  // ended when whoami answers 401, or 200 for a caller that is not a signed-in
  // human (the cookie no longer counts); any other answer (a restart's 502, a
  // 429) or none keeps the warning, and the check repeats after `slack`. One
  // check runs at a time; its answer counts only if nothing was scheduled since
  // it started (`generation`).
  function checkSession() {
    if (checking || ended) return;
    checking = true;
    var started = generation;
    function current() {
      return started === generation;
    }
    var headers = {};
    headers[csrfHeader] = csrfValue();
    headers[refreshHeader] = "1";
    fetch(whoamiUrl, { headers: headers, credentials: "same-origin" })
      .then(function (response) {
        if (!current()) return;
        if (response.status === 401) return showExpired();
        if (response.status !== 200) return checkAgainLater();
        return response.json().then(function (body) {
          if (!current()) return;
          if (body && body.kind === "human") {
            checkAgainLater();
          } else {
            showExpired();
          }
        });
      })
      .catch(function () {
        if (current()) checkAgainLater();
      })
      .then(function () {
        checking = false;
      });
  }

  function tick() {
    var now = Date.now();
    if (checking || ended) return;
    if (now >= expireAt) {
      checkSession();
    } else if (now >= warnAt) {
      showWarning();
    }
  }

  // "Stay signed in" posts the form in the background, with the CSRF value in
  // the header as well; the server answers 204 while the session lives, and 401
  // once it has ended while the browser still sends that session's cookie, else
  // the 403 page (`session_ended` in pages/session.py). On any other answer, or
  // none, the session check decides.
  form.addEventListener("submit", function (event) {
    event.preventDefault();
    if (ended || posting) return;
    posting = true;
    var body = new URLSearchParams(new FormData(form));
    var headers = {};
    headers[csrfHeader] = csrfValue();
    var sent = Date.now();
    fetch(form.action, {
      method: "POST",
      body: body,
      headers: headers,
      credentials: "same-origin",
    })
      .then(function (response) {
        if (response.status === 204) {
          schedule(sent);
        } else if (response.status === 401) {
          showExpired();
        } else {
          checkSession();
        }
      })
      .catch(function () {
        checkSession();
      })
      .then(function () {
        posting = false;
      });
  });

  document.addEventListener("qiita-session-used", function (event) {
    var sent = event.detail ? Number(event.detail.sent) : NaN;
    if (!(sent > 0)) throw new Error("qiita-session-used without a detail.sent time");
    schedule(sent);
  });

  schedule(Date.now());
  // A check every second, rather than one timer, so a tab the browser throttled
  // catches up when it runs again.
  var timer = window.setInterval(tick, 1000);
})();
