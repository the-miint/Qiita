(function () {
  // The idle warning of a page rendered for a browser session. The server ends
  // a session that has not been used for the idle limit; it reads the last use
  // from a timestamp that trails the latest request by up to the slack. So the
  // earliest the server can refuse is (page render - slack + limit), and the
  // warning comes `lead` seconds before that. The three values come from the
  // server's constants, on this script's tag (pages/rendering.py).
  var script = document.currentScript;
  var limit = Number(script.getAttribute("data-idle-limit-seconds")) * 1000;
  var slack = Number(script.getAttribute("data-idle-slack-seconds")) * 1000;
  var lead = Number(script.getAttribute("data-idle-warning-lead-seconds")) * 1000;
  var csrfHeader = script.getAttribute("data-csrf-header");

  var warning = document.getElementById("idle-warning");
  var expired = document.getElementById("idle-expired");
  var form = document.getElementById("idle-warning-form");
  if (!warning || !expired || !form || !(limit > 0)) return;

  var warnAt = 0;
  var expireAt = 0;

  // `from` is when the server last recorded the session's use, at the latest.
  function schedule(from) {
    expireAt = from - slack + limit;
    warnAt = expireAt - lead;
    warning.hidden = true;
  }

  function showExpired() {
    warning.hidden = true;
    expired.hidden = false;
    window.clearInterval(timer);
  }

  function tick() {
    var now = Date.now();
    if (now >= expireAt) {
      showExpired();
    } else if (now >= warnAt && warning.hidden) {
      warning.hidden = false;
      var button = form.querySelector("button");
      if (button) button.focus();
    }
  }

  // "Stay signed in" posts the form in the background, with the CSRF value in
  // the header as well; the server answers 204 while the session lives.
  form.addEventListener("submit", function (event) {
    event.preventDefault();
    var body = new URLSearchParams(new FormData(form));
    var headers = {};
    headers[csrfHeader] = body.get(form.querySelector("input[type=hidden]").name);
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
        } else {
          showExpired();
        }
      })
      .catch(function () {
        showExpired();
      });
  });

  schedule(Date.now());
  // A check every second, rather than one timer, so a tab the browser throttled
  // catches up when it runs again.
  var timer = window.setInterval(tick, 1000);
})();
