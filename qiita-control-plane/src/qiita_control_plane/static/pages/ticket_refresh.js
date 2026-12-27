(function () {
  // Reads the ticket page's status-and-steps block again from its fragment route
  // and puts it in place. The server decides the delay before each read and puts
  // it on the block (`data-refresh-seconds`, from its refresh constants); a block
  // without it is in a terminal state, and the refresh stops. Every read sends the
  // refresh header, so it does not count as the user's activity. A read answered
  // with a redirect (the session ended or must accept the terms) reloads the page,
  // which then follows it; the fetch itself does not follow it. A change of the
  // block's signature is announced through the polite live region.
  var script = document.currentScript;
  var refreshHeader = script.getAttribute("data-refresh-header");
  var block = document.getElementById("ticket-status");
  var pause = document.getElementById("refresh-pause");
  var problem = document.getElementById("refresh-problem");
  var live = document.getElementById("live");
  if (!block || !pause || !problem) return;

  var timer = null;
  var paused = false;

  function delay() {
    var seconds = Number(block.getAttribute("data-refresh-seconds"));
    return seconds > 0 ? seconds * 1000 : null;
  }

  function stop() {
    window.clearTimeout(timer);
    pause.hidden = true;
  }

  function schedule() {
    window.clearTimeout(timer);
    var wait = delay();
    if (wait === null) return stop();
    if (!paused) timer = window.setTimeout(read, wait);
  }

  function failed() {
    problem.textContent = problem.getAttribute("data-text-failed");
    schedule();
  }

  function read() {
    var headers = {};
    headers[refreshHeader] = "1";
    fetch(block.getAttribute("data-status-url"), {
      headers: headers,
      credentials: "same-origin",
      redirect: "manual",
    })
      .then(function (response) {
        if (response.type === "opaqueredirect" || (response.status >= 300 && response.status < 400)) {
          window.location.reload();
          return;
        }
        if (!response.ok) return failed();
        return response.text().then(function (html) {
          var holder = document.createElement("template");
          holder.innerHTML = html;
          var fresh = holder.content.getElementById("ticket-status");
          if (!fresh) return failed();
          var changed = fresh.getAttribute("data-signature") !== block.getAttribute("data-signature");
          block.replaceWith(fresh);
          block = fresh;
          problem.textContent = "";
          if (changed && live) live.textContent = fresh.getAttribute("data-announce");
          schedule();
        });
      })
      .catch(failed);
  }

  pause.addEventListener("click", function () {
    paused = !paused;
    pause.setAttribute("aria-pressed", paused ? "true" : "false");
    pause.textContent = pause.getAttribute(paused ? "data-label-resume" : "data-label-pause");
    if (paused) {
      window.clearTimeout(timer);
    } else {
      read();
    }
  });

  schedule();
})();
