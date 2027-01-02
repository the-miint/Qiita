(function () {
  // Search as you type on the signed-in study list. After a pause in typing, or at
  // once when the access filter changes or the form is submitted, the page reads
  // itself again at the address the form would submit to (the same GET, so the
  // server's checks and limits apply as to a plain submit) and puts the new
  // results region (`#study-results`) in place of the old one. The address bar
  // follows (`history.replaceState`, so a reload shows the same results and Back
  // leaves the list), and so does every value the page carries from its address
  // outside the region, copied from the answer (`rendering.page_return_path` says
  // which and how they are marked). The region's count is announced in a polite
  // live region. An answer put in place tells the idle warning that the session was
  // used (`session.js` says when and why). The focus stays where it is; if it was
  // on a link in the region, it goes to the same link in the new one, or to the
  // region itself when that link is gone.
  //
  // A newer read aborts the one in flight, and an aborted read's answer is dropped.
  // The abort usually rejects the read, but a body that had already arrived can
  // still be handed over after it, so the answer's handler checks the abort first.
  // Measured in Playwright 1.66.1's WebKit: of 800 reads of a 400 KB answer from a
  // local server, each aborted by a timer 0-7 ms after it started, 580 resolved
  // before the abort, 208 were rejected and 12 were handed over after it; with a
  // 40 KB answer, none of 800; in Chromium and Firefox, none. An answer without the
  // region (the anonymous list of a session that ended, an error page), or no
  // answer at all, opens the address instead, so the page shows what a plain submit
  // would. A read that fails, or an answer that cannot be put in place, is logged
  // to the console first; an aborted read is not.
  var form = document.getElementById("study-search");
  var results = document.getElementById("study-results");
  var status = document.getElementById("study-results-status");
  if (!form || !results || !status) return;
  var search = form.querySelector("input[type=search]");
  if (!search) return;

  // How long after the last keystroke the list is read: a choice, not a
  // measurement. Each read is one request, and a signed-in list reads every study
  // the reader may see (`pages/study.py`, `_scan_studies`).
  var TYPING_PAUSE_MS = 400;

  var timer = null;
  var reading = null;
  // The address whose results the page shows or is reading.
  var requested = address();

  function address() {
    var query = new URLSearchParams(new FormData(form)).toString();
    return form.getAttribute("action") + (query ? "?" + query : "");
  }

  function linkWithHref(href) {
    var links = results.querySelectorAll("a[href]");
    for (var i = 0; i < links.length; i++) {
      if (links[i].getAttribute("href") === href) return links[i];
    }
    return null;
  }

  function focusRegion() {
    if (!results.hasAttribute("tabindex")) {
      results.setAttribute("tabindex", "-1");
      results.addEventListener(
        "blur",
        function () {
          results.removeAttribute("tabindex");
        },
        { once: true }
      );
    }
    results.focus();
  }

  // Copies each value the page carries from its address (`data-page-address`
  // names the attribute it is in) from `page`, the same template rendered for the
  // new address, whose marked elements are the same ones in the same order.
  function followAddress(page) {
    var fresh = page.querySelectorAll("[data-page-address]");
    var current = document.querySelectorAll("[data-page-address]");
    if (fresh.length !== current.length) {
      throw new Error("the answer carries " + fresh.length + " address values, the page " + current.length);
    }
    for (var i = 0; i < current.length; i++) {
      var name = current[i].getAttribute("data-page-address");
      current[i].setAttribute(name, fresh[i].getAttribute(name));
    }
  }

  function apply(page, url, sent) {
    var fresh = page.getElementById("study-results");
    followAddress(page);
    var active = document.activeElement;
    var wasInside = active !== null && active !== results && results.contains(active);
    var href = wasInside ? active.getAttribute("href") : null;
    results.replaceChildren.apply(results, Array.prototype.slice.call(fresh.childNodes));
    if (wasInside) {
      var again = href !== null ? linkWithHref(href) : null;
      if (again) again.focus();
      else focusRegion();
    }
    window.history.replaceState(window.history.state, "", url);
    status.textContent = fresh.getAttribute("data-announce") || "";
    document.dispatchEvent(new CustomEvent("qiita-session-used", { detail: { sent: sent } }));
  }

  function read(force) {
    window.clearTimeout(timer);
    var url = address();
    if (url === requested && !force) return;
    requested = url;
    if (reading !== null) reading.abort();
    var controller = new AbortController();
    reading = controller;
    var sent = Date.now();
    fetch(url, { credentials: "same-origin", signal: controller.signal })
      .then(function (response) {
        return response.text();
      })
      .then(function (html) {
        if (controller.signal.aborted) return;
        var holder = document.createElement("template");
        holder.innerHTML = html;
        if (!holder.content.getElementById("study-results")) {
          window.location.assign(url);
          return;
        }
        apply(holder.content, url, sent);
      })
      .catch(function (error) {
        if (controller.signal.aborted) return;
        console.error(error);
        window.location.assign(url);
      })
      .then(function () {
        if (reading === controller) reading = null;
      });
  }

  search.addEventListener("input", function () {
    window.clearTimeout(timer);
    timer = window.setTimeout(function () {
      read(false);
    }, TYPING_PAUSE_MS);
  });
  form.addEventListener("change", function (event) {
    if (event.target !== search) read(false);
  });
  form.addEventListener("submit", function (event) {
    event.preventDefault();
    read(true);
  });
})();
