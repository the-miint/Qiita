(function () {
  // Reads the ticket page's status-and-steps block again from its fragment route
  // and puts the parts that changed in place. The server decides the delay before
  // each read and puts it on the block (`data-refresh-seconds`, from its refresh
  // constants); a block without it is in a terminal state, and the refresh stops.
  // Every read sends the refresh header, so it does not count as the user's
  // activity. A change of the block's signature is announced through the polite
  // live region.
  //
  // The block is made of `data-part` elements, the same set on every read. A part
  // whose HTML is the same as at the last read is left alone, so an open
  // <details>, the focus and a text selection inside it stay. A changed part is
  // replaced, keeping which of its <details> were open and which of its controls
  // had the focus; a changed part that holds a text selection waits for a later
  // read. A fragment whose parts differ from the page's replaces the whole block.
  //
  // A failed read is tried again after at least the slow delay
  // (`data-refresh-slow-seconds`). A 4xx answer (the ticket can no longer be read)
  // stops the refresh and says so. A read answered with a redirect (the session
  // ended or must accept the terms) opens the ticket page's own address, which
  // then follows it; the fetch itself does not follow it, and the page is not
  // reloaded, which could send a form again.
  var script = document.currentScript;
  var refreshHeader = script.getAttribute("data-refresh-header");
  var block = document.getElementById("ticket-status");
  var pause = document.getElementById("refresh-pause");
  var problem = document.getElementById("refresh-problem");
  var live = document.getElementById("live");
  if (!block || !pause || !problem) return;

  var FOCUSABLE = "a[href], button, input, select, textarea, summary, [tabindex]";
  var BLOCK_ATTRIBUTES = [
    "data-status-url",
    "data-page-url",
    "data-refresh-seconds",
    "data-refresh-slow-seconds",
    "data-signature",
    "data-announce",
  ];

  var timer = null;
  var paused = false;
  var stopped = false;
  var lastHtml = {};

  function partsOf(element) {
    var parts = {};
    var names = [];
    var found = element.querySelectorAll("[data-part]");
    for (var i = 0; i < found.length; i++) {
      var name = found[i].getAttribute("data-part");
      parts[name] = found[i];
      names.push(name);
    }
    return { byName: parts, names: names };
  }

  function remember(element) {
    lastHtml = {};
    var parts = partsOf(element);
    parts.names.forEach(function (name) {
      lastHtml[name] = parts.byName[name].innerHTML;
    });
  }

  function seconds(name) {
    var value = Number(block.getAttribute(name));
    return value > 0 ? value * 1000 : null;
  }

  function stop() {
    stopped = true;
    window.clearTimeout(timer);
    pause.hidden = true;
  }

  function schedule(afterFailure) {
    window.clearTimeout(timer);
    var wait = seconds("data-refresh-seconds");
    if (wait === null) return stop();
    if (afterFailure) wait = Math.max(wait, seconds("data-refresh-slow-seconds") || wait);
    if (!paused) timer = window.setTimeout(read, wait);
  }

  function failed() {
    problem.textContent = problem.getAttribute("data-text-failed");
    schedule(true);
  }

  function holdsSelection(element) {
    var selection = window.getSelection ? window.getSelection() : null;
    if (!selection || selection.isCollapsed || selection.rangeCount === 0) return false;
    var range = selection.getRangeAt(0);
    return element.contains(range.startContainer) || element.contains(range.endContainer);
  }

  function indexIn(list, element) {
    for (var i = 0; i < list.length; i++) if (list[i] === element) return i;
    return -1;
  }

  function replacePart(current, fresh) {
    var opened = [];
    var details = current.querySelectorAll("details");
    for (var i = 0; i < details.length; i++) if (details[i].open) opened.push(i);
    var focusIndex = -1;
    if (current.contains(document.activeElement)) {
      focusIndex = indexIn(current.querySelectorAll(FOCUSABLE), document.activeElement);
    }
    current.replaceChildren.apply(current, Array.prototype.slice.call(fresh.childNodes));
    var freshDetails = current.querySelectorAll("details");
    opened.forEach(function (index) {
      if (freshDetails[index]) freshDetails[index].open = true;
    });
    if (focusIndex >= 0) {
      var target = current.querySelectorAll(FOCUSABLE)[focusIndex];
      if (target) target.focus();
    }
  }

  function apply(fresh) {
    var now = partsOf(block);
    var next = partsOf(fresh);
    if (now.names.join("|") !== next.names.join("|")) {
      block.replaceWith(fresh);
      block = fresh;
      remember(block);
      return;
    }
    BLOCK_ATTRIBUTES.forEach(function (name) {
      if (fresh.hasAttribute(name)) block.setAttribute(name, fresh.getAttribute(name));
      else block.removeAttribute(name);
    });
    next.names.forEach(function (name) {
      var html = next.byName[name].innerHTML;
      if (html === lastHtml[name]) return;
      if (holdsSelection(now.byName[name])) return;
      replacePart(now.byName[name], next.byName[name]);
      lastHtml[name] = html;
    });
  }

  function read() {
    if (stopped) return;
    var headers = {};
    headers[refreshHeader] = "1";
    fetch(block.getAttribute("data-status-url"), {
      headers: headers,
      credentials: "same-origin",
      redirect: "manual",
    })
      .then(function (response) {
        if (response.type === "opaqueredirect" || (response.status >= 300 && response.status < 400)) {
          stop();
          window.location.assign(block.getAttribute("data-page-url"));
          return;
        }
        if (response.status >= 400 && response.status < 500) {
          stop();
          problem.textContent = problem.getAttribute("data-text-stopped");
          return;
        }
        if (!response.ok) return failed();
        return response.text().then(function (html) {
          var holder = document.createElement("template");
          holder.innerHTML = html;
          var fresh = holder.content.getElementById("ticket-status");
          if (!fresh) return failed();
          var changed = fresh.getAttribute("data-signature") !== block.getAttribute("data-signature");
          apply(fresh);
          problem.textContent = "";
          if (changed && live) live.textContent = block.getAttribute("data-announce");
          schedule(false);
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

  remember(block);
  schedule(false);
})();
