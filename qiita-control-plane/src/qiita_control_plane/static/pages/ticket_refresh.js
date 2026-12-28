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
  // replaced, keeping which of its <details> were open; the focus goes back to the
  // control that matches the focused one (same tag, href, name and text), or to
  // the part itself when none does; a part focused that way is focusable by
  // script only until the focus leaves it. A changed part that holds a text selection
  // waits for a later read, except at a terminal state, where no later read comes
  // and every part is replaced. The block's signature is copied only once every
  // part has been applied, so a held part is announced when it is applied. A
  // fragment whose parts differ from the page's replaces the whole block.
  //
  // One read is in flight at a time. A read is aborted when it has not settled
  // within the slow delay (`data-refresh-slow-seconds`), which counts as a failed
  // read, and when the user resumes, which starts a new read at once; an aborted
  // read's answer is dropped.
  //
  // A failed read, an error while putting its answer in place included, is tried
  // again after at least the slow delay. A 4xx answer (the ticket can no longer be read)
  // stops the refresh and shows the stop notice, which links to the ticket page. A
  // read answered with a redirect (the session ended or must accept the terms)
  // opens the ticket page's own address, which then follows it; the fetch itself
  // does not follow it, and the page is not reloaded, which could send a form
  // again.
  var script = document.currentScript;
  var refreshHeader = script.getAttribute("data-refresh-header");
  var block = document.getElementById("ticket-status");
  var pause = document.getElementById("refresh-pause");
  var problem = document.getElementById("refresh-problem");
  var stoppedNotice = document.getElementById("refresh-stopped");
  var live = document.getElementById("live");
  if (!block || !pause || !problem || !stoppedNotice) return;

  var FOCUSABLE = "a[href], button, input, select, textarea, summary, [tabindex]";
  var BLOCK_ATTRIBUTES = [
    "data-status-url",
    "data-page-url",
    "data-refresh-seconds",
    "data-refresh-slow-seconds",
    "data-announce",
  ];
  var SIGNATURE = "data-signature";

  var timer = null;
  var paused = false;
  var stopped = false;
  // The read in flight: its AbortController and the timer of its deadline.
  var reading = null;
  var deadline = null;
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

  // What makes two controls the same one across a replacement.
  function identity(element) {
    return [
      element.tagName,
      element.getAttribute("href") || "",
      element.getAttribute("name") || "",
      element.textContent.trim(),
    ].join("\u0000");
  }

  function replacePart(current, fresh) {
    var opened = [];
    var details = current.querySelectorAll("details");
    for (var i = 0; i < details.length; i++) if (details[i].open) opened.push(i);
    var focused = null;
    if (current.contains(document.activeElement) && current !== document.activeElement) {
      focused = identity(document.activeElement);
    }
    current.replaceChildren.apply(current, Array.prototype.slice.call(fresh.childNodes));
    var freshDetails = current.querySelectorAll("details");
    opened.forEach(function (index) {
      if (freshDetails[index]) freshDetails[index].open = true;
    });
    if (focused === null) return;
    var controls = current.querySelectorAll(FOCUSABLE);
    for (var j = 0; j < controls.length; j++) {
      if (identity(controls[j]) === focused) {
        controls[j].focus();
        return;
      }
    }
    if (!current.hasAttribute("tabindex")) {
      current.setAttribute("tabindex", "-1");
      current.addEventListener(
        "blur",
        function () {
          current.removeAttribute("tabindex");
        },
        { once: true }
      );
    }
    current.focus();
  }

  // Puts `fresh` in place and returns whether its signature differs from the one
  // the page showed.
  function apply(fresh) {
    var changed = fresh.getAttribute(SIGNATURE) !== block.getAttribute(SIGNATURE);
    var now = partsOf(block);
    var next = partsOf(fresh);
    if (now.names.join("|") !== next.names.join("|")) {
      block.replaceWith(fresh);
      block = fresh;
      remember(block);
      return changed;
    }
    BLOCK_ATTRIBUTES.forEach(function (name) {
      if (fresh.hasAttribute(name)) block.setAttribute(name, fresh.getAttribute(name));
      else block.removeAttribute(name);
    });
    var terminal = !fresh.hasAttribute("data-refresh-seconds");
    var held = false;
    next.names.forEach(function (name) {
      var html = next.byName[name].innerHTML;
      if (html === lastHtml[name]) return;
      if (!terminal && holdsSelection(now.byName[name])) {
        held = true;
        return;
      }
      replacePart(now.byName[name], next.byName[name]);
      lastHtml[name] = html;
    });
    if (held) return false;
    block.setAttribute(SIGNATURE, fresh.getAttribute(SIGNATURE));
    return changed;
  }

  // Ends the read in flight, if any; its answer is no longer applied.
  function abortRead() {
    if (reading === null) return;
    window.clearTimeout(deadline);
    reading.abort();
    reading = null;
  }

  function read() {
    if (stopped || reading !== null) return;
    var controller = new AbortController();
    reading = controller;
    deadline = window.setTimeout(function () {
      abortRead();
      failed();
    }, seconds("data-refresh-slow-seconds") || seconds("data-refresh-seconds"));
    // Whether this read's answer may still be applied.
    function current() {
      return !stopped && !controller.signal.aborted;
    }
    var headers = {};
    headers[refreshHeader] = "1";
    fetch(block.getAttribute("data-status-url"), {
      headers: headers,
      credentials: "same-origin",
      redirect: "manual",
      signal: controller.signal,
    })
      .then(function (response) {
        if (!current()) return;
        if (response.type === "opaqueredirect" || (response.status >= 300 && response.status < 400)) {
          stop();
          window.location.assign(block.getAttribute("data-page-url"));
          return;
        }
        if (response.status >= 400 && response.status < 500) {
          stop();
          problem.textContent = "";
          stoppedNotice.hidden = false;
          return;
        }
        if (!response.ok) return failed();
        return response.text().then(function (html) {
          if (!current()) return;
          var holder = document.createElement("template");
          holder.innerHTML = html;
          var fresh = holder.content.getElementById("ticket-status");
          if (!fresh) return failed();
          var changed = apply(fresh);
          problem.textContent = "";
          if (changed && live) live.textContent = block.getAttribute("data-announce");
          schedule(false);
        });
      })
      .catch(function () {
        if (current()) failed();
      })
      .then(function () {
        if (reading !== controller) return;
        window.clearTimeout(deadline);
        reading = null;
      });
  }

  // A toggle button (W3C APG, "Button Pattern"): its label stays "Pause updates"
  // and `aria-pressed` says whether updates are paused.
  pause.addEventListener("click", function () {
    paused = !paused;
    pause.setAttribute("aria-pressed", paused ? "true" : "false");
    if (paused) {
      window.clearTimeout(timer);
    } else {
      abortRead();
      read();
    }
  });

  remember(block);
  schedule(false);
})();
