// The in-page half of the browser tier's checks (`checks.py`). Evaluated into a page,
// it defines `window.__checks`; each check returns plain data.
window.__checks = (function () {
  var TAB_STOPS =
    "a[href], button, input:not([type=hidden]), select, textarea, summary, " +
    "[tabindex]:not([tabindex='-1'])";
  var TARGETS =
    "a[href], button, input:not([type=hidden]), select, textarea, summary, [role=button]";

  function describe(el) {
    if (!el || el === document.body || el === document.documentElement) return null;
    var tag = el.tagName.toLowerCase();
    var name = (
      el.getAttribute("aria-label") || el.innerText || el.value || el.getAttribute("title") || ""
    )
      .replace(/\s+/g, " ")
      .trim()
      .slice(0, 60);
    var href = el.getAttribute("href");
    var type = el.getAttribute("type");
    var label = tag;
    if (type) label += "[type=" + type + "]";
    if (el.id) label += "#" + el.id;
    if (href) label += " " + href.replace(/[?#].*$/, "");
    return label + ' "' + name + '"';
  }

  function shown(el) {
    return (
      !el.disabled &&
      el.offsetParent !== null &&
      !el.closest("[hidden], [inert]") &&
      getComputedStyle(el).visibility !== "hidden"
    );
  }

  // A radio group is one Tab stop: its checked radio, or its first when none is
  // checked; arrow keys move within it.
  function isTabStop(el) {
    if (el.type !== "radio") return true;
    var group = document.querySelectorAll('input[type=radio][name="' + el.name + '"]');
    var checked = null;
    for (var i = 0; i < group.length; i++) if (group[i].checked) checked = group[i];
    return checked ? checked === el : group[0] === el;
  }

  var counter = 0;

  return {
    // The focused element: a number that tells elements apart, and its description.
    focused: function () {
      var el = document.activeElement;
      var label = describe(el);
      if (label === null) return null;
      if (!el.__tabId) el.__tabId = ++counter;
      return { id: el.__tabId, label: label };
    },

    focusStyle: function () {
      var s = getComputedStyle(document.activeElement);
      return {
        visible: s.outlineStyle !== "none" && parseFloat(s.outlineWidth) >= 2,
        outline: s.outlineStyle + " " + s.outlineWidth + " " + s.outlineColor,
      };
    },

    tabStops: function () {
      return Array.prototype.filter
        .call(document.querySelectorAll(TAB_STOPS), function (el) {
          return shown(el) && isTabStop(el);
        })
        .map(describe);
    },

    focusLastStop: function () {
      var stops = Array.prototype.filter.call(document.querySelectorAll(TAB_STOPS), shown);
      window.__firstStop = stops[0];
      stops[stops.length - 1].focus();
    },

    leftOrWrapped: function () {
      var el = document.activeElement;
      return el === null || el === document.body || el === window.__firstStop;
    },

    // Targets under min×min that WCAG 2.5.8's inline and spacing exceptions do
    // not cover: a link inside a sentence is inline; a target whose min-pixel
    // square around its center meets no other target is spaced.
    smallTargets: function (min) {
      var targets = Array.prototype.filter.call(document.querySelectorAll(TARGETS), function (el) {
        return (
          el.offsetParent !== null &&
          !el.closest("[hidden], [inert], .sr-only") &&
          !el.classList.contains("skip")
        );
      });
      var rects = targets.map(function (el) {
        return el.getBoundingClientRect();
      });
      function inline(el) {
        if (el.tagName !== "A" || getComputedStyle(el).display !== "inline") return false;
        var block = el.parentElement.closest(
          "p, li, td, dd, dt, figcaption, label, span, small, footer"
        );
        return !!block && block.textContent.replace(el.textContent, "").trim().length > 0;
      }
      function square(r) {
        var cx = r.left + r.width / 2;
        var cy = r.top + r.height / 2;
        return { left: cx - min / 2, right: cx + min / 2, top: cy - min / 2, bottom: cy + min / 2 };
      }
      function meets(a, b) {
        return a.left < b.right && b.left < a.right && a.top < b.bottom && b.top < a.bottom;
      }
      var out = [];
      targets.forEach(function (el, i) {
        var r = rects[i];
        if (r.width >= min - 0.5 && r.height >= min - 0.5) return;
        if (r.width === 0 || r.height === 0 || inline(el)) return;
        var mine = square(r);
        var crowded = rects.some(function (other, j) {
          return j !== i && other.width > 0 && meets(mine, other);
        });
        if (crowded) out.push(describe(el) + " " + Math.round(r.width) + "x" + Math.round(r.height));
      });
      return out;
    },

    // Elements whose text is cut off: an overflow hidden or clip box (larger than
    // the 1-pixel visually hidden ones) whose content is larger than it.
    clippedText: function () {
      var out = [];
      var all = document.body.querySelectorAll("*");
      function clips(v) {
        return v === "hidden" || v === "clip";
      }
      for (var i = 0; i < all.length; i++) {
        var el = all[i];
        var s = getComputedStyle(el);
        if (!clips(s.overflowX) && !clips(s.overflowY)) continue;
        if (el.clientWidth <= 1 || el.clientHeight <= 1 || !el.textContent.trim()) continue;
        if (el.offsetParent === null && s.position !== "fixed") continue;
        var wide = clips(s.overflowX) && el.scrollWidth > el.clientWidth + 1;
        var tall = clips(s.overflowY) && el.scrollHeight > el.clientHeight + 1;
        if (wide || tall) {
          out.push(
            (describe(el) || el.tagName) +
              " " + el.scrollWidth + "x" + el.scrollHeight +
              " in " + el.clientWidth + "x" + el.clientHeight
          );
        }
      }
      return out;
    },

    sidewaysOverflow: function () {
      var root = document.documentElement;
      return Math.max(0, root.scrollWidth - root.clientWidth);
    },

    // WCAG 1.4.12 Text Spacing's values, set on every element.
    setTextSpacing: function () {
      var sheet = document.createElement("style");
      sheet.textContent =
        "* { line-height: 1.5 !important; letter-spacing: 0.12em !important;" +
        " word-spacing: 0.16em !important; } p { margin-bottom: 2em !important; }";
      document.head.appendChild(sheet);
    },
  };
})();
