(function () {
  // Settings: a color scheme or density shows on the page as soon as it is picked,
  // before Save. Each choice carries what the page takes from it (its data-
  // attributes, from the server): `<html data-scheme>` and `data-density`, the
  // `<meta name="color-scheme">`, and the header logo with the one a dark device
  // swaps in. The form's reset button ("Undo") puts back the saved choices, which
  // are the form's defaults, and their look. While a choice differs from the
  // saved one, leaving the page raises the browser's own leave-page dialog
  // (`beforeunload`); a Save does not. The other settings take effect on Save.
  var form = document.getElementById("interface-settings");
  if (!form) return;
  var root = document.documentElement;
  var meta = document.querySelector('meta[name="color-scheme"]');
  var logo = document.querySelector(".brand picture img");
  var logoOnDarkDevice = document.querySelector(".brand picture source");
  var help = document.getElementById("settings-preview-help");
  var saving = false;
  var guarded = false;

  function picked(attribute) {
    return form.querySelector("input[" + attribute + "]:checked");
  }

  function setAttribute(element, name, value) {
    if (element && value !== null && element.getAttribute(name) !== value) {
      element.setAttribute(name, value);
    }
  }

  function preview() {
    var scheme = picked("data-scheme");
    if (scheme) {
      setAttribute(root, "data-scheme", scheme.getAttribute("data-scheme"));
      setAttribute(meta, "content", scheme.getAttribute("data-color-scheme-meta"));
      setAttribute(logoOnDarkDevice, "srcset", scheme.getAttribute("data-logo-dark-device"));
      setAttribute(logo, "src", scheme.getAttribute("data-logo"));
    }
    var density = picked("data-density");
    if (density) setAttribute(root, "data-density", density.getAttribute("data-density"));
  }

  function unsaved() {
    return Array.prototype.some.call(form.elements, function (element) {
      return (
        (element.type === "radio" || element.type === "checkbox") &&
        element.checked !== element.defaultChecked
      );
    });
  }

  function onBeforeUnload(event) {
    if (saving) return;
    event.preventDefault();
  }

  // Listens for `beforeunload` only while there is something to lose.
  function guard() {
    var needed = unsaved();
    if (needed === guarded) return;
    guarded = needed;
    if (needed) window.addEventListener("beforeunload", onBeforeUnload);
    else window.removeEventListener("beforeunload", onBeforeUnload);
  }

  form.addEventListener("change", function () {
    preview();
    guard();
  });
  form.addEventListener("reset", function () {
    // The form's controls are reset after the event's listeners have run (HTML,
    // "resetting a form").
    window.setTimeout(function () {
      preview();
      guard();
    }, 0);
  });
  form.addEventListener("submit", function () {
    saving = true;
  });
  if (help) help.hidden = false;
  // A browser that restored the form's choices on load shows them too.
  preview();
  guard();
})();
