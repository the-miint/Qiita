(function () {
  // The header's language menu, a disclosure (W3C APG, "Disclosure (Show/Hide)
  // Pattern"): the toggle names the page's language and shows or hides the
  // options, the form's buttons that switch it, which are ordinary Tab stops.
  // `aria-expanded` on the toggle is the one state; app.css shows the options
  // from it, and without JavaScript noscript.css hides the toggle and shows the
  // options. Escape closes the options and, when the focus was in the menu, puts
  // it back on the toggle. A click outside the menu closes them, and so does the
  // focus moving to a control outside it. The focus leaving for no control (a click
  // where nothing takes the focus, the menu's own padding included) leaves them as
  // they are; the click decides.
  var toggle = document.querySelector(".language-toggle");
  if (!toggle) return;
  var menu = toggle.closest("form");
  if (!menu) return;

  function isOpen() {
    return toggle.getAttribute("aria-expanded") === "true";
  }

  function setOpen(open) {
    toggle.setAttribute("aria-expanded", open ? "true" : "false");
  }

  toggle.addEventListener("click", function () {
    setOpen(!isOpen());
  });

  document.addEventListener("keydown", function (event) {
    if (event.key !== "Escape" || event.defaultPrevented || !isOpen()) return;
    var inside = menu.contains(document.activeElement);
    setOpen(false);
    if (inside) toggle.focus();
  });

  document.addEventListener("click", function (event) {
    if (isOpen() && !menu.contains(event.target)) setOpen(false);
  });

  menu.addEventListener("focusout", function (event) {
    if (isOpen() && event.relatedTarget && !menu.contains(event.relatedTarget)) setOpen(false);
  });
})();
