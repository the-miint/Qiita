(function () {
  // The "Copy" button of a page's command-line panel: copies the panel's commands
  // and says so in the page's polite live region. Listens on the document, so a
  // panel the ticket refresh puts in later works too.
  var live = document.getElementById("live");
  document.addEventListener("click", function (event) {
    var button = event.target.closest("[data-copy]");
    if (!button || !navigator.clipboard) return;
    var code = button.closest(".cli").querySelector("pre code");
    navigator.clipboard.writeText(code.textContent).then(function () {
      if (live) live.textContent = button.getAttribute("data-copied-text");
    });
  });
})();
