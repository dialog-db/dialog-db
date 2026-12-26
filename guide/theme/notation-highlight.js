// mdBook's bundled highlight.js has no grammar for Clojure, so the guide's
// `clj` blocks, which hold Dialog notation, came out unhighlighted. This
// registers a small grammar for the notation and highlights those blocks. It
// loads after book.js, which has by then passed over them.
(function () {
  if (typeof hljs === "undefined") return;

  var SYMBOL = "[a-zA-Z][\\w.*+<>=!?-]*";

  hljs.registerLanguage("clojure", function (hljs) {
    return {
      name: "Dialog notation",
      aliases: ["clj", "dialog"],
      contains: [
        hljs.COMMENT(";", "$"),
        hljs.QUOTE_STRING_MODE,
        // A variable, a hole, and the rest of a pattern.
        { className: "variable", begin: "\\?[\\w$./*+<>=!-]*" },
        { begin: "(^|[\\s({\\[])_(?=[\\s)}\\]]|$)", returnBegin: true,
          contains: [{ begin: "[\\s({\\[]" }, { className: "variable", begin: "_", endsParent: true }] },
        { className: "variable", begin: "\\.\\.\\." },
        // A keyword, such as `:when` or `:demo.grocery/done`.
        { className: "symbol", begin: ":[\\w./*+<>=!?\\[\\]-]+" },
        // A named part in the older spelling, `name: value`.
        { className: "attr", begin: SYMBOL + "(/" + SYMBOL + ")?:(?=[\\s)])" },
        { className: "literal", begin: "\\b(true|false|nil)\\b" },
        { className: "number", begin: "[-+]?\\b\\d+(\\.\\d+)?\\b" },
        // A name spelled by reference, such as `app/greet` or `dialog/math-sum`.
        { className: "title", begin: "\\b" + SYMBOL + "/" + SYMBOL },
        // A formula or a pick, whose short name has no `/`: `math-sum`.
        { className: "title", begin: "\\b(boolean|claim|collection|decimal|entity|float|layer|math|syntax|text|tree)-[a-z][a-z-]*" },
        // The word a form opens with, such as `deduce` or `concept`.
        { begin: "\\(" + SYMBOL, returnBegin: true,
          contains: [{ begin: "\\(" }, { className: "keyword", begin: SYMBOL, endsParent: true }] },
        // Grammar productions in the chapter on definitions.
        { className: "meta", begin: "::=" }
      ]
    };
  });

  var blocks = document.querySelectorAll("code.language-clj, code.language-clojure, code.language-dialog");
  for (var i = 0; i < blocks.length; i++) {
    var block = blocks[i];
    block.innerHTML = hljs.highlight("clojure", block.textContent, true).value;
    block.classList.add("hljs");
  }
})();
