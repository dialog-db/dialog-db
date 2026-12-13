// Drive the layered todo page in headless Chrome over CDP.
// Usage: node drive.mjs <devtools-port> <app-url> <phase>
const [port, url, phase] = process.argv.slice(2);
const target = await (await fetch(`http://127.0.0.1:${port}/json/new?${url}`, { method: "PUT" })).json();
const ws = new WebSocket(target.webSocketDebuggerUrl);
await new Promise((ok) => ws.addEventListener("open", ok));
let id = 0;
const waiting = new Map();
ws.addEventListener("message", (m) => {
  const msg = JSON.parse(m.data);
  if (msg.id && waiting.has(msg.id)) {
    waiting.get(msg.id)(msg);
    waiting.delete(msg.id);
  }
});
const send = (method, params = {}) =>
  new Promise((ok) => {
    const n = ++id;
    waiting.set(n, ok);
    ws.send(JSON.stringify({ id: n, method, params }));
  });
const js = async (expression) => {
  const r = await send("Runtime.evaluate", { expression, awaitPromise: true, returnByValue: true });
  if (r.result.exceptionDetails) throw new Error(JSON.stringify(r.result.exceptionDetails));
  return r.result.result.value;
};
const sleep = (ms) => new Promise((ok) => setTimeout(ok, ms));
const settle = () => sleep(1600);

// Count the ops the page applies, and whether any begins the stream again.
const instrument = `
  window.__log = [];
  const original = window.fetch;
  window.fetch = async (...args) => {
    const response = await original(...args);
    const copy = response.clone();
    if (copy.status === 200 || copy.status === 409) {
      copy.json().then((body) => {
        const since = body.since ?? body;
        if (since.ops && since.ops.length) {
          const kinds = {};
          for (const op of since.ops) { const k = Object.keys(op)[0]; kinds[k] = (kinds[k] ?? 0) + 1; }
          window.__log.push({ path: String(args[0]).split("?")[0], status: copy.status, from: since.from, kinds });
        }
      });
    }
    return response;
  };
  true`;

const state = `(() => {
  const todos = [...document.querySelectorAll("li.todo")].map((li) => ({
    title: li.querySelector("input.title").value,
    source: li.querySelector(".source").textContent,
    done: li.querySelector("input.done").checked,
  }));
  const layers = [...document.querySelectorAll("li.layer")].map((li) => ({
    label: li.querySelector(".label").textContent,
    visible: li.querySelector("input.visible").checked,
    editing: li.querySelector("button.edit").getAttribute("aria-pressed"),
  }));
  return { todos, layers, refused: document.getElementById("refused").textContent };
})()`;

const step = async (name, action) => {
  await js("window.__log = []; true");
  await js(action);
  await settle();
  const log = await js("window.__log");
  const s = await js(state);
  console.log(`\n== ${name}`);
  console.log("ops:", JSON.stringify(log));
  console.log("todos:", JSON.stringify(s.todos));
  console.log("layers:", JSON.stringify(s.layers));
  if (s.refused) console.log("refused:", s.refused);
};

const type = (selector, text, submitForm) => `(() => {
  const input = document.querySelector(${JSON.stringify(selector)});
  input.focus();
  input.value = ${JSON.stringify(text)};
  input.dispatchEvent(new Event("input", { bubbles: true }));
  ${submitForm ? "input.form.requestSubmit();" : 'input.dispatchEvent(new Event("change", { bubbles: true }));'}
  return true;
})()`;
const row = (cls, text) =>
  `[...document.querySelectorAll("li.${cls}")].find((li) => (li.querySelector(".label")?.textContent ?? li.querySelector("input.title").value) === ${JSON.stringify(text)})`;
const click = (cls, text, control) => `(${row(cls, text)}).querySelector(${JSON.stringify(control)}).click(), true`;

await send("Page.enable");
await send("Runtime.enable");
await sleep(2000);
await js(instrument);
await settle();
console.log("loaded:", JSON.stringify(await js(state)));

if (phase === "first") {
  await step("add Milk by typing", type("form.add input[name=title]", "Milk", true));
  await step("add Bread by typing", type("form.add input[name=title]", "Bread", true));
  await step("rename Milk to Oat milk by typing", type(`li.todo:has(input.title[value="Milk"]) input.title`, "Oat milk", false));
  // Focus kept: start typing in Bread's title (no change event yet), then
  // check Oat milk from the page's own script, and see the focus, value and
  // caret survive the ops that change the other row.
  await js(`(() => {
    const input = [...document.querySelectorAll("input.title")].find((i) => i.value === "Bread");
    input.focus(); input.value = "Bread rolls"; input.setSelectionRange(5, 5);
    window.__typing = input; return true; })()`);
  await step("check Oat milk while typing in Bread", click("todo", "Oat milk", "input.done"));
  console.log(
    "focus kept:",
    JSON.stringify(
      await js(`({ same: document.activeElement === window.__typing, value: window.__typing.value,
                   caret: [window.__typing.selectionStart, window.__typing.selectionEnd],
                   attached: window.__typing.isConnected })`),
    ),
  );
  await js(`window.__typing.value = "Bread"; window.__typing.blur(); true`);
  await step("create layer draft by typing", type("form.create-layer input[name=name]", "draft", true));
  await step("create layer review by typing", type("form.create-layer input[name=name]", "review", true));
  await step("try layer named ../x", type("form.create-layer input[name=name]", "../x", true));
  await step("select draft", click("layer", "draft", "button.edit"));
  await step("rename Oat milk to Tea in draft", type(`li.todo:has(input.title[value="Oat milk"]) input.title`, "Tea", false));
  await step("hide draft", click("layer", "draft", "input.visible"));
  await step("show draft", click("layer", "draft", "input.visible"));
  await step("lower review", click("layer", "review", "button.lower"));
  await step("raise review", click("layer", "review", "button.raise"));
  await step("hide review", click("layer", "review", "input.visible"));
} else {
  console.log("reopened (after restart):", JSON.stringify(await js(state)));
  await step("rename Bread to Rye in Base", type(`li.todo:has(input.title[value="Bread"]) input.title`, "Rye", false));
}
ws.close();
process.exit(0);
