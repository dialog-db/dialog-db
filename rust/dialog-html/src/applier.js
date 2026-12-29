// A page's applier of the wire contract, version 5 (`wire.rs`, "The
// contract a page's applier keeps"): it applies the ops a `WireHost`
// recorded to a mount root, and hands back a `Fired` for each bound event.
// It knows nothing of what it draws: no view, command or row value reaches
// it, and it evaluates nothing it is given.
//
//   import { mount } from "/applier.js";
//   const applier = mount(root, (fired) => post(fired));
//   applier.apply(ops); // throws, applying none, on a stream of another version
//
// Ops are as serde writes `WireOp` in JSON: `{"Begin": {"version": 5}}`,
// `{"Create": {"id": 0, "node": {"Element": {...}}}}`, and so on.

export const VERSION = 5;

// The namespace of an element a stream says is SVG's.
const SVG = "http://www.w3.org/2000/svg";

/**
 * What one read takes off an event, as a `Datum`. A number that is not
 * finite (`NaN`, `Infinity`) is `Unreadable`: JSON has no spelling of it,
 * and would send it as `null`, which is no `Datum`.
 */
function datum(value) {
  if (value === undefined || value === null) return "Absent";
  if (typeof value === "boolean") return { Boolean: value };
  if (typeof value === "number") {
    return Number.isFinite(value) ? { Number: value } : "Unreadable";
  }
  if (typeof value === "string") return { Text: value };
  return "Unreadable";
}

/** The property a `Property` names. */
function property(element, which) {
  if (!element) return undefined;
  return which === "Checked" ? element.checked : element.value;
}

/** What `read`, a `Read`, reads off `event`. */
function read(event, read) {
  if (read === "Key") return event.key;
  if (read === "Time") return event.timeStamp;
  if (read === "Submitter") return event.submitter ? event.submitter.value : undefined;
  if ("Target" in read) return property(event.target, read.Target);
  if ("Current" in read) return property(event.currentTarget, read.Current);
  if ("Control" in read) {
    const elements = event.currentTarget && event.currentTarget.elements;
    const control = elements ? elements[read.Control] : undefined;
    return control ? control.value : undefined;
  }
  if ("Detail" in read) {
    let at = event.detail;
    for (const step of read.Detail) {
      if (at === undefined || at === null) return undefined;
      at = at[step];
    }
    return at;
  }
  return undefined;
}

/** Whether `element` is focused, or holds what is. */
function focused(element) {
  const active = element.ownerDocument && element.ownerDocument.activeElement;
  return !!active && (active === element || element.contains(active));
}

/**
 * An applier of ops to `root`, calling `fire` with `{binding, data}` when
 * a bound event fires.
 *
 * A stream that starts over, as a host's does once it was restarted, keeps
 * the page where its first ops draw what already stands there: what someone
 * is typing, their selection and focus, and what an element holds of its own.
 * Where anything differs the page is drawn anew. No op says which row a node
 * is of, so what was typed in one could end up in another.
 */
export function mount(root, fire) {
  // What stands on the page, each node with what the host last said it is.
  let nodes = new Map();
  let told = new Map();
  let listeners = new Map();
  // Where the nodes of a stream that starts over go until all of its first
  // ops are applied.
  let staged = null;
  // Each element whose event was sent and not yet answered, with what the
  // control held when it fired: a Set of it is the host's answer, what the
  // data says the control holds, and is applied whole even where the
  // element is focused, so what was typed or ticked does not outlive an
  // event that changed nothing. Only while the control still holds what
  // was sent: what was typed after the event is the person's. An event
  // fired before the one before it was answered waits behind it: a Set is
  // then the answer to the first, and what the control holds is of the
  // last. Each goes once its answer has been applied, whatever it held,
  // so it never makes a later Set clobber typing.
  const answering = new Map();

  /** What a control holds now, as an answering Set compares it. */
  function held(element) {
    return { value: element.value, checked: element.checked };
  }

  function forget(element, entry) {
    const left = (answering.get(element) || []).filter((each) => each !== entry);
    if (left.length > 0) answering.set(element, left);
    else answering.delete(element);
  }

  function bind(id, element, events) {
    for (const [kind, listener] of listeners.get(id) || []) {
      element.removeEventListener(kind, listener);
    }
    const bound = events.map((binding) => {
      const listener = (event) => {
        if (binding.prevent_default) event.preventDefault();
        if (binding.stop_propagation) event.stopPropagation();
        // A binding that posts nothing only prevents or stops the event.
        if (!binding.posts) return;
        const entry = { sent: held(element) };
        answering.set(element, [...(answering.get(element) || []), entry]);
        const answered = fire({
          binding: binding.binding,
          data: binding.reads.map((each) => datum(read(event, each))),
        });
        entry.waits = !!answered && typeof answered.then === "function";
        // The page's `fire` gives back what settles once the event's
        // answer was applied; one that gives back nothing is answered at
        // once, by the ops that follow in this turn or none.
        const done = () => forget(element, entry);
        Promise.resolve(answered).then(done, done);
      };
      element.addEventListener(binding.kind, listener);
      return [binding.kind, listener];
    });
    listeners.set(id, bound);
  }

  function attributes(element, given) {
    for (const [name, value] of given) {
      if (value === null) element.removeAttribute(name);
      else element.setAttribute(name, value);
    }
    const [entry, ...later] = answering.get(element) || [];
    const last = !!entry && !entry.applied && later.length === 0;
    if (entry) {
      entry.applied = true;
      if (!entry.waits) forget(element, entry);
    }
    const unchanged =
      last && entry.sent.value === element.value && entry.sent.checked === element.checked;
    if (!unchanged && focused(element)) return;
    const tag = element.tagName;
    const has = (name) => given.some(([held, value]) => held === name && value !== null);
    const value = given.find(([held]) => held === "value");
    if ((tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") && value) {
      element.value = value[1] === null ? "" : value[1];
    }
    if (tag === "INPUT" && given.some(([held]) => held === "checked")) {
      element.checked = has("checked");
    }
    if (tag === "OPTION" && given.some(([held]) => held === "selected")) {
      element.selected = has("selected");
    }
  }

  /** The nodes the host placed directly under `parent`, in order. */
  function children(parent, ids) {
    return [...parent.childNodes].filter((node) => ids.has(node));
  }

  /**
   * The node standing for each new one, where what `staged` holds is what
   * the page already shows, and none where anything differs. A page holds
   * more than the host said (what was typed, what an element drew inside
   * itself), so what was said is compared.
   */
  function standing(before) {
    const ids = (map) => new Map([...map].map(([id, node]) => [node, id]));
    const [old, now] = [ids(before.nodes), ids(nodes)];
    const pairs = new Map();
    const same = (left, right) => {
      const [olds, news] = [children(left, old), children(right, now)];
      return olds.length === news.length && olds.every((node, at) => {
        const [was, is] = [old.get(node), now.get(news[at])];
        pairs.set(is, node);
        return before.told.get(was).said === told.get(is).said && same(node, news[at]);
      });
    };
    return same(root, staged) ? pairs : undefined;
  }

  /** Show what a stream that started over drew. */
  function show(before) {
    const kept = standing(before);
    if (kept) {
      for (const [id, bound] of before.listeners) {
        const node = before.nodes.get(id);
        for (const [kind, listener] of bound) node.removeEventListener(kind, listener);
      }
      for (const [id, node] of kept) {
        nodes.set(id, node);
        bind(id, node, told.get(id).events);
      }
    } else {
      root.replaceChildren();
      for (const node of [...staged.childNodes]) root.insertBefore(node, null);
    }
    staged = null;
  }

  /** What the host says `node` is, apart from the events it hears. */
  function saying(node) {
    if ("Text" in node) return { said: JSON.stringify(node.Text), events: [] };
    const { tag, namespace, attributes: given, events } = node.Element;
    return { said: JSON.stringify([tag, namespace, given]), events };
  }

  function create(id, node) {
    told.set(id, saying(node));
    if ("Text" in node) {
      nodes.set(id, root.ownerDocument.createTextNode(node.Text));
      return;
    }
    const { tag, namespace, attributes: given, events } = node.Element;
    const element = namespace === "Svg"
      ? root.ownerDocument.createElementNS(SVG, tag)
      : root.ownerDocument.createElement(tag);
    nodes.set(id, element);
    attributes(element, given);
    bind(id, element, events);
  }

  function set(id, node) {
    const held = nodes.get(id);
    if (!held) throw new Error(`no node ${id} to set`);
    told.set(id, saying(node));
    if ("Text" in node) {
      held.textContent = node.Text;
      return;
    }
    // A node keeps the namespace it was made in: a Set of another is no
    // content of this node.
    const svg = node.Element.namespace === "Svg";
    if ((held.namespaceURI === SVG) !== svg) {
      throw new Error(`node ${id} is not in the namespace its Set says`);
    }
    attributes(held, node.Element.attributes);
    bind(id, held, node.Element.events);
  }

  function place(id, parent, before) {
    const node = nodes.get(id);
    const under = parent === null ? staged || root : nodes.get(parent);
    if (!node || !under) throw new Error(`no node ${id} or parent ${parent} to place`);
    const next = before === null ? null : nodes.get(before);
    if (before !== null && !next) throw new Error(`no node ${before} to place before`);
    under.insertBefore(node, next);
    // A select's value is set when it is made, before its options are
    // there to take it: each option placed under it, or under one of its
    // groups, takes it again.
    const select = under.tagName === "SELECT" ? under : under.closest && under.closest("select");
    if (select && select.hasAttribute("value") && !focused(select)) {
      select.value = select.getAttribute("value");
    }
  }

  function remove(id, dropped) {
    const node = nodes.get(id);
    if (node) node.remove();
    for (const gone of dropped) {
      nodes.delete(gone);
      told.delete(gone);
      listeners.delete(gone);
    }
  }

  function apply(ops) {
    for (const op of ops) {
      if ("Begin" in op && op.Begin.version !== VERSION) {
        throw new Error(`a stream in version ${op.Begin.version}, and this applier keeps ${VERSION}`);
      }
    }
    let before = null;
    try {
      for (const op of ops) before = each(op, before);
    } catch (error) {
      // What was drawn before is gone from the maps: the page is asked for
      // again, and starts empty.
      if (staged) root.replaceChildren();
      staged = null;
      throw error;
    }
    if (before) show(before);
  }

  /** Apply `op`, and give what stood `before` the stream started over. */
  function each(op, before) {
    if ("Begin" in op) {
      before = before || { nodes, told, listeners };
      nodes = new Map();
      told = new Map();
      listeners = new Map();
      answering.clear();
      staged = root.ownerDocument.createDocumentFragment();
    } else if ("Create" in op) {
      create(op.Create.id, op.Create.node);
    } else if ("Set" in op) {
      set(op.Set.id, op.Set.node);
    } else if ("Place" in op) {
      place(op.Place.id, op.Place.parent, op.Place.before);
    } else if ("Remove" in op) {
      remove(op.Remove.id, op.Remove.dropped);
    } else {
      throw new Error(`no op ${JSON.stringify(op)}`);
    }
    return before;
  }

  return { apply };
}

/**
 * A page kept from a host's stream of ops: an applier mounted on `root`,
 * and where the page stands in the stream, the stream's nonce and how
 * many of its ops it applied. Every request, a poll, a fired event or a
 * send, goes one at a time, each once the answer to the one before was
 * applied, and says where the page stands when it goes: two events fired
 * in one turn are sent one after the other, the second from where the
 * first's answer left the page, never both from where the page stood
 * before either.
 *
 * `transport(path, body)` gives back `{status, json}` for the request:
 * `/ops`, `/fired` or `/send`, with `{nonce, after, …}`. `said(text)`
 * shows why a request was refused, `""` to clear it.
 *
 *   const page = connect(root, transport, said);
 *   page.poll(); page.post("/send", { source });
 */
export function connect(root, transport, said) {
  // The nonce is text, as it is sent: a number past 2^53 would not be
  // held exactly.
  let nonce = "0";
  let after = 0;
  let queue = Promise.resolve();

  function take(since) {
    // Ops that start the stream again put the page back; others only where
    // they follow what it applied. Older or other ops are never applied.
    if (since.from === 0) {
      nonce = since.nonce;
      after = 0;
    } else if (since.nonce !== nonce || since.from !== after) {
      return;
    }
    // Ops applied up to one that throws are not undone, and the page no
    // longer stands where `after` says: the next request asks for the
    // stream from its `Begin`, which draws the page again.
    try {
      page.apply(since.ops);
    } catch (error) {
      nonce = "0";
      after = 0;
      throw error;
    }
    after += since.ops.length;
  }

  function answer(response) {
    if (response.status === 204) return;
    if (response.status === 409) {
      said(response.json.refused);
      take(response.json.since);
      return;
    }
    if (response.status < 200 || response.status >= 300) {
      said(String(response.json));
      return;
    }
    take(response.json);
  }

  /** `task` once every request before it is answered. */
  function serial(task) {
    const run = queue.then(task);
    queue = run.catch((error) => said(String(error)));
    return queue;
  }

  function post(path, body) {
    return serial(async () => {
      said("");
      answer(await transport(path, { nonce, after, ...body }));
    });
  }

  function poll() {
    return serial(async () => answer(await transport("/ops", { nonce, after })));
  }

  const page = mount(root, (fired) => post("/fired", { fired }));
  return { post, poll, settled: () => queue, at: () => ({ nonce, after }) };
}
