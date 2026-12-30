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
 * An applier of ops to `root`, calling `fire` with `{binding, data, command}`
 * when a bound event fires. The binding's number is of the stream applied
 * then: a `fire` that sends it later says which stream that was, as `connect`
 * does. A host of another stream knows it by `command`, what it posts. It is
 * also told whether the event says anything the person entered, a text or a
 * tick: one that doesn't may do another thing the second time.
 *
 * `fire` gives back what settles once the event's answer was applied. Until
 * then its control keeps what it holds, over a stream that starts again too:
 * the event may still be sent.
 *
 * A stream that starts over, as a host's does once it was restarted, keeps
 * the page where its first ops draw what already stands there, of the same
 * rows: what someone is typing, their selection and focus, and what an element
 * holds of its own. Where anything differs the page is drawn anew. Two rows
 * may be drawn alike, so the markup alone never tells: what was typed for one
 * would end up in another.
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

  // What a control held when an event of it, or of what it stands in, was
  // sent, until the host says what the control holds. The event may be
  // answered and still not be known to have done anything: the request
  // failed, or the host stopped before it kept what it did.
  const unseen = new Map();
  // Which stream it is applying, counted: an event is of the one it fired in.
  let stream = 0;

  /** What a control holds now, as an answering Set compares it. */
  function held(element) {
    return { value: element.value, checked: element.checked };
  }

  function forget(element, entry) {
    const sent = answering.get(element) || [];
    const left = sent.filter((each) => each !== entry);
    if (left.length > 0) answering.set(element, left);
    else answering.delete(element);
    return left.length < sent.length;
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
        const { target } = event;
        const entry = { sent: held(element), target, had: held(target), stream };
        answering.set(element, [...(answering.get(element) || []), entry]);
        const answered = fire({
          binding: binding.binding,
          data: binding.reads.map((each) => datum(read(event, each))),
          command: binding.command,
        }, binding.reads.some((each) => typeof each === "object"));
        entry.waits = !!answered && typeof answered.then === "function";
        // The page's `fire` gives back what settles once the event's
        // answer was applied; one that gives back nothing is answered at
        // once, by the ops that follow in this turn or none.
        const done = () => {
          // Told anew since, it is what the host says by now.
          if (!forget(element, entry)) return;
          const controls = [[target, entry.had], [element, entry.sent]];
          if (entry.stream === stream) {
            // A Set was the answer, and said what the control holds.
            if (entry.applied) return;
            for (const [control, then] of controls) unseen.set(control, then);
          } else {
            // The answer came with another stream, which may have drawn what
            // the control holds and not known of the event.
            refuse(controls);
          }
        };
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
   * the page already shows, of the same rows, and none where anything
   * differs. A page holds more than the host said (what was typed, what an
   * element drew inside itself), so what was said is compared, and with it
   * what each event posts: a view written again may draw the same for another
   * command. What stands directly under the root is a row's: one that doesn't
   * say which is told from no other, as is an event that doesn't say what it
   * posts.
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
        const [said, says] = [before.told.get(was), told.get(is)];
        if (said.row !== says.row || (left === root && !says.row)) return false;
        if (says.events.some(({ posts, command }) => posts && !command)) return false;
        return said.said === says.said && same(node, news[at]);
      });
    };
    return same(root, staged) ? pairs : undefined;
  }

  /** Take off every listener of the stream `before`. */
  function hush(before) {
    for (const [id, bound] of before.listeners) {
      const node = before.nodes.get(id);
      for (const [kind, listener] of bound) node.removeEventListener(kind, listener);
    }
  }

  /** Show what a stream that started over drew. */
  function show(before) {
    const kept = standing(before);
    // Numbers start again with the stream: an element of the one before that
    // still hears an event would send another binding's.
    hush(before);
    if (kept) {
      for (const [id, node] of kept) {
        nodes.set(id, node);
        bind(id, node, told.get(id).events);
      }
    } else {
      root.replaceChildren();
      for (const node of [...staged.childNodes]) root.insertBefore(node, null);
    }
    staged = null;
    stream += 1;
    // What nobody waits for any more is as this stream says. An event still
    // waited for is judged once it is answered.
    const past = [...unseen];
    for (const [element, entries] of [...answering]) {
      for (const entry of entries.filter(({ waits }) => !waits)) {
        forget(element, entry);
        past.push([entry.target, entry.had], [element, entry.sent]);
      }
    }
    unseen.clear();
    refuse(past);
  }

  /**
   * Give each control of `sent` what the host says it holds, so no tick or
   * text looks saved that is not. What was typed since, so that the control no
   * longer holds what it did `then`, is the person's, and stays; so does what
   * waits to be sent.
   */
  function refuse(sent) {
    for (const [control, then] of sent) {
      const now = held(control);
      if (then.value !== now.value || then.checked !== now.checked) continue;
      if (answering.has(control)) continue;
      for (const each of group(control)) {
        if (each.tagName === "SELECT") {
          for (const option of each.options) option.selected = option.defaultSelected;
          if (each.hasAttribute("value")) each.value = each.getAttribute("value");
        } else if (each.tagName === "INPUT" || each.tagName === "TEXTAREA") {
          each.value = each.hasAttribute("value") ? each.getAttribute("value") : each.defaultValue;
          if (each.tagName === "INPUT") each.checked = each.defaultChecked;
        }
      }
    }
  }

  /**
   * `control`, and of a radio each of its group: a choice of one took back
   * another's.
   */
  function group(control) {
    if (control.type !== "radio" || control.name === "") return [control];
    return [...nodes.values()].filter((each) => (
      each.type === "radio" && each.name === control.name && each.form === control.form
    ));
  }

  /** What the host says `node` is, apart from the numbers of its events. */
  function saying(node) {
    if ("Text" in node) return { said: JSON.stringify(node.Text), events: [] };
    const { tag, namespace, attributes: given, events } = node.Element;
    const heard = events.map((event) => ({ ...event, binding: null }));
    return { said: JSON.stringify([tag, namespace, given, heard]), events };
  }

  function create(id, node, row) {
    told.set(id, { ...saying(node), row });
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
    told.set(id, { ...saying(node), row: told.get(id).row });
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
    unseen.delete(held);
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
      if (listeners.has(gone)) bind(gone, nodes.get(gone), []);
      unseen.delete(nodes.get(gone));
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
      // What a stream that starts over drew so far is no page, and what it
      // was to replace is no longer known by its numbers: the page starts
      // empty, and is asked for again.
      if (before) {
        hush(before);
        root.replaceChildren();
        nodes = new Map();
        told = new Map();
        listeners = new Map();
        answering.clear();
        unseen.clear();
        staged = null;
      }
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
      staged = root.ownerDocument.createDocumentFragment();
    } else if ("Create" in op) {
      create(op.Create.id, op.Create.node, op.Create.row);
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
  // What each event posts whose answer was lost, until the page hears again.
  const lost = new Set();

  function take(since) {
    // Ops that start the stream again put the page back; others only where
    // they follow what it applied. Older or other ops are never applied.
    if (since.from === 0 && since.nonce === nonce && after > 0) {
      // The stream it is at, told whole: every event of the one before that
      // waited is refused with it. What is applied already stays, and with it
      // what someone did since.
      since = { ...since, from: after, ops: since.ops.slice(after) };
    }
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
    lost.clear();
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

  /**
   * `again` is what an event posts that says nothing the person entered, as
   * `move up` does: done twice, it is another thing. Where its answer was lost
   * it may have been done, and the page doesn't show it, so whoever does it
   * again hasn't seen it. That one is sent without what it posts: another
   * stream refuses it, and the page is told how things are.
   */
  function post(path, body, again) {
    // What was said of an earlier request stands until someone does
    // something more, not until one that already waited is sent.
    said("");
    return serial(async () => {
      let sent = body;
      if (again && lost.has(again)) {
        const { command, ...fired } = body.fired;
        sent = { ...body, fired };
      }
      let response;
      try {
        response = await transport(path, { nonce, after, ...sent });
      } finally {
        const heard = response && (response.status < 300 || response.status === 409);
        if (again && !heard) lost.add(again);
      }
      answer(response);
    });
  }

  function poll() {
    return serial(async () => answer(await transport("/ops", { nonce, after })));
  }

  // An event is of the stream it was fired under, and may wait here while
  // another one starts, in which its binding's number is another binding's.
  // It is sent under its own nonce, so the host refuses it then.
  const page = mount(root, (fired, entered) =>
    post("/fired", { nonce, fired }, entered ? undefined : fired.command));
  return { post, poll, settled: () => queue, at: () => ({ nonce, after }) };
}
