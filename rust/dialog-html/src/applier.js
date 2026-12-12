// A page's applier of the wire contract, version 3 (`wire.rs`, "The
// contract a page's applier keeps"): it applies the ops a `WireHost`
// recorded to a mount root, and hands back a `Fired` for each bound event.
// It knows nothing of what it draws: no view, command or row value reaches
// it, and it evaluates nothing it is given.
//
//   import { mount } from "/applier.js";
//   const applier = mount(root, (fired) => post(fired));
//   applier.apply(ops); // throws, applying none, on a stream of another version
//
// Ops are as serde writes `WireOp` in JSON: `{"Begin": {"version": 3}}`,
// `{"Create": {"id": 0, "node": {"Element": {...}}}}`, and so on.

export const VERSION = 3;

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
 */
export function mount(root, fire) {
  const nodes = new Map();
  const listeners = new Map();
  // Each element whose event was sent and not yet answered: the next Set
  // of it is the host's answer, what the data says the control holds,
  // and is applied whole even where the element is focused, so what was
  // typed or ticked does not outlive an event that changed nothing.
  const answering = new Set();

  function bind(id, element, events) {
    for (const [kind, listener] of listeners.get(id) || []) {
      element.removeEventListener(kind, listener);
    }
    const bound = events.map((binding) => {
      const listener = (event) => {
        if (binding.prevent_default) event.preventDefault();
        if (binding.stop_propagation) event.stopPropagation();
        answering.add(element);
        fire({
          binding: binding.binding,
          data: binding.reads.map((each) => datum(read(event, each))),
        });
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
    if (!answering.delete(element) && focused(element)) return;
    const tag = element.tagName;
    const has = (name) => given.some(([held, value]) => held === name && value !== null);
    const value = given.find(([held]) => held === "value");
    if ((tag === "INPUT" || tag === "TEXTAREA") && value) {
      element.value = value[1] === null ? "" : value[1];
    }
    if (tag === "INPUT" && given.some(([held]) => held === "checked")) {
      element.checked = has("checked");
    }
    if (tag === "OPTION" && given.some(([held]) => held === "selected")) {
      element.selected = has("selected");
    }
  }

  function create(id, node) {
    if ("Text" in node) {
      nodes.set(id, root.ownerDocument.createTextNode(node.Text));
      return;
    }
    const { tag, attributes: given, events } = node.Element;
    const element = root.ownerDocument.createElement(tag);
    nodes.set(id, element);
    attributes(element, given);
    bind(id, element, events);
  }

  function set(id, node) {
    const held = nodes.get(id);
    if (!held) throw new Error(`no node ${id} to set`);
    if ("Text" in node) {
      held.textContent = node.Text;
      return;
    }
    attributes(held, node.Element.attributes);
    bind(id, held, node.Element.events);
  }

  function place(id, parent, before) {
    const node = nodes.get(id);
    const under = parent === null ? root : nodes.get(parent);
    if (!node || !under) throw new Error(`no node ${id} or parent ${parent} to place`);
    const next = before === null ? null : nodes.get(before);
    if (before !== null && !next) throw new Error(`no node ${before} to place before`);
    under.insertBefore(node, next);
  }

  function remove(id, dropped) {
    const node = nodes.get(id);
    if (node) node.remove();
    for (const gone of dropped) {
      nodes.delete(gone);
      listeners.delete(gone);
    }
  }

  function apply(ops) {
    for (const op of ops) {
      if ("Begin" in op && op.Begin.version !== VERSION) {
        throw new Error(`a stream in version ${op.Begin.version}, and this applier keeps ${VERSION}`);
      }
    }
    for (const op of ops) {
      if ("Begin" in op) {
        nodes.clear();
        listeners.clear();
        root.replaceChildren();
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
    }
  }

  return { apply };
}
