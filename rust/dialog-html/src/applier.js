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

// Set on a control that holds text that was refused, or may not have been
// saved, for a page to style: until the host says the control holds that text,
// or the person sends it again.
const UNSAVED = "data-unsaved";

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
 * tick: one that doesn't may do another thing the second time. Last it is given
 * the event itself, for a page that shows on the page what becomes of it.
 *
 * `fire` gives back what settles once the event's answer was applied. Until
 * then its control keeps what it holds, over a stream that starts again too:
 * the event may still be sent. Where it settles with `false`, the event was
 * refused or may not have been done: a tick or a choice is put back, and typed
 * text stays, its control marked `data-unsaved`. So does the text of each field
 * of a form that its event read.
 *
 * A stream that starts over, as a host's does once it was restarted, keeps
 * each node its first ops draw again, in the same row and posting the same:
 * what someone is typing, their selection and focus, and what an element holds
 * of its own. What differs in it is set, as a `Set` would, and only what has
 * no node there is made. Two rows may be drawn alike, so the markup alone never
 * tells: what was typed for one would end up in another.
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
  // so it never makes a later Set clobber typing. A Set of text waits until
  // the event is settled: it may be another's change, that the event is then
  // refused for.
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
        // The fields whose text the event sends. Of one that holds what the
        // host said, nothing is the person's to keep.
        const sends = binding.reads.map((each) => {
          if (each.Target === "Value") return target;
          if (each.Current === "Value") return element;
          return each.Control !== undefined && element.elements && element.elements[each.Control];
        }).filter((control) => control && typed(control));
        for (const control of sends) mark(control, false);
        const texts = new Map(sends.filter((control) => control.value !== says(control))
          .map((control) => [control, control.value]));
        const entry = { sent: held(element), target, had: held(target), stream, texts, late: new Set() };
        answering.set(element, [...(answering.get(element) || []), entry]);
        const answered = fire({
          binding: binding.binding,
          data: binding.reads.map((each) => datum(read(event, each))),
          command: binding.command,
        }, binding.reads.some((each) => typeof each === "object"), event);
        entry.waits = !!answered && typeof answered.then === "function";
        // The page's `fire` gives back what settles once the event's
        // answer was applied; one that gives back nothing is answered at
        // once, by the ops that follow in this turn or none.
        const done = (known) => {
          // Told anew since, it is what the host says by now.
          if (!forget(element, entry)) return;
          const controls = [[target, entry.had], [element, entry.sent]];
          const read = [...texts].map(([control, value]) => [control, { ...held(control), value }]);
          if (known === false) {
            refuse([...controls, ...read], true);
            return;
          }
          for (const control of entry.late) {
            const theirs = control.value !== texts.get(control) || awaited(control);
            if (!theirs && control.value !== says(control)) control.value = says(control);
          }
          if (entry.stream === stream) {
            // A Set was the answer, and said what the control holds.
            if (entry.applied) return;
            for (const [control, then] of controls) unseen.set(control, then);
          } else {
            // The answer came with another stream, which may have drawn what
            // the control holds and not known of the event.
            refuse([...controls, ...read]);
          }
        };
        Promise.resolve(answered).then(done, () => done(false));
      };
      element.addEventListener(binding.kind, listener);
      return [binding.kind, listener];
    });
    listeners.set(id, bound);
  }

  /** What the host last said a text control holds. */
  function says(control) {
    return control.hasAttribute("value") ? control.getAttribute("value") : control.defaultValue;
  }

  /** Whether a person types text into `control`. */
  function typed(control) {
    if (control.tagName === "TEXTAREA") return true;
    return control.tagName === "INPUT" && !["checkbox", "radio"].includes(control.type);
  }

  /** Mark `control` as holding text that may not have been saved, or not. */
  function mark(control, unsaved) {
    if (unsaved) control.setAttribute(UNSAVED, "");
    else if (control.hasAttribute && control.hasAttribute(UNSAVED)) control.removeAttribute(UNSAVED);
  }

  /**
   * Whether an event of `control`, or fired on it, waits for its answer: until
   * then it keeps what it holds. An option is part of its select.
   */
  function awaited(control) {
    const held = control.tagName === "OPTION" ? control.closest("select") : control;
    if (answering.has(held)) return true;
    return [...answering.values()].some((sent) =>
      sent.some(({ target, texts }) => target === held || texts.has(held)));
  }

  /**
   * Give `element` its attributes, and what it holds with them unless `kept`.
   * `before` is what the host last said they are, empty of a new element.
   */
  function attributes(element, given, before, kept = false) {
    write(element, given, before, kept);
    if (element.hasAttribute(UNSAVED) && element.value === says(element)) mark(element, false);
  }

  /** Whether `name` says what a control holds, which is the host's to say. */
  function holds(element, name) {
    return ["INPUT", "TEXTAREA", "SELECT", "OPTION"].includes(element.tagName)
      && ["value", "checked", "selected"].includes(name);
  }

  function write(element, given, before, kept) {
    // One the host says again as it did is not written: what a script of the
    // page made of it since stays.
    const said = new Map(before);
    for (const [name, value] of given) {
      if (said.has(name) && said.get(name) === value && !holds(element, name)) continue;
      if (value === null) element.removeAttribute(name);
      else element.setAttribute(name, value);
    }
    if (kept) return;
    const reading = [...answering.values()].flat()
      .filter(({ waits, texts }) => waits && texts.has(element));
    const [entry, ...later] = answering.get(element) || [];
    const last = !!entry && !entry.applied && later.length === 0;
    if (entry) {
      entry.applied = true;
      if (!entry.waits) forget(element, entry);
    }
    const unchanged =
      last && entry.sent.value === element.value && entry.sent.checked === element.checked;
    // Text that waits for its answer is judged once that is known.
    if (reading.length > 0) {
      for (const each of reading) each.late.add(element);
      return;
    }
    // Text being typed, or that may not have been saved, is the person's.
    if (!unchanged && (focused(element) || element.hasAttribute(UNSAVED))) return;
    const tag = element.tagName;
    const has = (name) => given.some(([held, value]) => held === name && value !== null);
    const value = given.find(([held]) => held === "value");
    if ((typed(element) || tag === "SELECT") && value) {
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
   * Put what `staged` drew on the page: for each node the one that stands there,
   * where it is of the same row, makes the same element and its events post the
   * same, and the new one otherwise. The markup alone doesn't tell, since a view
   * written again may draw the same for another command. What stands directly
   * under the root is a row's: one that doesn't say which is told from no other,
   * as is an event that doesn't say what it posts.
   */
  function merge(before) {
    const ids = (map) => new Map([...map].map(([id, node]) => [node, id]));
    const [old, now] = [ids(before.nodes), ids(nodes)];
    const ours = (node) => old.has(node) || now.has(node);
    const kept = (was, is) => {
      const [said, says] = [before.told.get(old.get(was)), told.get(now.get(is))];
      const unsaid = says.events.some(({ posts, command }) => posts && !command);
      return !unsaid && said.kind === says.kind;
    };
    const under = (left, right) => {
      const [olds, news] = [children(left, old), children(right, now)];
      const row = (map, all, node) => all.get(map.get(node)).row;
      const rows = new Map();
      for (const node of olds) {
        const of = row(old, before.told, node);
        if (of) rows.set(of, node);
      }
      // A row's own nodes stand as its markup writes them: by their place,
      // where there are as many.
      const own = olds.filter((node) => !row(old, before.told, node));
      const drawn = news.filter((node) => !row(now, told, node));
      const alike = left !== root && own.length === drawn.length;
      const stands = news.map((node) => {
        const of = row(now, told, node);
        const was = of ? rows.get(of) : alike ? own[drawn.indexOf(node)] : undefined;
        if (!was || !kept(was, node)) return node;
        const id = now.get(node);
        const [said, says] = [before.told.get(old.get(was)), told.get(id)];
        nodes.set(id, was);
        if (said.said !== says.said) {
          if (says.given) attributes(was, says.given, said.given, awaited(was));
          else was.textContent = says.text;
        }
        bind(id, was, says.events);
        if (says.given && was.tagName === "SELECT") options(was, () => under(was, node));
        else if (says.given) under(was, node);
        return was;
      });
      for (const node of olds) if (!stands.includes(node)) node.remove();
      order(left, stands, new Set(olds), ours);
    };
    under(root, staged);
  }

  /**
   * `stands` under `parent` in this order, among nodes that aren't `ours`. A
   * node that is moved loses its focus, so the one that has it stays, and the
   * others go around it. Those of `there` are under `parent` already: that isn't
   * asked of `parentNode`, since a page may mount on something that stands for
   * its root.
   */
  function order(parent, stands, there, ours) {
    const beside = (node, step) => {
      let at = node[step];
      while (at && !ours(at)) at = at[step];
      return at;
    };
    const focus = stands.findIndex((node) => there.has(node) && focused(node));
    const pivot = focus < 0 ? stands.length - 1 : focus;
    if (stands.length > 0 && !there.has(stands[pivot])) parent.insertBefore(stands[pivot], null);
    for (let at = pivot - 1; at >= 0; at -= 1) {
      const [node, next] = [stands[at], stands[at + 1]];
      if (!there.has(node) || beside(node, "nextSibling") !== next) parent.insertBefore(node, next);
    }
    for (let at = pivot + 1; at < stands.length; at += 1) {
      const [node, last] = [stands[at], stands[at - 1]];
      if (!there.has(node) || beside(node, "previousSibling") !== last) {
        parent.insertBefore(node, last.nextSibling);
      }
    }
  }

  /**
   * Have `drawn` draw the options of `select`. Its choice is of an option that
   * may be made anew, or say another thing in its place, so it is made again of
   * the one that says the same, where the person is making it, its event waits,
   * or the host says none. Otherwise, or where no option says that any more, the
   * select shows what the host says.
   */
  function options(select, drawn) {
    const before = [...select.options].map((option) => [option, option.value]);
    const chose = [...select.selectedOptions].map((option) => option.value);
    drawn();
    const all = [...select.options];
    const same = ([was, value], at) => all[at] === was && all[at].value === value;
    if (all.length === before.length && before.every(same)) return;
    const said = select.hasAttribute("value") || all.some((option) => option.defaultSelected);
    const theirs = focused(select) || awaited(select) || !said;
    if (theirs && chose.every((value) => all.some((option) => option.value === value))) {
      for (const option of all) option.selected = chose.includes(option.value);
    } else {
      unchosen(select);
    }
  }

  /** Have `select` show what the host says. */
  function unchosen(select) {
    for (const option of select.options) option.selected = option.defaultSelected;
    if (select.hasAttribute("value")) select.value = select.getAttribute("value");
  }

  /** Give a select its value again, once its options are there to take it. */
  function chosen(select) {
    if (select.hasAttribute("value") && !focused(select) && !awaited(select)) select.value = select.getAttribute("value");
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
    // Numbers start again with the stream: an element of the one before that
    // still hears an event would send another binding's.
    hush(before);
    merge(before);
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
   * waits to be sent. Text that was refused, or `may` not have been saved,
   * stays, marked.
   */
  function refuse(sent, may = false) {
    for (const [control, then] of sent) {
      const now = held(control);
      if (then.value !== now.value || then.checked !== now.checked) continue;
      if (awaited(control)) continue;
      if (typed(control) && (may || control.hasAttribute(UNSAVED))) {
        mark(control, control.value !== says(control));
        continue;
      }
      for (const each of group(control)) {
        if (each.tagName === "SELECT") {
          unchosen(each);
        } else if (each.tagName === "INPUT" || each.tagName === "TEXTAREA") {
          if (typed(each)) each.value = says(each);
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
    if ("Text" in node) return { said: node.Text, kind: "", text: node.Text, events: [] };
    const { tag, namespace, attributes: given, events } = node.Element;
    const heard = events.map((event) => ({ ...event, binding: null }));
    // What a field is, beside what it holds: of another one it is another
    // field, and nothing typed in the first is the second's.
    const names = given.map(([name, value]) =>
      ["id", "name", "type"].includes(name) ? [name, value] : [name]);
    const kind = JSON.stringify([tag, namespace, names, heard]);
    return { said: JSON.stringify(given), kind, given, events };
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
    attributes(element, given, []);
    bind(id, element, events);
  }

  function set(id, node) {
    const held = nodes.get(id);
    if (!held) throw new Error(`no node ${id} to set`);
    const before = told.get(id);
    told.set(id, { ...saying(node), row: before.row });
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
    attributes(held, node.Element.attributes, before.given);
    unseen.delete(held);
    bind(id, held, node.Element.events);
  }

  /**
   * What a person is doing inside `node`, which a move of it may cost them: the
   * focused element in it, its selection, how far it is scrolled and the page's
   * selection in an editable one. `null` where nothing in it is focused.
   */
  function doing(node) {
    const focus = root.ownerDocument.activeElement;
    if (!focus || !node.contains(focus)) return null;
    const { selectionStart: start, selectionEnd: end, selectionDirection: direction } = focus;
    const { anchorNode, anchorOffset, focusNode, focusOffset } = focus.isContentEditable
      ? focus.ownerDocument.getSelection() : {};
    const range = anchorNode && node.contains(anchorNode) && node.contains(focusNode)
      ? [anchorNode, anchorOffset, focusNode, focusOffset] : null;
    return { focus, start, end, direction, top: focus.scrollTop, range };
  }

  /** Give back of `had`, which `doing` gave, what the move did cost. */
  function restore(had) {
    const { focus, start, end, direction, top, range } = had;
    if (root.ownerDocument.activeElement !== focus) focus.focus({ preventScroll: true });
    const moved = focus.selectionStart !== start || focus.selectionEnd !== end
      || focus.selectionDirection !== direction;
    // An input of a kind with no selection says `null`, another element nothing.
    if (moved && typeof start === "number") focus.setSelectionRange(start, end, direction);
    if (range) {
      const shown = focus.ownerDocument.getSelection();
      const now = [shown.anchorNode, shown.anchorOffset, shown.focusNode, shown.focusOffset];
      if (now.some((each, at) => each !== range[at])) shown.setBaseAndExtent(...range);
    }
    // Last: setting a selection may scroll a text area.
    if (focus.scrollTop !== top) focus.scrollTop = top;
  }

  /**
   * Put `node` under `under`, before `next` or last. One that stands on the page
   * is moved without leaving it where the page can do that (`moveBefore`): taken
   * out, a field being typed in says `change`, as if its text were finished.
   * What the move costs the person is given back either way. One that stands there
   * already isn't touched, so no element in it is told that it went and came.
   */
  function move(node, under, next) {
    if (node.nextSibling === next && (next || node.parentNode === under)) return;
    const had = node.isConnected ? doing(node) : null;
    if (node.isConnected && under.isConnected && under.moveBefore) under.moveBefore(node, next);
    else under.insertBefore(node, next);
    if (had) restore(had);
  }

  function place(id, parent, before) {
    const node = nodes.get(id);
    const under = parent === null ? staged || root : nodes.get(parent);
    if (!node || !under) throw new Error(`no node ${id} or parent ${parent} to place`);
    const next = before === null ? null : nodes.get(before);
    if (before !== null && !next) throw new Error(`no node ${before} to place before`);
    move(node, under, next);
    // A select's value is set when it is made, before its options are
    // there to take it: each option placed under it, or under one of its
    // groups, takes it again.
    const select = under.tagName === "SELECT" ? under : under.closest && under.closest("select");
    if (select) chosen(select);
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

  /** Take what the host answers: `false` where it refused. */
  function answer(response) {
    if (response.status === 204) return true;
    if (response.status === 409) {
      said(response.json.refused);
      take(response.json.since);
      return false;
    }
    if (response.status < 200 || response.status >= 300) throw new Error(String(response.json));
    take(response.json);
    return true;
  }

  /** `task` once every request before it is answered. */
  function serial(task) {
    const run = queue.then(task).catch((error) => said(error.message || String(error)));
    queue = run.then(() => {});
    return run;
  }

  // What waits for the requests before it, each with what sends it.
  const waiting = new Set();

  /**
   * Settles with `false` where what was sent was refused, or may not have been
   * done.
   *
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
    const sending = async (leaving) => {
      let sent = { ...body, ...leaving };
      if (again && lost.has(again)) {
        const { command, ...fired } = body.fired;
        sent = { ...sent, fired };
      }
      let response;
      try {
        response = await transport(path, { nonce, after, ...sent });
      } finally {
        const heard = response && (response.status < 300 || response.status === 409);
        if (again && !heard) lost.add(again);
      }
      return response;
    };
    const request = {
      send(leaving) {
        waiting.delete(request);
        request.sent = request.sent || sending(leaving);
        return request.sent;
      },
    };
    waiting.add(request);
    return serial(async () => {
      try {
        return answer(await request.send());
      } catch (error) {
        said(`This may not have been saved. ${error.message || error}`);
        return false;
      }
    });
  }

  // A page that goes can't wait for an answer: what waits is sent now, and
  // says so, since the page may be behind by what it sent before.
  const view = root.ownerDocument && root.ownerDocument.defaultView;
  if (view) {
    view.addEventListener("pagehide", () => {
      for (const request of [...waiting]) request.send({ leaving: true }).catch(() => {});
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
