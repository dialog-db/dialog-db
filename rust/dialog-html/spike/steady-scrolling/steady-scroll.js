// A scroll box that holds a window of a longer list, and keeps what the
// reader sees in place. A prototype (#1352), not for use.
//
//   <steady-scroll before="4000" after="5950" follow>
//     ...the drawn rows, one element each...
//   </steady-scroll>
//
// It is given the number of rows before the drawn ones and after them, and
// the drawn rows as its children. It fires `window`, with the rows it
// wants drawn, `detail: {from, to, first, last}`, as numbers of rows from
// the start of the list, `to` and `last` excluded. Whoever listens draws
// them, or draws others: what it is given is what it shows.
//
// `before` and `after` may be estimates, but none before is `0` and only
// none is, and the same after: that is how it knows the ends.
//
// Attributes:
//   before, after  rows not drawn, before and after the children
//   overscan       rows asked for past each edge of the view (25)
//   follow         a reader at the end stays at the end as rows arrive
//   of             the name of the list; another name starts again
//
// How it holds still. Two empty boxes stand for the rows not drawn. When
// the drawn rows change, by the window moving or by a row growing, the row
// in the middle of the view is found in the layout before the change, and the box above is
// sized so that the row is at the offset it had. So the scroll position is
// not written while a scroll is under way: writing it moves the thumb from
// under a pointer that drags it, and cuts short a scroll the browser
// animates (the wheel alone bears it). The boxes then differ from what the
// average says, and are set right, with the scroll position, once the
// scroll has ended, or sooner where the box above or below would run out.

const STYLE = `
  :host { display: block; overflow-y: auto; overflow-anchor: none; }
  #rows { display: flow-root; }
`;

// A browser clips a box somewhere above 17 million pixels. Past this the
// rows not drawn are drawn smaller than they are, and the scrollbar still
// covers the whole list.
const TALLEST = 12_000_000;

// How long an unanswered `window` holds the next one back, in ms.
const PATIENCE = 250;

const clamp = (low, value, high) => Math.max(low, Math.min(high, value));

export class SteadyScroll extends HTMLElement {
  static observedAttributes = ["before", "after", "of"];

  // The layout as it was last left: the drawn rows with their tops and
  // heights from the start of the content, the two boxes, and the counts
  // it was made with.
  #was = { rows: [], before: 0, after: 0, above: 0, below: 0, total: 0 };
  // The measured height of each row met, by its number, and their sum.
  #sizes = new Map();
  #sum = 0;
  #width = 0;
  #scrolling = false;
  #held = false;
  #follows = false;
  // Whether the scrollbar was at its end when it was last looked at: not
  // to be asked once the rows changed, for the browser may have clipped
  // the scroll position to them.
  #ended = false;
  #at = 0;
  #asked = null;
  #askedAt = 0;
  #retry = 0;
  #due = false;
  #begun = false;
  // What it did, for the measurements of the prototype alone.
  stats = { settles: 0, writes: 0, written: 0, asked: 0, spent: 0 };

  constructor() {
    super();
    const shadow = this.attachShadow({ mode: "open" });
    shadow.innerHTML =
      `<style>${STYLE}</style><div id="above" part="above"></div>` +
      `<div id="rows"><slot></slot></div><div id="below" part="below"></div>`;
    this.above = shadow.getElementById("above");
    this.box = shadow.getElementById("rows");
    this.below = shadow.getElementById("below");
    this.sizes = new ResizeObserver(() => this.settle());
    this.children_ = new MutationObserver((records) => {
      for (const record of records) {
        for (const row of record.removedNodes) if (row.nodeType === 1) this.sizes.unobserve(row);
        for (const row of record.addedNodes) if (row.nodeType === 1) this.sizes.observe(row);
      }
      this.#soon();
    });
  }

  connectedCallback() {
    this.children_.observe(this, { childList: true });
    this.sizes.observe(this);
    for (const row of this.children) this.sizes.observe(row);
    this.addEventListener("scroll", this);
    this.addEventListener("scrollend", this);
    this.addEventListener("pointerdown", this);
    this.addEventListener("keydown", this);
    this.addEventListener("wheel", this, { passive: true });
    window.addEventListener("pointerup", this, true);
    window.addEventListener("pointermove", this, true);
    this.#soon();
  }

  disconnectedCallback() {
    this.children_.disconnect();
    this.sizes.disconnect();
    clearTimeout(this.#retry);
    window.removeEventListener("pointerup", this, true);
    window.removeEventListener("pointermove", this, true);
  }

  attributeChangedCallback(name, old, value) {
    if (name === "of" && old !== value) {
      this.#sizes.clear();
      this.#sum = 0;
      this.#begun = false;
      this.#asked = null;
    }
    this.#soon();
  }

  handleEvent(event) {
    // A button let go outside the window may never be said: any other
    // way of scrolling says it.
    if (event.type === "wheel" || event.type === "keydown") this.#held = false;
    if (event.type === "scroll") this.#scrolled();
    else if (event.type === "scrollend") {
      this.#scrolling = false;
      this.settle();
    } else if (event.type === "keydown") {
      // The browser would animate a way through thousands of rows, which a
      // correction on the way cuts short.
      const plain = event.target === this && !event.altKey && !event.ctrlKey && !event.metaKey;
      if (!plain || (event.key !== "Home" && event.key !== "End")) return;
      event.preventDefault();
      this.scrollTop = event.key === "Home" ? 0 : this.scrollHeight;
    } else if (event.type === "pointerdown") {
      // On the scrollbar, which is past the content's box.
      this.#held = event.target === this && event.offsetX >= this.clientWidth;
    } else if (event.type !== "wheel" && this.#held && (event.type === "pointerup" || event.buttons === 0)) {
      this.#held = false;
      this.#scrolling = false;
      this.settle();
    }
  }

  // Rows and counts are written one after another; what they come to is
  // looked at once, before the frame.
  #soon() {
    if (this.#due) return;
    this.#due = true;
    queueMicrotask(() => {
      this.#due = false;
      // The rows or the counts were written: what was asked is answered.
      // A row that grew, or a scroll, answers nothing.
      this.#askedAt = 0;
      if (this.isConnected) this.settle();
    });
  }

  #count(name) {
    const value = Number(this.getAttribute(name));
    return Number.isFinite(value) && value > 0 ? Math.round(value) : 0;
  }

  /** The height a row not drawn is taken to have. */
  get average() {
    return this.#sizes.size ? this.#sum / this.#sizes.size : 40;
  }

  #scrolled() {
    const at = this.scrollTop;
    if (at === this.#at) return; // its own write
    if (at < this.#at - 2) this.#follows = false; // not a rounding of the end
    this.#at = at;
    this.#scrolling = true;
    const { rows, before, after, above, below, total } = this.#was;
    const end = at + this.clientHeight;
    this.#ended = end >= total - 2;
    // At an end of the scrollbar is at that end of the list, whatever the
    // boxes say.
    const blank =
      (before === 0 && above > 0 && at < above) ||
      (after === 0 && below > 0 && end > total - below);
    // The box above or below is about to run out, with rows left there.
    const near =
      !this.#held &&
      ((before > 0 && above < this.clientHeight && at < above + this.clientHeight) ||
        (after > 0 && below < this.clientHeight && end > total - below - this.clientHeight));
    if (rows.length && (blank || near)) this.settle(true);
    else this.#ask();
  }

  // The row, with a fraction, at `offset` of the layout as it was left.
  #rowAt(offset, was = this.#was) {
    const { rows, before, after, above, below, total } = was;
    if (offset <= 0) return 0;
    if (offset >= total) return before + rows.length + after;
    if (this.#held && (offset < above || offset >= total - below)) {
      // Under the pointer the bar is the whole list, evenly. By the box
      // above alone, each hop of a drag would add the last one's error.
      const even = (offset / total) * (before + rows.length + after);
      return offset < above
        ? clamp(0, even, Math.max(0, before - 0.01))
        : Math.max(even, before + rows.length);
    }
    if (offset < above) return (offset / above) * before;
    if (offset >= total - below) {
      return before + rows.length + ((offset - (total - below)) / below) * after;
    }
    let low = 0;
    let high = rows.length - 1;
    while (low < high) {
      const middle = (low + high + 1) >> 1;
      if (rows[middle].top <= offset) low = middle;
      else high = middle - 1;
    }
    const row = rows[low];
    return row ? before + low + clamp(0, (offset - row.top) / (row.height || 1), 1) : before;
  }

  // Where the row of that number stands in the layout as it was left.
  #offsetOf(number, was = this.#was) {
    const { rows, before, after, above, below, total } = was;
    if (this.#held) return (number / Math.max(1, before + rows.length + after)) * total;
    if (number < before) return (number / before) * above;
    const row = rows[number - before];
    if (row) return row.top;
    const past = number - before - rows.length;
    return total - below + (after ? Math.min(1, past / after) * below : 0);
  }

  // The row to hold still, of those drawn before and after a change: the
  // one whose top is nearest the middle of the view. A row out of view
  // that grows then moves nothing in view. One in view has to move
  // something, and moves the smaller part: what is above it, up, where it
  // stands above the middle, and what is below it, down, where below.
  #keep(at, was, drawn) {
    const middle = at + this.clientHeight / 2;
    let kept;
    for (const row of was.rows) {
      if (row.top + row.height <= at || row.top >= at + this.clientHeight) continue;
      if (!drawn.has(row.element)) continue;
      if (!kept || Math.abs(row.top - middle) < Math.abs(kept.top - middle)) kept = row;
    }
    return kept;
  }

  /**
   * Take the rows as they are now: measure them, and size the boxes so
   * that what was in view stays where it was. `now` sets the boxes right
   * though a scroll is under way.
   */
  settle(now = false) {
    const started = performance.now();
    this.stats.settles += 1;
    const was = this.#was;
    // Rows that left make the content shorter, and the browser would clip
    // the scroll position before it is read: the box below is made more
    // than long enough first, before anything that asks for the layout.
    this.below.style.height = `${was.total + 10_000}px`;
    const at = this.scrollTop;
    const view = this.clientHeight;
    if (this.clientWidth !== this.#width) {
      this.#width = this.clientWidth;
      this.#sizes.clear();
      this.#sum = 0;
    }

    const before = this.#count("before");
    const after = this.#count("after");
    const top = this.box.getBoundingClientRect().top;
    const rows = [];
    for (const element of this.children) {
      const box = element.getBoundingClientRect();
      rows.push({ element, top: box.top - top, height: box.height });
    }
    const tall = this.box.getBoundingClientRect().height;
    rows.forEach((row, index) => {
      // A row's share of the column, the gap after it included.
      const next = index + 1 < rows.length ? rows[index + 1].top : tall;
      const size = next - row.top;
      const number = before + index;
      this.#sum += size - (this.#sizes.get(number) ?? 0);
      this.#sizes.set(number, size);
    });

    const pixels = Math.min(this.average, TALLEST / Math.max(1, before + after));
    const wanted = { above: before * pixels, below: after * pixels };

    // Where the drawn rows start, so that the reader's row stays.
    const drawn = new Map(rows.map((row) => [row.element, row]));
    const kept = this.#keep(at, was, drawn);
    const ended = this.#ended;
    if (this.hasAttribute("follow") && ((ended && was.after === 0) || !this.#begun)) this.#follows = true;

    let start;
    let scroll = at;
    const moving = this.#scrolling && !now;
    if (rows.length === 0) {
      start = wanted.above;
    } else if (!this.#begun) {
      start = wanted.above;
      scroll = this.#follows ? start + tall + wanted.below - view : start;
      this.#begun = true;
    } else {
      if (kept) {
        start = kept.top - drawn.get(kept.element).top;
      } else {
        // Nothing that was in view is drawn: the reader is where no row
        // was, and the row that stood there by the average is put there.
        const number = this.#rowAt(at, was);
        const index = Math.floor(number) - before;
        const row = rows[index];
        start = row
          ? at - row.top - (number - Math.floor(number)) * row.height
          : this.#offsetOf(before, was);
      }
      // An end of the scrollbar is that end of the list.
      if (at <= 0 && before === 0) start = 0;
      const short = start < 0;
      const over =
        (before === 0 && start > 0 && at < start) ||
        (after === 0 && at + view > start + tall && start > 0);
      if (!moving && !this.#held) {
        scroll = at + (wanted.above - start);
        start = wanted.above;
      } else if (short || over || now) {
        scroll = at + (wanted.above - start);
        start = wanted.above;
      }
      const finished = after === 0 && was.after > 0 && ended;
      if (after === 0 && ((this.#follows && !this.#held) || finished)) scroll = start + tall - view;
    }

    // The scroll position is a whole number of device pixels: what is left
    // over goes into the box above.
    const ratio = window.devicePixelRatio || 1;
    const whole = Math.round(scroll * ratio) / ratio;
    if (before > 0 || start > 1) start += whole - scroll;
    start = Math.max(0, start);

    const frozen = (this.#scrolling || this.#held) && !now;
    let below = wanted.below;
    if (frozen) below = Math.max(after === 0 ? 0 : 1, was.total - start - tall);

    this.above.style.height = `${start}px`;
    this.below.style.height = `${below}px`;
    if (Math.abs(whole - at) > 0.01) {
      this.scrollTop = whole;
      this.stats.writes += 1;
      this.stats.written += Math.abs(whole - at);
    }
    this.#at = this.scrollTop;
    for (const row of rows) row.top += start;
    this.#was = { rows, before, after, above: start, below, total: start + tall + below };
    this.#ended = this.#at + view >= this.#was.total - 2;
    this.stats.spent += performance.now() - started;

    this.#ask();
  }

  // Ask for the rows in view and some past them, where the drawn ones come
  // close to an edge. One at a time: a drag passes many places before the
  // first is drawn, and only the last of them is wanted.
  #ask() {
    if (!this.#begun && !this.#was.before && !this.#was.after) return;
    const { rows, before, after } = this.#was;
    const count = before + rows.length + after;
    const overscan = Number(this.getAttribute("overscan") || 25);
    const margin = Math.ceil(overscan / 2);
    let first = Math.floor(this.#rowAt(this.#at));
    let last = Math.ceil(this.#rowAt(this.#at + this.clientHeight));
    if (this.#follows && after > 0) [first, last] = [count - 1, count];
    const covered = (low, high) =>
      (first - margin >= low || low <= 0) && (last + margin <= high || high >= count);
    if (covered(before, before + rows.length)) {
      this.#asked = null;
      return;
    }
    const waited = performance.now() - this.#askedAt;
    const next = { from: Math.max(0, first - overscan), to: Math.min(count, last + overscan) };
    const same = this.#asked && this.#asked.from === next.from && this.#asked.to === next.to;
    if (same && this.#askedAt === 0) return; // answered, and these are the rows there are
    if (this.#asked && waited < PATIENCE) {
      clearTimeout(this.#retry);
      this.#retry = setTimeout(() => this.isConnected && this.#ask(), PATIENCE - waited + 1);
      return;
    }
    this.#asked = next;
    this.#askedAt = performance.now();
    this.stats.asked += 1;
    this.dispatchEvent(new CustomEvent("window", { detail: { ...next, first, last } }));
  }

  /** Show the row of that number at the top of the view. */
  show(number) {
    this.#follows = false;
    this.scrollTop = this.#offsetOf(number);
  }
}

customElements.define("steady-scroll", SteadyScroll);
