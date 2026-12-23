// What a reader sees, frame by frame: after each painted frame, where the
// rows in view are on the screen. Reads the page alone, nothing of the
// component's own state.
(() => {
  const probe = (window.probe = { frames: [], on: false });
  const view = () => {
    const list = document.querySelector("steady-scroll");
    const box = list.getBoundingClientRect();
    const seen = new Map();
    const drawn = new Map();
    for (const row of list.children) {
      const at = row.getBoundingClientRect();
      drawn.set(row.dataset.n ?? row.dataset.key, at.top - box.top);
      if (at.bottom > box.top && at.top < box.top + list.clientHeight) {
        seen.set(row.dataset.n ?? row.dataset.key, [at.top - box.top, at.height]);
      }
    }
    return { t: performance.now(), at: list.scrollTop, tall: list.scrollHeight, high: list.clientHeight, seen, drawn };
  };
  // As the next frame is painted: an intersection observer is called after
  // the resize observers and before the paint, so nothing the component
  // still corrects in that frame is taken for what was shown.
  const painted = () =>
    new Promise((done) => {
      const observer = new IntersectionObserver(() => {
        observer.disconnect();
        done(view());
      });
      observer.observe(document.querySelector("steady-scroll"));
    });
  probe.view = async () => {
    const { at, tall, high, seen, drawn } = await painted();
    return { at, tall, high, seen: [...seen], drawn: [...drawn] };
  };
  const watch = async () => {
    while (probe.on) {
      probe.frames.push(await painted());
      await new Promise((done) => requestAnimationFrame(done));
    }
  };
  probe.start = () => {
    probe.frames = [];
    probe.on = true;
    watch();
  };
  // The frames, with how far the row nearest the middle of the view
  // moved since the frame before, and how much of it no scroll says.
  probe.stop = () => {
    probe.on = false;
    const frames = probe.frames;
    const out = { frames: frames.length, blank: 0, jumps: 0, moved: 0, unsaid: [], gap: 0, thumb: 0 };
    for (let i = 0; i < frames.length; i++) {
      const { seen, high } = frames[i];
      if (seen.size === 0) out.blank += 1;
      else {
        const tops = [...seen.values()];
        const covered = Math.min(high, tops.at(-1)[0] + tops.at(-1)[1]) - Math.max(0, tops[0][0]);
        if (covered < high - 2) out.gap += 1;
      }
      if (!i) continue;
      const was = frames[i - 1];
      out.thumb = Math.max(out.thumb, Math.abs(was.tall - frames[i].tall));
      const middle = ([, [top]]) => Math.abs(top - high / 2);
      const [kept] = [...was.seen].filter(([n]) => seen.has(n)).sort((a, b) => middle(a) - middle(b));
      if (!kept) { out.jumps += 1; continue; }
      const dy = seen.get(kept[0])[0] - kept[1][0];
      out.moved += dy;
      out.unsaid.push(dy + (frames[i].at - was.at));
    }
    return out;
  };
})();
