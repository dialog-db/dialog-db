(self, trigger) => {
  const viewport = window.visualViewport;
  const leftEdge = viewport?.offsetLeft ?? 0;
  const topEdge = viewport?.offsetTop ?? 0;
  const rightEdge = leftEdge + (viewport?.width ?? window.innerWidth);
  const nav = document.querySelector('.mobile-nav')?.getBoundingClientRect();
  const bottomEdge = Math.min(topEdge + (viewport?.height ?? window.innerHeight),
    nav?.height > 0 ? nav.top : Infinity);
  const margin = 8;
  const gap = 5;
  const target = trigger.getBoundingClientRect();
  self.style.maxHeight = `${Math.max(44, bottomEdge - topEdge - margin * 2)}px`;
  self.style.overflowY = 'auto';
  const width = self.offsetWidth;
  const height = self.offsetHeight;
  const left = Math.max(leftEdge + margin,
    Math.min(target.right - width, rightEdge - width - margin));
  const below = target.bottom + gap;
  const above = target.top - height - gap;
  const top = below + height <= bottomEdge - margin ? below
    : above >= topEdge + margin ? above
    : Math.max(topEdge + margin, Math.min(below, bottomEdge - height - margin));
  self.style.left = `${left}px`;
  self.style.top = `${top}px`;
}
