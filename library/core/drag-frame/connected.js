(self) => {
  if (getComputedStyle(self).position === 'static') self.style.position = 'fixed';
  if (!self.style.touchAction) self.style.touchAction = 'none';
  if (self.__wired) return;
  self.__wired = true;
  let press = null;
  const finish = () => {
    if (!press) return;
    const { moved, touch, pointerId, handle } = press;
    press = null;
    window.removeEventListener('pointermove', move);
    window.removeEventListener('pointerup', finish);
    window.removeEventListener('pointercancel', finish);
    try { (touch ? handle : self).releasePointerCapture(pointerId); } catch {}
    if (!moved) return;
    self.removeAttribute('dragging');
    self.__justDragged = true;
    setTimeout(() => { self.__justDragged = false; }, 0);
    const rect = self.getBoundingClientRect();
    const at = self.settle(rect.left, rect.top);
    self.dispatchEvent(new CustomEvent('drag-end', { bubbles: true, detail: at }));
  };
  const move = (event) => {
    if (!press) return;
    if (event.buttons === 0) { finish(); return; }
    const dx = event.clientX - press.x;
    const dy = event.clientY - press.y;
    if (!press.moved) {
      const { deadZone } = self.options();
      const zone = press.touch ? Math.max(deadZone, 9) : deadZone;
      if (Math.hypot(dx, dy) < zone) return;
      press.moved = true;
      if (!press.touch) { try { self.setPointerCapture(press.pointerId); } catch {} }
      self.removeAttribute('docked');
      self.setAttribute('dragging', '');
      self.dispatchEvent(new CustomEvent('drag-start', {
        bubbles: true, detail: { left: press.left, top: press.top, edge: null },
      }));
    }
    const rect = self.getBoundingClientRect();
    const left = Math.max(0, Math.min(press.left + dx, window.innerWidth - rect.width));
    const top = Math.max(0, Math.min(press.top + dy, window.innerHeight - rect.height));
    self.place(left, top);
  };
  self.addEventListener('pointerdown', (event) => {
    if (event.button !== 0 || press) return;
    const handle = self.handleOf(event.target);
    if (!handle) return;
    const rect = self.getBoundingClientRect();
    press = {
      x: event.clientX, y: event.clientY, left: rect.left, top: rect.top,
      pointerId: event.pointerId, touch: event.pointerType === 'touch',
      moved: false, handle,
    };
    if (press.touch) { try { handle.setPointerCapture(event.pointerId); } catch {} }
    window.addEventListener('pointermove', move);
    window.addEventListener('pointerup', finish);
    window.addEventListener('pointercancel', finish);
  });
  self.addEventListener('click', (event) => {
    if (!self.__justDragged) return;
    self.__justDragged = false;
    event.stopPropagation();
    event.preventDefault();
  }, true);
  self.__resize = () => {
    if (press) return;
    const rect = self.getBoundingClientRect();
    self.settle(rect.left, rect.top, self.getAttribute('docked') || undefined);
  };
  window.addEventListener('resize', self.__resize);
}
