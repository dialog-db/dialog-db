(self) => {
  if (!self.__retry) {
    self.__retry = () => self.mount();
    self.addEventListener('tonk:join-retry', self.__retry);
  }
  if (!self.__moved) {
    self.__moved = () => self.moved();
    window.addEventListener('tonk:context', self.__moved);
  }
  let fired = false;
  const fire = () => {
    if (fired || !self.ready()) return;
    fired = true;
    self.mount();
  };
  fire();
  if (fired) return;
  self.__bound?.disconnect();
  self.__bound = new MutationObserver(fire);
  for (let display = self.closest('tonk-display'); display;
       display = display.parentElement?.closest('tonk-display')) {
    self.__bound.observe(display, { attributes: true, attributeFilter: ['data-bound'] });
  }
}
