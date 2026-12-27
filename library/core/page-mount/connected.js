(self) => {
  if (!self.__retry) {
    self.__retry = () => self.mount();
    self.addEventListener('tonk:join-retry', self.__retry);
  }
  let fired = false;
  const fire = () => {
    if (fired || !self.ready()) return;
    fired = true;
    self.mount();
  };
  fire();
  if (fired) return;
  const display = self.closest('tonk-display');
  if (!display) return;
  self.__bound?.disconnect();
  self.__bound = new MutationObserver(fire);
  self.__bound.observe(display, { attributes: true, attributeFilter: ['data-bound'] });
}
