(self, subject) => {
  let seed = self.hash(subject);
  const random = () => {
    seed = seed + 0x6D2B79F5 | 0;
    let value = Math.imul(seed ^ seed >>> 15, 1 | seed);
    value = value + Math.imul(value ^ value >>> 7, 61 | value) ^ value;
    return ((value ^ value >>> 14) >>> 0) / 4294967296;
  };
  const pick = (choices) => {
    let value = random() * choices.reduce((sum, choice) => sum + choice[1], 0);
    for (const choice of choices) if ((value -= choice[1]) < 0) return choice[0];
    return choices[choices.length - 1][0];
  };
  if (random() < .15) return { right: 1, bottom: 1, bottomReach: 1, left: 1, leftReach: 0 };
  let right = pick([[1,.2],[3,.3],[7,.4],[15,.1]]);
  const bottom = pick([[1,.15],[3,.3],[7,.35],[15,.2]]);
  if (right === 15 && bottom === 15) right = 7;
  const bottomReach = bottom === 1 ? 1 : pick([[.5,.3],[2/3,.45],[.75,.25]]);
  const left = bottom === 1 ? 1 : Math.min(bottom, pick([[1,.4],[3,.4],[7,.2]]));
  const leftReach = left === 1 ? 0 : pick([[1/3,.35],[.5,.45],[2/3,.2]]);
  return { right, bottom, bottomReach, left, leftReach };
}
