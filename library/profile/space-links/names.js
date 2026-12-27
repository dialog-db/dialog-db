(self, list) => list.length <= 1 ? (list[0] ?? '')
  : list.length === 2 ? `${list[0]} and ${list[1]}`
  : list.length === 3 ? `${list[0]}, ${list[1]} and ${list[2]}`
  : `${list[0]}, ${list[1]} and ${list.length - 2} others`
