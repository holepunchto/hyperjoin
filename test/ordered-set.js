const test = require('brittle')
const OrderedSet = require('../lib/ordered-set')

test('add() sorts items by order', (t) => {
  const { set } = spawnSet({ c: 3, a: 1, b: 2 })

  t.is(set.size, 3)
  t.alike(names(set), ['a', 'b', 'c'])
})

test('add() keeps ties in arrival order', (t) => {
  const { set } = spawnSet({ b: 1, c: 1, a: 1 })

  t.alike(names(set), ['b', 'c', 'a'])
})

test('add() moves an item whose order changed', (t) => {
  const { set, items } = spawnSet({ a: 1, b: 2, c: 2 })

  items.a.at = 2
  set.add(items.a)
  t.alike(names(set), ['b', 'c', 'a'], 'moved behind its new ties')

  items.c.at = 0
  set.add(items.c)
  t.alike(names(set), ['c', 'b', 'a'])

  t.is(set.size, 3)
})

test('add() leaves an unchanged item in place', (t) => {
  const { set, items } = spawnSet({ a: 1, b: 1 })

  set.add(items.a)
  t.alike(names(set), ['a', 'b'], 'not moved behind its ties')
})

test('queries use the order recorded at the last add()', (t) => {
  const { set, items } = spawnSet({ a: 1, b: 2 })

  items.a.at = 3

  t.alike(names(set), ['a', 'b'])
  t.alike(names(set.upTo(1)), ['a'])

  set.add(items.a)

  t.alike(names(set), ['b', 'a'])
  t.alike(names(set.upTo(1)), [])
})

test('delete()', (t) => {
  const { set, items } = spawnSet({ a: 1, b: 1, c: 1, d: 2 })

  t.ok(set.delete(items.b))
  t.absent(set.has(items.b))
  t.alike(names(set), ['a', 'c', 'd'], 'removed from among its ties')

  t.absent(set.delete(items.b), 'already deleted')
  t.absent(set.delete({ name: 'x', at: 1 }), 'never added')

  items.d.at = 0
  t.ok(set.delete(items.d), 'found by its recorded order')
  t.alike(names(set), ['a', 'c'])
})

test('clear()', (t) => {
  const { set, items } = spawnSet({ a: 1, b: 2 })

  set.clear()

  t.is(set.size, 0)
  t.absent(set.has(items.a))
  t.alike(names(set), [])

  set.add(items.b)
  t.alike(names(set), ['b'], 'usable after clear')
})

test('first() and after()', (t) => {
  const { set, items } = spawnSet({ a: 1, b: 2, c: 2, d: 4 })

  t.is(set.first(), items.a)
  t.is(set.after(0), items.a)
  t.is(set.after(1), items.b)
  t.is(set.after(2), items.d, 'skips ties at order')
  t.is(set.after(3), items.d)
  t.is(set.after(4), undefined)

  set.clear()

  t.is(set.first(), undefined)
  t.is(set.after(0), undefined)
})

test('upTo() includes ties at order', (t) => {
  const { set } = spawnSet({ a: 1, b: 2, c: 2, d: 3 })

  t.alike(names(set.upTo(0)), [])
  t.alike(names(set.upTo(1)), ['a'])
  t.alike(names(set.upTo(2)), ['a', 'b', 'c'])
  t.alike(names(set.upTo(9)), ['a', 'b', 'c', 'd'])
  t.alike(new OrderedSet().upTo(9), [], 'empty set')
})

test('upTo() returns a copy', (t) => {
  const { set, items } = spawnSet({ a: 1, b: 2 })

  const upTo = set.upTo(2)

  set.delete(items.a)
  t.alike(names(upTo), ['a', 'b'], 'unaffected by delete')

  upTo.length = 0
  t.alike(names(set), ['b'], 'set unaffected by the copy')
})

function spawnSet(orders) {
  const set = new OrderedSet((item) => item.at)
  const items = {}

  for (const [name, at] of Object.entries(orders)) {
    items[name] = { name, at }
    set.add(items[name])
  }

  return { set, items }
}

function names(items) {
  return Array.from(items, (item) => item.name)
}
