const test = require('brittle')
const { sortConnections } = require('../lib/heuristics')

const T0 = Date.now()

function stub(id, props = {}) {
  // prettier-ignore
  const {
    survived = 0,
    connectedAt = T0,
    lastActivity = T0,
    scanning = false,
    pinned = 0
  } = props

  const sessions = new Map()
  if (scanning) sessions.set('scan', { isDiscovering: true, isPinned: false })
  for (let i = 0; i < pinned; i++) sessions.set('pin' + i, { isDiscovering: false, isPinned: true })

  const info = { _topics: new Map(sessions) }
  const replicator = { sessions, _distribution: new Map() }

  return { id, _survived: survived, connectedAt, lastActivity, info, replicator }
}

function ids(connections) {
  return connections.map((c) => c.id)
}

test('rookie sorted before established', (t) => {
  // prettier-ignore
  const sorted = sortConnections([
    stub(1, { survived: 1 }),
    stub(2, { survived: 0 })
  ])

  t.alike(ids(sorted), [2, 1])
})

test('newest rookie sorted first', (t) => {
  const sorted = sortConnections([
    stub(1, { connectedAt: T0 }),
    stub(2, { connectedAt: T0 + 1000 })
  ])

  t.alike(ids(sorted), [2, 1])
})

test('stalest established sorted first', (t) => {
  const sorted = sortConnections([
    stub(1, { survived: 1, lastActivity: T0 + 1000 }),
    stub(2, { survived: 1, lastActivity: T0 })
  ])

  t.alike(ids(sorted), [2, 1])
})

test('unscanned sorted before scanned', (t) => {
  // prettier-ignore
  const sorted = sortConnections([
    stub(1, { scanning: true }),
    stub(2)
  ])

  t.alike(ids(sorted), [2, 1])
})

test('established sorted before scanned rookie', (t) => {
  // prettier-ignore
  const sorted = sortConnections([
    stub(1, { scanning: true }),
    stub(2, { survived: 1 })
  ])

  t.alike(ids(sorted), [2, 1])
})

test('scan protection ends with the discovering session', (t) => {
  // prettier-ignore
  const sorted = sortConnections([
    stub(1, { survived: 1 }),
    stub(2, { scanning: false })
  ])

  t.alike(ids(sorted), [2, 1])
})

test('full eviction order', (t) => {
  const sorted = sortConnections([
    stub(1, { survived: 1, scanning: true }),
    stub(2, { survived: 0, scanning: true }),
    stub(3, { survived: 1 }),
    stub(4, { survived: 0 })
  ])

  t.alike(ids(sorted), [4, 3, 2, 1])
})

test('protect pinned topics (sort last)', (t) => {
  // prettier-ignore
  const sorted = sortConnections([
    stub(1, { pinned: 1 }),
    stub(2, { survived: 1 })
  ])

  t.alike(ids(sorted), [2, 1])
})

test('protect scanned topics (sort last)', (t) => {
  // prettier-ignore
  const sorted = sortConnections([
    stub(1, { scanning: true }),
    stub(2, { survived: 1, pinned: 1 })
  ])

  t.alike(ids(sorted), [2, 1])
})

test('two pinned topics outweigh a scan', (t) => {
  // prettier-ignore
  const sorted = sortConnections([
    stub(1, { pinned: 2 }),
    stub(2, { scanning: true })
  ])

  t.alike(ids(sorted), [2, 1])
})

test('fresh scan may evict one pin but not two', (t) => {
  // prettier-ignore
  const sorted = sortConnections([
    stub(1, { pinned: 2, survived: 1 }),
    stub(2, { scanning: true, connectedAt: T0 + 1000, lastActivity: T0 + 1000 }),
    stub(3, { pinned: 1, survived: 1 })
  ])

  t.alike(ids(sorted), [3, 2, 1])
})
