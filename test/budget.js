const { test } = require('brittle')
const b4a = require('b4a')
const { spawnSwarm } = require('./helpers')
const { toHex } = b4a

test('connection budget is divided between active topics', async (t) => {
  const swarm = await spawnSwarm(t)

  const topicA = b4a.alloc(32, 0xa)
  const topicB = b4a.alloc(32, 0xb)

  const a1 = await swarm.spawnPeer({ autoswarm: false })
  const a2 = await swarm.spawnPeer({ autoswarm: false })
  const b1 = await swarm.spawnPeer({ autoswarm: false })

  await a1.join(topicA, { pin: true })
  await a2.join(topicA, { pin: true })
  await b1.join(topicB, { pin: true })

  await swarm.refresh()
  await swarm.flush()

  const subject = await swarm.spawnPeer({ autoswarm: false, minConnections: 2, maxConnections: 4 })
  const rep = subject.replicator

  await subject.join(topicA, { pin: true, server: false })
  await subject.join(topicB, { pin: true, server: false })

  await swarm.refresh()
  await swarm.flush()

  t.is(onTopic(rep, topicA), 1, 'topic A holds its share')
  t.is(onTopic(rep, topicB), 1, 'topic B holds its share')
  t.is(rep.connectionCount, 2, 'at the soft limit')

  await swarm.close()
})

test('deduped connection satisfies every topic it serves', async (t) => {
  const swarm = await spawnSwarm(t)

  const topicA = b4a.alloc(32, 0xa)
  const topicB = b4a.alloc(32, 0xb)

  const r1 = await swarm.spawnPeer({ autoswarm: false })
  const r2 = await swarm.spawnPeer({ autoswarm: false })

  await r1.join(topicA, { pin: true })
  await r1.join(topicB, { pin: true }) // r1 announces both topics
  await r2.join(topicA, { pin: true })

  await swarm.refresh()
  await swarm.flush()

  const subject = await swarm.spawnPeer({ autoswarm: false, minConnections: 2, maxConnections: 4 })
  const rep = subject.replicator

  // topic B first: dials r1, the only announcer
  await subject.join(topicB, { pin: true, server: false })
  await swarm.refresh()
  await swarm.flush()

  t.ok(rep.outbound.has(toHex(r1.replicator.peerId)), 'r1 connected through topic B')

  // topic A: r1 already serves it - the share is satisfied, r2 stays undialed
  await subject.join(topicA, { pin: true, server: false })
  await swarm.refresh()
  await swarm.flush()

  t.absent(
    rep.outbound.has(toHex(r2.replicator.peerId)),
    'r2 not dialed: topic A rides the deduped connection'
  )
  t.is(rep.connectionCount, 1, 'one connection serves both topics')

  await swarm.close()
})

test('scans bypass budget', async (t) => {
  const swarm = await spawnSwarm(t)

  const topicA = b4a.alloc(32, 0xa)
  const topicS = b4a.alloc(32, 0x5)

  const a1 = await swarm.spawnPeer({ autoswarm: false })
  const s1 = await swarm.spawnPeer({ autoswarm: false })

  await a1.join(topicA, { pin: true })
  await s1.join(topicS, { pin: true })

  await swarm.refresh()
  await swarm.flush()

  const subject = await swarm.spawnPeer({ autoswarm: false, minConnections: 1, maxConnections: 3 })
  const rep = subject.replicator

  await subject.join(topicA, { pin: true, server: false })
  await swarm.refresh()
  await swarm.flush()

  t.is(rep.connectionCount, 1, 'at the soft limit: budget spent')

  await subject.join(topicS, { discover: true })
  await swarm.refresh()
  await swarm.flush()

  t.ok(rep.outbound.has(toHex(s1.replicator.peerId)), 'scanned peer dialed past the budget')

  await swarm.close()
})

test('scans can evict existing connections', async (t) => {
  const swarm = await spawnSwarm(t)

  const topicA = b4a.alloc(32, 0xa)
  const topicS = b4a.alloc(32, 0x5)

  const a1 = await swarm.spawnPeer({ autoswarm: false })
  const a2 = await swarm.spawnPeer({ autoswarm: false })
  const s1 = await swarm.spawnPeer({ autoswarm: false })

  await a1.join(topicA, { pin: true })
  await a2.join(topicA, { pin: true })
  await s1.join(topicS, { pin: true })

  await swarm.refresh()
  await swarm.flush()

  const subject = await swarm.spawnPeer({ autoswarm: false, minConnections: 2, maxConnections: 2 })
  const rep = subject.replicator

  await subject.join(topicA, { pin: true, server: false })
  await swarm.refresh()
  await swarm.flush()

  t.is(rep.connectionCount, 2, 'at the hard limit')

  await subject.join(topicS, { discover: true })
  await swarm.refresh()
  await swarm.flush()

  t.ok(rep.outbound.has(toHex(s1.replicator.peerId)), 'scanned peer connected past the cap')

  await rep._gc()

  t.is(rep.connectionCount, 2, 'gc evicted down to the cap')
  t.ok(rep.outbound.has(toHex(s1.replicator.peerId)), 'the scan connection survived the eviction')

  await swarm.close()
})

function onTopic(rep, topic) {
  let n = 0
  for (const connection of rep.connections) {
    if (connection.info._topics.has(toHex(topic))) n++
  }
  return n
}
