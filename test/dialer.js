const test = require('brittle')
const b4a = require('b4a')
const Dialer = require('../lib/dialer')
const Peer = require('../lib/peer')

const T0 = Date.now()
const TOPIC = b4a.alloc(32, 1)
const SELF = b4a.alloc(32, 0)
const ERR_SUSPEND = 'SuspendDrop'
const asKey = (n) => b4a.alloc(32, n)
const { toHex } = b4a

test('fires in order', async (t) => {
  const ctx = spawnDialer(t, { suspended: true })
  const { dialer, dialed } = ctx

  const T1 = T0 + 1000
  const T2 = T0 + 2000
  const T3 = T0 + 3000

  spawnPeer(ctx, 1, T1)
  spawnPeer(ctx, 3, T3)
  spawnPeer(ctx, 2, T2)

  dialer.resume(T3) // launch
  const done = dialer.flush(T3)

  await done

  t.alike(
    dialed.map((p) => p.publicKey[0]),
    [1, 2, 3]
  )
})

test('maxParallel dials capped to 3', async (t) => {
  const ctx = spawnDialer(t, { suspended: true })
  const { dialer, dialed } = ctx

  for (let n = 1; n <= 10; n++) {
    spawnPeer(ctx, n)
  }

  dialer.resume() // start
  await dialer.flush()

  t.is(ctx.maxInflight(), 3, 'in-flight bound to MAX_PARALLEL')
  t.is(dialed.length, 10, 'all 10 peers dialed')
})

test('refresh() garbage collects expired entries', async (t) => {
  const ctx = spawnDialer(t)
  const { dialer } = ctx

  const peer = spawnPeer(ctx, 1, T0)

  dialer.refresh(T0)
  t.is(dialer.peers.size, 1, 'peer retained')

  dialer.refresh(peer.expiresAt - 1)
  t.is(dialer.peers.size, 1, 'still retained')

  dialer.refresh(peer.expiresAt)
  t.is(dialer.peers.size, 0, 'collected at the boundary')
})

test('does not garbage collect connected peers', async (t) => {
  const ctx = spawnDialer(t)
  const { dialer, dialed } = ctx

  const peer = spawnPeer(ctx, 1, T0)
  dialer.refresh(T0)

  await dialer.flush(T0)
  t.is(dialed.length, 1, 'dial fired')

  t.ok(peer.connected, 'settled dial is marked connected')

  dialer.refresh(peer.expiresAt + 1)
  t.is(dialer.peers.size, 1, 'connected peer exempt from gc')
  t.is(dialed.length, 1, 'no re-dial for connected peer')
})

test('dialer.flush() snapshots known work', async (t) => {
  const ctx = spawnDialer(t)
  const { dialer, dialed } = ctx

  const T1 = T0 + 1000
  const T2 = T0 + 6000

  const peer1 = spawnPeer(ctx, 1, T1)
  dialer.refresh(T1)

  let settled = false
  const snapshot = dialer.flush(T1)
  snapshot.then(() => {
    settled = true
  })

  spawnPeer(ctx, 2, T2)
  dialer.refresh(T2)

  t.is(settled, false, 'snapshot still pending')

  await snapshot

  t.is(settled, true, 'snapshot settled')
  t.is(dialed.filter((p) => p === peer1).length, 1, 'dial 1 fired once')
  t.is(dialed.length, 2, 'later work admitted after the snapshot')

  await dialer.flush(T2)
})

test('suspend/resume', async (t) => {
  const ctx = spawnDialer(t)
  const { dialer } = ctx

  spawnPeer(ctx, 1)

  dialer.refresh()
  t.is(dialer._slots.n, 2, 'dial slots in use')

  const suspended = dialer.suspend()
  t.ok(dialer.suspended, 'flag set')
  t.absent(dialer._refreshTimer, 'refreshTimer cleared')

  // TODO: Aborts inflight
  //
  // await ctx.nextDial
  // t.is(dialer.inflight, 1)

  await suspended // inflight work settled

  t.is(dialer.inflight, 0)
  t.is(dialer._slots.n, 3, 'slots released')
  t.is(ctx.dialed.length, 0, 'aborted before it fired')

  dialer.resume()

  t.is(dialer.suspended, false, 'flag cleared')

  await dialer.flush()

  t.is(ctx.dialed.length, 1, 'aborted dial resumed')
  t.is(ctx.connected.size, 1, 'peer connected')
})

test('Dialer errors are routed to `ondialerror`', async (t) => {
  let dials = 0
  let caught = null

  const ctx = spawnDialer(t, {
    handlers: {
      ondialerror: (err) => {
        caught = err
      },
      ondial: async () => {
        dials++
        throw new Error('expected')
      }
    }
  })

  const { dialer } = ctx

  spawnPeer(ctx, 1, T0)

  dialer.refresh(T0)
  const snapshot = dialer.flush(T0) // drains on peer's rejection
  await snapshot

  t.is(dials, 1, 'failing dial fired')
  t.ok(caught)
  t.is(caught.message, 'expected', 'rejection re-routed to ondialerror')
})

// TODO: reproduce in basic.js with a full replicator stack
test('peer.retryAt increased on failure and is re-dialed', async (t) => {
  const ctx = spawnDialer(t, { autoSettle: false })
  const { dialer, dialed, failures, fail, pass } = ctx

  fail(asKey(1))

  const peer = spawnPeer(ctx, 1)
  dialer.refresh()

  const { retryAt } = peer

  await dialer.flush()

  t.is(dialed.length, 1, 'one attempt')
  t.is(failures.length, 1, 'one failed')
  t.ok(peer.retryAt > retryAt, 'retryAt increased')

  pass(asKey(1))

  const retried = dialer.flush(peer.retryAt)

  dialer.refresh(peer.retryAt) // launch dial

  await retried

  t.is(failures.length, 1, 'still one failed')
  t.is(dialed.length, 2, 'two attempts')

  t.is(ctx.connected.size, 1, 'one successful')
})

test('dialer does not dial peers without an active topic', async (t) => {
  const ctx = spawnDialer(t)
  const { dialer, dialed, failures } = ctx

  dialer.topicDisable(TOPIC)

  const peer = spawnPeer(ctx, 1, T0)

  dialer.refresh()
  await dialer.flush()

  t.is(dialed.length, 0, 'topic disabled: no dials')
  t.is(failures.length, 0)

  dialer.topicEnable(TOPIC)

  dialer.refresh()
  await dialer.flush() // drains on peer's rejection

  t.is(dialed.length, 1, 'topic enabled: dials')
  t.is(failures.length, 0)
  t.is(dialed.filter((p) => p === peer).length, 1, 'fired exactly once')
})

test('A peer that holds a stable connection and then drops is re-dialed', async (t) => {
  const ctx = spawnDialer(t)
  const { dialer, dialed } = ctx

  const peer = spawnPeer(ctx, 1, T0 - 5000)

  dialer.refresh()
  await dialer.flush()

  t.is(dialed.length, 1, 'first dial fired')
  t.ok(peer.connected, 'connected')

  const disconnectedAt = Date.now() + 60 * 1000 + 1

  ctx.connected.delete(toHex(peer.publicKey))
  peer.markDisconnected(true, null, disconnectedAt)
  dialer.reschedule(peer)

  t.is(peer._outboundAttempts, 0, 'stable session reset the ladder')
  t.ok(peer.shouldDial(disconnectedAt), 'peer says re-dial me')

  dialer.refresh(disconnectedAt)
  await dialer.flush(disconnectedAt)

  t.is(dialed.length, 2, 're-dialed after the drop')
})

test('a retry due during a dial is re-scheduled', async (t) => {
  const backoffDuration = Peer.backoffDuration
  Peer.backoffDuration = () => 5
  t.teardown(() => {
    Peer.backoffDuration = backoffDuration
  })

  let settle = null
  const done = new Promise((resolve) => {
    settle = resolve
  })

  let dials = 0

  const dialer = new Dialer(
    {
      async ondial(peer, now) {
        if (dials++ === 0) {
          await new Promise((resolve) => setTimeout(resolve, 20))
          return true
        } else {
          settle()
        }
      },
      ondialerror: () => {},
      isConnected: () => false
    },
    { jitter: 0 }
  )
  t.teardown(() => dialer.destroy())

  dialer.topicEnable(TOPIC)
  const peer = dialer.seen({ publicKey: asKey(1) }, TOPIC)

  await dialer.flush()
  t.is(dials, 1, 'first retry')
  t.ok(dialer._refreshTimer, 'due retry is re-scheduled')

  await done
  t.is(dials, 2, 'second retry')
  t.is(dialer._scheduled, peer.expiresAt, 'schedule for removal')
})

// TODO: this should be general rule of not dialing;
// want(topic) controls prioritization

test('want(topic) of 0 dials nothing', async (t) => {
  const ctx = spawnDialer(t, { suspended: true, handlers: { want: () => 0 } })
  const { dialer, dialed } = ctx

  for (let n = 1; n <= 5; n++) spawnPeer(ctx, n, T0)

  dialer.resume(T0)
  await dialer.flush(T0)

  t.is(dialed.length, 0, 'no dials')
})

test('want(topic) of 1 dials a single peer', async (t) => {
  const ctx = spawnDialer(t, {
    suspended: true,
    handlers: { want: () => 1 - ctx.connected.size }
  })
  const { dialer, dialed } = ctx

  for (let n = 1; n <= 5; n++) spawnPeer(ctx, n, T0)

  dialer.resume(T0)
  await dialer.flush(T0)

  t.is(dialed.length, 1, 'one dial')
})

test('want(topic) is budgeted per topic', async (t) => {
  const OTHER = b4a.alloc(32, 2)
  const ctx = spawnDialer(t, {
    suspended: true,
    handlers: { want: (topic) => (topic === toHex(OTHER) ? 1 : 0) }
  })
  const { dialer, dialed } = ctx

  dialer.topicEnable(OTHER)
  dialer.seen({ publicKey: asKey(1) }, TOPIC, T0)
  dialer.seen({ publicKey: asKey(2) }, OTHER, T0)

  dialer.resume(T0)
  await dialer.flush(T0)

  t.alike(
    dialed.map((p) => p.publicKey[0]),
    [2],
    'only the funded topic dialed'
  )
})

test('Dialer throttles when host is at max capacity', async (t) => {
  let cap = 2

  // the owner debits launches, not settles - launched work is its own state
  const ctx = spawnDialer(t, {
    handlers: { want: () => cap - ctx.dialed.length }
  })

  const { dialer, dialed } = ctx

  for (let n = 1; n <= 60; n++) {
    spawnPeer(ctx, n)
  }

  dialer.refresh()

  await dialer.flush()

  t.is(dialed.length, 2, 'dials upto capacity')

  cap = 4 // refill

  dialer.refresh()
  await dialer.flush()

  t.is(dialed.length, 4, 'refilled')
})

test('Dialer throttles when max inflight is at cap', async (t) => {
  const N_PEERS = 80
  const ctx = spawnDialer(t)
  const { dialer, dialed, maxInflight } = ctx

  for (let n = 1; n <= N_PEERS; n++) {
    spawnPeer(ctx, n)
  }

  // spam refresh every 500ms for 1 minute

  const now = Date.now()

  for (let i = 0; i < 60_000; i += 500) {
    dialer.refresh(now + i)
    await dialer.flush(now + i)

    if (dialed.length === N_PEERS) break
  }

  t.is(dialed.length, 80, 'all peers dialed')
  t.is(maxInflight(), 3, 'inflight is bounded')
})

test('Completed dial automatically calls refresh()', async (t) => {
  const ctx = spawnDialer(t, { autoSettle: false, maxParallel: 1 })
  const { dialer, dialed, pass } = ctx

  const first = spawnPeer(ctx, 1)
  const second = spawnPeer(ctx, 2)

  pass(first.publicKey)
  pass(second.publicKey)

  await dialer.flush()

  t.is(dialed.length, 2, 'slot release starts the deferred peer without another refresh')
})

test('flush() resolves when free budget is below the due peers', async (t) => {
  const ctx = spawnDialer(t, {
    suspended: true,
    handlers: { want: () => 4 - ctx.dialed.length }
  })
  const { dialer, dialed } = ctx

  for (let n = 1; n <= 10; n++) spawnPeer(ctx, n)

  dialer.resume()
  await dialer.flush()

  t.is(dialed.length, 4, 'dials up to the budget')
})

test('failed dial frees its budget for the next peer', async (t) => {
  const ctx = spawnDialer(t, {
    suspended: true,
    autoSettle: false,
    handlers: { want: () => 1 - ctx.connected.size }
  })
  const { dialer, dialed, fail, pass } = ctx

  fail(asKey(1))
  pass(asKey(2))
  spawnPeer(ctx, 1, T0 - 10_200) // dialed first, fails
  spawnPeer(ctx, 2, T0 - 10_100)

  dialer.resume()
  await dialer.flush()

  t.is(dialed.length, 2, 'dialed when the failed dial settles')

  await dialer.flush()

  t.is(ctx.connected.size, 1)
})

test('capped refresh() still collects expired peers', async (t) => {
  const ctx = spawnDialer(t, { suspended: true, handlers: { want: () => 0 } })
  const { dialer, dialed } = ctx

  const now = T0 + 20 * 60_000
  spawnPeer(ctx, 1, now - 10_000) // due, over budget
  const expired = spawnPeer(ctx, 2, now - 15 * 60_000 - 1)
  expired.markAttempt(true, { now: now - 5000 })(false, null, now - 5000) // sorted after 1

  dialer.resume(now)

  t.is(dialed.length, 0)
  t.absent(dialer.peers.has(toHex(asKey(2))), 'expired peer collected')
})

test('peer switched to relaying is automatically redialed', async (t) => {
  const dialed = []
  const dialer = new Dialer(
    {
      canRelay: () => true,
      ondial: async (peer, now) => {
        dialed.push(peer.forceRelaying)
        return 'HOLEPUNCH_ABORTED'
      },
      ondialerror: () => {}
    },
    { jitter: 0 }
  )

  dialer.topicEnable(TOPIC)
  t.teardown(() => dialer.destroy())

  dialer.seen({ publicKey: asKey(1) }, TOPIC, T0)
  await dialer.flush(T0)

  t.alike(dialed, [false, true], 'redialed through a relay')
})

test('flush() settles when a dial makes no attempt', async (t) => {
  const ctx = spawnDialer(t, {
    suspended: true,
    handlers: { ondial: async () => {} }
  })
  const { dialer } = ctx

  spawnPeer(ctx, 1)

  dialer.resume()
  await dialer.flush()

  t.pass('flush settled')
})

test('flush() waits for captured peers still waiting for a dial slot', async (t) => {
  const dials = [] // resolvers, one per started dial

  const ctx = spawnDialer(t, {
    // one slot: peers 2 and 3 are not yet inflight when flush() snapshots
    // inflight work, so only its captured peers hold it open
    maxParallel: 1,
    suspended: true,
    handlers: {
      ondial: () => new Promise((resolve) => dials.push(resolve))
    }
  })
  const { dialer } = ctx

  const T1 = T0 + 1000

  spawnPeer(ctx, 1, T1)
  spawnPeer(ctx, 2, T1)
  spawnPeer(ctx, 3, T1)

  dialer.resume(T1)

  let settled = false
  const flushed = dialer.flush(T1).then(() => {
    settled = true
  })

  await tick()
  t.is(dials.length, 1, 'first peer dialed')

  dials[0]()
  await tick()
  t.is(dials.length, 2, 'second peer dialed')
  t.absent(settled, 'flush waits for peers 2 and 3')

  dials[1]()
  await tick()
  t.is(dials.length, 3, 'third peer dialed')
  t.absent(settled, 'flush waits for peer 3')

  dials[2]()
  await flushed

  t.pass('flush settled after the last captured peer')
})

test('a dial interrupted by suspend is re-dialed on resume', async (t) => {
  const dialed = []
  let cancelInflight = null
  let onstart = null
  const started = new Promise((resolve) => {
    onstart = resolve
  })

  const ctx = spawnDialer(t, {
    handlers: {
      ondial: (peer) => {
        dialed.push(peer)
        if (dialed.length > 1) return false

        onstart()
        return new Promise((resolve) => {
          cancelInflight = resolve
        })
      }
    }
  })
  const { dialer } = ctx

  spawnPeer(ctx, 1)
  await started

  const suspended = dialer.suspend()
  cancelInflight(ERR_SUSPEND)
  await suspended

  dialer.resume()
  await dialer.flush()

  t.is(dialed.length, 2, 're-dialed after resume')
})

test('suspend after resetBackoff() does not underflow attempts', async (t) => {
  let cancelInflight = null
  let onstart = null
  const started = new Promise((resolve) => {
    onstart = resolve
  })

  const ctx = spawnDialer(t, {
    handlers: {
      ondial: () => {
        onstart()
        return new Promise((resolve) => {
          cancelInflight = resolve
        })
      }
    }
  })
  const { dialer } = ctx

  const peer = spawnPeer(ctx, 1)
  await started

  dialer.resetBackoff() // network came online
  const suspended = dialer.suspend()
  cancelInflight(ERR_SUSPEND)
  await suspended

  t.is(peer._outboundAttempts, 0)
})

test('peer not yet due is scheduled', (t) => {
  const ctx = spawnDialer(t, { suspended: true })
  const { dialer } = ctx

  const now = Date.now()
  const peer = spawnPeer(ctx, 1, now)

  dialer.resume(now - 1) // 'now' read before the peer became due

  t.is(dialer._scheduled, peer.retryAt)
})

test('gc fully releases an expired peer', (t) => {
  for (const banned of [false, true]) {
    const label = banned ? 'banned' : 'unbanned'
    const ctx = spawnDialer(t, { handlers: { want: () => 0 } })
    const { dialer } = ctx

    const peer = spawnPeer(ctx, 1, T0)

    if (banned) {
      peer.setBanned('test', T0)
      dialer.reschedule(peer)
    }

    dialer.refresh(peer.expiresAt + 1)

    t.is(dialer.peers.size, 0, `${label}: released from peers`)
    t.absent(dialer._expiries.has(peer), `${label}: released from expiries`)

    for (const queue of dialer._queues.values()) {
      t.absent(queue.has(peer), `${label}: released from queue`)
    }
  }
})

test('connected peer is removed from the dial queue', async (t) => {
  const ctx = spawnDialer(t)
  const { dialer } = ctx

  const peer = spawnPeer(ctx, 1, T0)
  const queue = dialer._queues.get(toHex(TOPIC))

  t.ok(queue.has(peer), 'queued before the dial')

  dialer.refresh(T0)
  await dialer.flush(T0)

  t.ok(peer.connected, 'dial settled as connected')
  t.absent(queue.has(peer), 'connected peer left the dial queue')
})

test('banned peer is removed from the dial queue', (t) => {
  const ctx = spawnDialer(t)
  const { dialer } = ctx

  const peer = spawnPeer(ctx, 1, T0)
  const queue = dialer._queues.get(toHex(TOPIC))

  t.ok(queue.has(peer), 'queued before the ban')

  peer.setBanned('hammering', T0)
  dialer.reschedule(peer)

  t.absent(queue.has(peer), 'banned peer left the dial queue')
})

test('disconnected peer returns to the dial queue', async (t) => {
  const ctx = spawnDialer(t)
  const { dialer, connected } = ctx

  const peer = spawnPeer(ctx, 1, T0)
  const queue = dialer._queues.get(toHex(TOPIC))

  dialer.refresh(T0)
  await dialer.flush(T0)

  t.ok(peer.connected, 'dial settled as connected')

  connected.delete(toHex(peer.publicKey))
  peer.markDisconnected(true, null, T0 + 1000)
  dialer.reschedule(peer)

  t.ok(dialer._queues.get(toHex(TOPIC)).has(peer), 'disconnected peer is queued again')
})

test('connected peer is removed from the expiration queue', async (t) => {
  const ctx = spawnDialer(t)
  const { dialer } = ctx

  const peer = spawnPeer(ctx, 1, T0)

  t.ok(dialer._expiries.has(peer), 'tracked before the dial')

  dialer.refresh(T0)
  await dialer.flush(T0)

  t.ok(peer.connected, 'dial settled as connected')
  t.absent(dialer._expiries.has(peer), 'connected peer left the expiration queue')
})

test('incoming peer is tracked for gc but never queued for dialing', (t) => {
  const OTHER = b4a.alloc(32, 2)
  const ctx = spawnDialer(t)
  const { dialer } = ctx

  dialer.topicEnable(OTHER)
  spawnPeer(ctx, 1, T0) // announced peer, creates the topic queue
  dialer.seen({ publicKey: asKey(1) }, OTHER, T0)

  const peer = dialer.lookup(asKey(2)) // server path: no seen(), no topic

  t.is(peer._topics.size, 0, 'no topic for an incoming peer')
  t.is(dialer._queues.size, 2, 'both dial queues are present to check')

  for (const queue of dialer._queues.values()) {
    t.absent(queue.has(peer), 'not in a dial queue')
  }

  t.ok(dialer._expiries.has(peer), 'tracked by gc')
  t.is(dialer._expiries.first(), peer, 'ahead of announced peers, on its grace period')
})

test('disconnected peer returns to the expiration queue', async (t) => {
  const ctx = spawnDialer(t)
  const { dialer, connected } = ctx

  const peer = spawnPeer(ctx, 1, T0)

  dialer.refresh(T0)
  await dialer.flush(T0)

  t.ok(peer.connected, 'dial settled as connected')

  connected.delete(toHex(peer.publicKey))
  peer.markDisconnected(true, null, T0 + 1000)
  dialer.reschedule(peer)

  t.ok(dialer._expiries.has(peer), 'disconnected peer is gc tracked again')
})

test('connected peer leaves every dial queue it was in', async (t) => {
  const OTHER = b4a.alloc(32, 2)
  const ctx = spawnDialer(t)
  const { dialer, connected } = ctx

  dialer.topicEnable(OTHER)
  const peer = spawnPeer(ctx, 1, T0)
  dialer.seen({ publicKey: asKey(1) }, OTHER, T0)

  const queues = [dialer._queues.get(toHex(TOPIC)), dialer._queues.get(toHex(OTHER))]

  for (const queue of queues) t.ok(queue.has(peer), 'queued on both topics')

  dialer.refresh(T0)
  await dialer.flush(T0)

  t.ok(peer.connected, 'dial settled as connected')
  for (const queue of queues) t.absent(queue.has(peer), 'left both topics')

  connected.delete(toHex(peer.publicKey))
  peer.markDisconnected(true, null, T0 + 1000)
  dialer.reschedule(peer)

  for (const topic of [TOPIC, OTHER]) {
    t.ok(dialer._queues.get(toHex(topic)).has(peer), 'requeued on both topics')
  }
})

test('banned peer leaves every dial queue it was in', (t) => {
  const OTHER = b4a.alloc(32, 2)
  const ctx = spawnDialer(t)
  const { dialer } = ctx

  dialer.topicEnable(OTHER)
  const peer = spawnPeer(ctx, 1, T0)
  dialer.seen({ publicKey: asKey(1) }, OTHER, T0)

  const queues = [dialer._queues.get(toHex(TOPIC)), dialer._queues.get(toHex(OTHER))]

  for (const queue of queues) t.ok(queue.has(peer), 'queued on both topics')

  peer.setBanned('hammering', T0)
  dialer.reschedule(peer)

  t.is(peer._topics.size, 0, 'ban cleared the topics')
  for (const queue of queues) t.absent(queue.has(peer), 'left both topics')
})

test('a peer due only for expiry still schedules a wake', (t) => {
  const ctx = spawnDialer(t, { suspended: true })
  const { dialer } = ctx

  const peer = spawnPeer(ctx, 1, T0)
  peer.markAttempt(true)(true, 'ETIMEDOUT', T0)

  // backoff past the expiry, so retryAt alone would never wake it
  peer.attemptedAt = peer.expiresAt + 60_000
  dialer.reschedule(peer)

  t.ok(peer.retryAt > peer.expiresAt, 'retry is beyond the expiry')

  dialer.resume(T0)

  t.is(dialer._scheduled, peer.expiresAt, 'wake armed for the expiry')
})

test('flush() resolves for a peer scheduled on two topics', async (t) => {
  const OTHER = b4a.alloc(32, 2)
  const ctx = spawnDialer(t, { suspended: true })
  const { dialer } = ctx

  dialer.topicEnable(OTHER)
  dialer.seen({ publicKey: asKey(1) }, TOPIC, T0)
  dialer.seen({ publicKey: asKey(1) }, OTHER, T0)

  dialer.resume(T0)
  await dialer.flush(T0)

  t.is(ctx.dialed.length, 1, 'one dial settled both topics')
})

test('flush() resolves when the captured dial fails', async (t) => {
  const ctx = spawnDialer(t, { autoSettle: false })
  const { dialer, failures, fail } = ctx

  fail(asKey(1))
  dialer.seen({ publicKey: asKey(1) }, TOPIC, T0)

  await dialer.flush(T0)

  t.is(failures.length, 1, 'captured work completed by the failed attempt')
})

test('flush() resolves when a captured peer is banned before its dial', async (t) => {
  const ctx = spawnDialer(t, { maxParallel: 1, handlers: { want: () => 3 } })
  const { dialer } = ctx

  dialer.seen({ publicKey: asKey(1) }, TOPIC, T0 - 100) // takes the only slot
  const peer2 = dialer.seen({ publicKey: asKey(2) }, TOPIC, T0) // slot-blocked

  const flushed = dialer.flush(T0)

  peer2.setBanned('test', T0)
  dialer.reschedule(peer2)

  await flushed

  t.ok(peer2.isBanned, 'captured peer exited by ban')
  t.is(ctx.connected.size, 1, 'slot holder connected')
})

test('flush() resolves when a captured peer expires before its dial', async (t) => {
  let onConnect = null
  const connected = new Promise((resolve) => {
    onConnect = resolve
  })

  const ctx = spawnDialer(t, {
    maxParallel: 1,
    handlers: { want: () => 3 },
    onsettle: () => onConnect()
  })
  const { dialer } = ctx

  dialer.seen({ publicKey: asKey(1) }, TOPIC, T0 - 100) // takes the only slot
  const peer2 = dialer.seen({ publicKey: asKey(2) }, TOPIC, T0) // slot-blocked

  const flushed = dialer.flush(T0)

  await connected // slot holder done; exempt from the sweep below
  for (let i = 0; i < 10; i++) await Promise.resolve() // let reschedule(connected) land
  dialer.refresh(peer2.expiresAt)

  await flushed

  t.is(dialer.peers.size, 1, 'captured peer exited by gc')
})

test('flush() resolves when the captured peer connects through another topic', async (t) => {
  const OTHER = b4a.alloc(32, 2)
  const wants = { [toHex(TOPIC)]: 2, [toHex(OTHER)]: 1 }

  const ctx = spawnDialer(t, { handlers: { want: (topic) => wants[topic] } })
  const { dialer } = ctx

  dialer.topicEnable(OTHER)

  const peer = dialer.seen({ publicKey: asKey(1) }, OTHER, T0) // dialed through topic B
  dialer.seen({ publicKey: asKey(1) }, TOPIC, T0)

  await dialer.flush(T0)

  t.ok(peer.connected, 'captured work completed by the connect on topic B')
})

test('flush() settles after its topic is left', async (t) => {
  const ctx = spawnDialer(t, { maxParallel: 1, handlers: { want: () => 1 } })
  const { dialer } = ctx

  for (let n = 1; n <= 3; n++) dialer.seen({ publicKey: asKey(n) }, TOPIC, T0)
  dialer.resume(T0)

  const flushed = dialer.flush(T0)
  dialer.topicDisable(toHex(TOPIC))
  dialer.refresh(T0)

  const result = await Promise.race([
    flushed.then(() => 'flushed'),
    new Promise((r) => setTimeout(() => r('HANGS'), 10 * 1000))
  ])

  t.is(result, 'flushed', 'flush settled')
})

test('peers are dialed in retry order across topics', async (t) => {
  const OTHER = b4a.alloc(32, 2)
  const ctx = spawnDialer(t, { suspended: true, maxParallel: 1 })
  const { dialer, dialed } = ctx

  dialer.topicEnable(OTHER)

  spawnPeer(ctx, 1, T0 - 100) // topic A, due later than peer 3
  spawnPeer(ctx, 2, T0 - 50)
  dialer.seen({ publicKey: asKey(3) }, OTHER, T0 - 1000) // earliest, on the late queue

  dialer.resume(T0)
  await dialer.flush(T0)

  t.alike(
    dialed.map((p) => p.publicKey[0]),
    [3, 1, 2],
    'retry order, not topic insertion order'
  )
})

test('gc releases a queue with its last peer', (t) => {
  const ctx = spawnDialer(t)
  const { dialer } = ctx

  const peer = spawnPeer(ctx, 1, T0)

  t.is(dialer._queues.size, 1, 'queue created')

  dialer.refresh(peer.expiresAt)

  t.is(dialer.peers.size, 0, 'peer collected')
  t.is(dialer._queues.size, 0, 'queue released with it')
})

test('a disabled topic does not schedule retry wakes', (t) => {
  const ctx = spawnDialer(t, { suspended: true })
  const { dialer } = ctx

  const peer = spawnPeer(ctx, 1, T0)
  peer.markAttempt(true)(true, 'ETIMEDOUT', T0) // retryAt moves past now
  dialer.reschedule(peer)

  dialer.topicDisable(TOPIC)
  dialer.resume(T0)

  t.is(dialer._scheduled, peer.expiresAt, 'only the expiry wake armed')
})

test('reschedule survives a pruned queue', async (t) => {
  const ctx = spawnDialer(t)
  const { dialer, connected } = ctx

  const peer1 = spawnPeer(ctx, 1, T0)
  dialer.refresh(T0)
  await dialer.flush(T0)

  t.ok(peer1.connected, 'peer 1 connected - off-queue, topic retained')

  const peer2 = spawnPeer(ctx, 2, T0)
  dialer.refresh(peer2.expiresAt) // collects peer 2, prunes the emptied queue

  t.is(dialer._queues.size, 0, 'queue pruned')

  connected.delete(toHex(peer1.publicKey))
  peer1.markDisconnected(true, null, T0 + 1000)
  dialer.reschedule(peer1) // re-add path hits the pruned queue

  t.ok(dialer._queues.size >= 0, 'reschedule did not throw')
})

test('a queue emptied by connect is released', async (t) => {
  const ctx = spawnDialer(t)
  const { dialer } = ctx

  const peer = spawnPeer(ctx, 1, T0)
  dialer.refresh(T0)
  await dialer.flush(T0)

  t.ok(peer.connected, 'the only peer connected')
  t.is(dialer._queues.size, 0, 'empty queue released')
})

function spawnDialer(
  t,
  {
    maxParallel = 3,
    jitter = 0,
    suspended = false,
    autoSettle = true,
    handlers: _handlers = {},
    onsettle = () => {}
  } = {}
) {
  const dialed = []
  const errors = []
  const failures = []
  const connected = new Set()
  const allowed = new Set()
  const blocked = new Set()
  let settled = 0
  let maxInflight = 0

  const handlers = {
    ondial: (peer, now) => {
      dialed.push(peer)
      const startedAt = Date.now()
      const key = toHex(peer.publicKey)

      maxInflight = Math.max(maxInflight, dialed.length - settled)

      const attemptSuccess = () => {
        settled++
        const doneAt = now + Date.now() - startedAt
        connected.add(key)
        peer.markConnected(true, doneAt) // Connection.on('open')
        onsettle(true, settled)
      }

      const attemptFailed = (err) => {
        settled++
        failures.push(key)
        onsettle(false, settled)
        return err
      }

      if (autoSettle || allowed.delete(key)) {
        return Promise.resolve().then(attemptSuccess)
      }

      // dial failure
      if (blocked.delete(key)) {
        return Promise.resolve().then(() => attemptFailed(new Error('blocked')))
      }
    },

    ondialerror: (err) => errors.push(err),
    isConnected: (k) => connected.has(toHex(k)),
    isSelf: (publicKey) => b4a.equals(publicKey, SELF),

    ..._handlers
  }

  const dialer = new Dialer(handlers, { maxParallel, jitter, suspended })
  dialer.topicEnable(TOPIC)

  t.teardown(() => dialer.destroy())

  return {
    dialer,
    dialed,
    failures,
    errors,
    connected,
    maxInflight: () => maxInflight,
    fail(publicKey) {
      blocked.add(toHex(publicKey))
    },
    pass(publicKey) {
      allowed.add(toHex(publicKey))
    }
  }
}

function spawnPeer(ctx, n, lastSeenAt) {
  ctx.dialer.seen({ publicKey: asKey(n) }, TOPIC, lastSeenAt)
  return ctx.dialer.lookup(asKey(n))
}

function tick() {
  return new Promise((resolve) => setImmediate(resolve))
}

test('scanned peer is dialed past the budget', async (t) => {
  const SCAN = b4a.alloc(32, 2)
  const wants = { [toHex(TOPIC)]: 0, [toHex(SCAN)]: 1 }
  const ctx = spawnDialer(t, { handlers: { want: (topic) => wants[topic] } })
  const { dialer, dialed } = ctx

  dialer.topicEnable(SCAN)

  spawnPeer(ctx, 1, T0)
  dialer.seen({ publicKey: asKey(2) }, SCAN, T0)

  await dialer.flush(T0)

  t.alike(
    dialed.map((p) => p.publicKey[0]),
    [2]
  )
})

test('scanned peers are captured by flush', async (t) => {
  const SCAN = b4a.alloc(32, 2)
  const wants = { [toHex(TOPIC)]: 0, [toHex(SCAN)]: 10 }
  const ctx = spawnDialer(t, { handlers: { want: (topic) => wants[topic] } })
  const { dialer, dialed } = ctx

  dialer.topicEnable(SCAN)

  for (let n = 1; n <= 10; n++) {
    dialer.seen({ publicKey: asKey(n) }, SCAN, T0)
  }

  await dialer.flush(T0)

  t.is(dialed.length, 10, 'all 10 peers dialed')
})

test('prioritized peer is not dialed when want() returns 0', async (t) => {
  const ctx = spawnDialer(t, { handlers: { want: () => 0 } })
  const { dialer, dialed } = ctx

  dialer.seen({ publicKey: asKey(1) }, TOPIC, T0)

  await dialer.flush(T0)

  t.is(dialed.length, 0)
})

test('a peer that comes due during refresh() is scheduled', (t) => {
  const ctx = spawnDialer(t, { suspended: true })
  const { dialer } = ctx

  const now = Date.now()
  const peer = spawnPeer(ctx, 1, now)

  dialer.resume(now - 1) // now read before the peer came due

  t.is(dialer._scheduled, peer.retryAt)
})

test('suspend() cancels dials', async (t) => {
  const ctx = spawnDialer(t, { jitter: 1000 })
  const { dialer } = ctx

  spawnPeer(ctx, 1)
  dialer.suspend()

  await new Promise((resolve) => setImmediate(resolve))

  t.is(dialer.inflight, 0)
})

test('suspend() releases pending flush requests', async (t) => {
  const ctx = spawnDialer(t, { suspended: true })
  const { dialer } = ctx

  const now = Date.now()
  spawnPeer(ctx, 1, now)

  dialer.resume(now - 1) // peer not yet due, not dialed
  const flushed = dialer.flush(now)

  await dialer.suspend()
  await flushed

  t.pass()
})
