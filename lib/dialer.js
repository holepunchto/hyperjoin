const { toHex } = require('b4a')
const Peer = require('./peer')
const OrderedSet = require('./ordered-set')

const MAX_PARALLEL = 3
const MIN_REFRESH_INTERVAL = 1000

class Queue {
  constructor(isEligable) {
    this.peers = new OrderedSet((peer) => peer.retryAt)

    this._isEligable = isEligable

    // cursors
    this.processed = -1
    this.flushreqs = []
    this.throttled = false
  }

  add(peer) {
    this.peers.add(peer)
  }

  delete(peer) {
    this.peers.delete(peer)
  }

  async flush(now) {
    // queue is externally held - no peers are eligable
    // resolve when inflights complete
    if (this.throttled) return

    let target = -1

    // slow loop! Don't use Dialer.flush() outside of tests
    for (const peer of this.peers) {
      if (!this._isEligable(peer, now)) continue

      if (peer.retryAt > target) target = peer.retryAt
    }

    if (target === -1) return

    if (this.flushreqs.length) {
      const { target: prevTarget, promise } = this.flushreqs[this.flushreqs.length - 1]

      // de-dupe prior work
      if (target <= prevTarget) return promise
    }

    if (target <= this.processed) return // no work, no-op

    // create snapshot of known work
    let done = null
    const promise = new Promise((resolve) => {
      done = resolve
    })

    this.flushreqs.push({ target, promise, done })

    return promise
  }

  settle(upto) {
    this.processed = Math.max(this.processed, upto)

    while (this.flushreqs.length) {
      const { target } = this.flushreqs[0]
      if (target > this.processed) break

      // defer to last
      if (target === this.processed) {
        let n = 0

        for (const peer of this.peers) {
          if (!this._isEligable(peer, this.processed)) continue

          if (peer.retryAt === this.processed) n++
        }

        if (n) return
      }

      // settle pending flush
      const { done } = this.flushreqs.shift()
      done()
    }
  }

  async drain(upto = Infinity) {
    while (this.flushreqs.length) {
      if (this.flushreqs[0].target > upto) break
      const { done } = this.flushreqs.shift()
      done()
    }
  }
}

class Dialer {
  constructor(handlers, opts = {}) {
    const {
      ondial = async (peer) => {},
      isConnected = (hex) => false,
      want = () => Infinity,
      canRelay = () => false,
      onban = (peer) => {},
      ondialerror = (err) => {
        throw err
      }
    } = handlers

    this._ondial = ondial
    this._ondialerror = ondialerror
    this._isConnected = isConnected
    this._canRelay = canRelay
    this._onban = onban
    this._want = want

    const { suspended = false, maxParallel = MAX_PARALLEL, jitter = 500 } = opts

    this._activeTopics = new Set()

    this.jitter = jitter

    this.peers = new Map() // hex(peerId) -> Peer
    this._isEligable = this._isEligable.bind(this)

    this._queues = new Map()
    this._expiries = new OrderedSet((peer) => peer.expiresAt)
    this.suspended = suspended
    this.destroyed = false

    this._slots = new Semaphore(maxParallel)

    // cursors
    this._scheduled = -1
    this._inflightWork = new Set()

    if (!this.suspended) this._start()
  }

  get inflight() {
    return this._inflightWork.size
  }

  reschedule(peer) {
    if (!this.peers.has(toHex(peer.publicKey))) return

    this._expiries.delete(peer)

    for (const queue of this._queues.values()) {
      queue.delete(peer)
    }

    if (!peer.connected) this._expiries.add(peer)

    if (peer.isBanned) {
      if (!peer._banReported) {
        peer._banReported = true
        this._onban(peer)
      }

      return
    }

    if (!peer.connected) {
      for (const topic of peer._topics.keys()) {
        this._queues.get(topic).add(peer)
      }
    }
  }

  lookup(publicKey, relayAddresses) {
    const key = toHex(publicKey)

    let peer = this.peers.get(key)
    if (!peer) {
      peer = new Peer(publicKey)
      this.peers.set(key, peer)
      this._expiries.add(peer)
    }

    // new is always better
    if (relayAddresses && !peer.isBanned) peer.updateRelays(relayAddresses)

    return peer
  }

  seen(dhtPeer, topic, now = Date.now()) {
    const { publicKey, relayAddresses } = dhtPeer
    const peer = this.lookup(publicKey, relayAddresses)

    const hex = toHex(topic)
    if (!this._queues.has(hex)) this._queues.set(hex, new Queue(this._isEligable))

    peer.observe(topic, now)
    this.reschedule(peer)
    this.refresh(now)

    return peer
  }

  _start() {
    this.refresh()
  }

  flush(now = Date.now()) {
    const pending = [Promise.all(this._inflightWork)]

    for (const [topic, queue] of this._queues) {
      if (!this._activeTopics.has(topic)) continue

      pending.push(queue.flush(now))
    }

    return Promise.all(pending)
  }

  refresh(now = Date.now()) {
    if (this._refreshTimer) clearTimeout(this._refreshTimer)
    this._refreshTimer = null

    if (this.suspended) return false
    if (!this.peers.size) return false // no peers

    // collect garbage

    const expired = this._expiries.upTo(now)

    for (const peer of expired) {
      if (!peer.isExpired(now)) throw new Error('Assert fail') /* TODO: continue */

      this._expiries.delete(peer)

      for (const queue of this._queues.values()) {
        queue.peers.delete(peer)
      }

      this.peers.delete(toHex(peer.publicKey))
    }

    // select dials

    for (const [topic, queue] of this._queues) {
      if (this._slots.isFull) break
      if (!this._activeTopics.has(topic)) continue

      this._processQueue(topic, queue, now)
    }

    // auto-refresh

    this._scheduleRefresh(now)
  }

  _processQueue(topic, queue, now = Date.now()) {
    // future|cancellable work is not scheduled
    const wanted = this._want(topic)
    const pending = queue.peers.upTo(now)
    let dialed = this._inflightWork.size

    for (const peer of pending) {
      // max inflight reached
      if (this._slots.isFull) {
        break
      }

      // max capacity achieved
      if (wanted - dialed <= 0) {
        queue.throttled = true

        // resolve all flush requests
        const inflight = Promise.all(this._inflightWork)
        inflight.then(() => queue.drain())

        break
      }
      queue.throttled = false

      // not eligable
      if (!this._isEligable(peer, now)) continue

      // already queued
      const previousVisit = peer._refreshedAt
      peer._refreshedAt = now
      if (previousVisit >= peer.retryAt) continue

      // dial!
      const startedAt = Date.now()
      const attempt = this._dial(peer, topic, now)
        .catch(this._ondialerror)
        .finally(() => {
          this._inflightWork.delete(attempt)
          this.refresh(now + (Date.now() - startedAt))
        })

      this._inflightWork.add(attempt)
      dialed++
    }

    // drains aborted dials (gc|ban)
    if (!queue.throttled && this._inflightWork.size === 0) queue.drain(now)

    return dialed
  }

  _isEligable(peer, now) {
    if (this.suspended) return false

    // TODO: why is peer.connected not used here?
    // already connected
    if (this._isConnected(peer.publicKey)) return false

    if (!this._hasActiveTopic(peer)) return false

    return peer.shouldDial(now)
  }

  _hasActiveTopic(peer) {
    for (const hex of peer._topics.keys()) {
      if (this._activeTopics.has(hex)) return true
    }

    return false
  }

  async _dial(peer, topic, now = Date.now()) {
    const waitStart = Date.now()
    await this._slots.acquire() // MAX_PARALLEL

    if (this.jitter > 0) {
      await new Promise((resolve) => setTimeout(resolve, Math.random() * this.jitter))
    }

    let postWait = now + (Date.now() - waitStart)

    const { retryAt } = peer

    const actionComplete = () => {
      // TODO: settle in all known queues w/o advancing past pending work
      this._queues.get(topic).settle(retryAt)
      this._slots.release()
    }

    if (!this._isEligable(peer, postWait) || this._want(topic) < 1) {
      peer._refreshedAt = -1 // let refresh() re-process
      actionComplete()
      return
    }

    const attemptDone = peer.markAttempt(true, { canRelay: this._canRelay() })
    this.reschedule(peer)

    try {
      const dialFailed = await this._ondial(peer, postWait)
      postWait = now + (Date.now() - waitStart)
      attemptDone(!!dialFailed, dialFailed, postWait)
      this.reschedule(peer)
    } catch (err) {
      attemptDone(true)
      this.reschedule(peer)
      this._ondialerror(err)
    }

    postWait = now + (Date.now() - waitStart)

    actionComplete()
  }

  _scheduleRefresh(now = Date.now()) {
    if (this.suspended) return
    if (this._refreshTimer) return // already scheduled

    let nextEvent = Infinity

    const peer = this._expiries.after(now)
    if (peer) nextEvent = peer.expiresAt

    for (const queue of this._queues.values()) {
      const peer = queue.peers.after(now)
      if (peer && peer.retryAt < nextEvent) nextEvent = peer.retryAt
    }

    if (nextEvent === Infinity) return

    const delay = Math.min(nextEvent - now, MIN_REFRESH_INTERVAL)

    this._refreshTimer = setTimeout(() => this.refresh(), delay)

    this._scheduled = nextEvent
  }

  suspend() {
    this.suspended = true
    const suspended = this.flush()

    if (this._refreshTimer) clearTimeout(this._refreshTimer)
    this._refreshTimer = null

    return suspended
  }

  resume(now = Date.now()) {
    this.suspended = false
    this.refresh(now)
  }

  resetBackoff(since = 0) {
    for (const peer of this.peers.values()) {
      if (Math.max(peer.attemptedAt, peer.disconnectedAt) < since) continue

      peer.resetAttempts()
      this.reschedule(peer)
    }
    this.refresh()
  }

  topicEnable(topic) {
    if (typeof topic !== 'string') topic = toHex(topic)
    this._activeTopics.add(topic)
  }

  topicDisable(topic) {
    if (typeof topic !== 'string') topic = toHex(topic)
    this._activeTopics.delete(topic)
  }

  destroy() {
    this.suspend()
  }
}

class Semaphore {
  constructor(permits = 3) {
    this.n = permits
    this.queue = []
  }

  get isFull() {
    return this.queue.length >= this.n
  }

  acquire() {
    if (this.n > 0) {
      this.n--
      return Promise.resolve()
    }
    return new Promise((resolve) => this.queue.push(resolve))
  }

  release() {
    const next = this.queue.shift()
    if (next) next()
    else this.n++
  }
}

module.exports = Dialer
