const { toHex } = require('b4a')
const Peer = require('./peer')
const OrderedSet = require('./ordered-set')

const MAX_PARALLEL = 3
const MIN_REFRESH_INTERVAL = 1000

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

    this._queues = new Map()
    this._expiries = new OrderedSet((peer) => peer.expiresAt)
    this.suspended = suspended
    this.destroyed = false

    this._maxParallel = maxParallel
    this._slots = new Semaphore(maxParallel)

    // cursors
    this._scheduled = -1
    this._inflightWork = new Set()
    this._flushes = new Set() // { waiting: Set<peer>, done }

    if (!this.suspended) this._start()
  }

  get inflight() {
    return this._inflightWork.size
  }

  reschedule(peer) {
    if (!this.peers.has(toHex(peer.publicKey))) return

    this._expiries.delete(peer)

    for (const [hex, queue] of this._queues) {
      queue.delete(peer)
      if (queue.size === 0) this._queues.delete(hex)
    }

    if (!peer.connected) this._expiries.add(peer)
    else this._settleFlushes(peer) // exited

    if (peer.isBanned) {
      this._settleFlushes(peer) // exited
      if (!peer._banReported) {
        peer._banReported = true
        this._onban(peer)
      }

      return
    }

    if (!peer.connected) {
      for (const topic of peer._topics.keys()) {
        let queue = this._queues.get(topic)
        if (!queue) {
          queue = createPeerQueue()
          this._queues.set(topic, queue)
        }

        queue.add(peer)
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
    if (!this._queues.has(hex)) this._queues.set(hex, createPeerQueue())

    peer.observe(topic, now)
    this.reschedule(peer)
    this.refresh(now)

    return peer
  }

  _start() {
    this.refresh()
  }

  flush(now = Date.now()) {
    const inflight = Promise.all(this._inflightWork)
    const captured = new Set()

    if (this.suspended) return inflight

    for (const [topic, queue] of this._queues) {
      if (!this._activeTopics.has(topic)) continue

      for (const peer of queue.upTo(now)) {
        if (!this._isEligable(peer, now)) continue

        captured.add(peer)
      }
    }

    if (captured.size === 0) return inflight

    let done = null
    const promise = new Promise((resolve) => {
      done = resolve
    })

    this._flushes.add({ waiting: captured, done })

    return Promise.all([inflight, promise])
  }

  _settleFlushes(peer) {
    for (const req of this._flushes) {
      if (!req.waiting.delete(peer)) continue

      if (req.waiting.size === 0) {
        this._flushes.delete(req)
        req.done()
      }
    }
  }

  refresh(now = Date.now()) {
    if (this._refreshTimer) clearTimeout(this._refreshTimer)
    this._refreshTimer = null

    if (this.suspended) return false
    if (!this.peers.size) return false // no peers

    // collect garbage

    const expired = this._expiries.upTo(now)

    for (const peer of expired) {
      if (!peer.isExpired(now)) continue

      this._expiries.delete(peer)

      for (const [hex, queue] of this._queues) {
        queue.delete(peer)
        if (queue.size === 0) this._queues.delete(hex)
      }

      this.peers.delete(toHex(peer.publicKey))
      this._settleFlushes(peer) // exited
    }

    const freeSlots = this._maxParallel - this.inflight
    const selected = createPeerQueue()
    const topicOf = new Map()

    for (const [topic, queue] of this._queues) {
      if (!this._activeTopics.has(topic)) continue

      const pending = queue.upTo(now)
      if (pending.length === 0) continue

      const wanted = this._want(topic)

      // drain throttled queue - flush-requests cannot be completed
      if (wanted <= 0 && this._flushes.size) {
        for (const parked of pending) {
          if (parked.isDialing) continue
          this._settleFlushes(parked)
        }
      }

      let budget = Math.min(wanted, freeSlots)

      for (const peer of pending) {
        if (budget <= 0) break
        if (topicOf.has(peer)) continue // dedupe - already selected
        if (!this._isEligable(peer, now)) continue
        if (peer._refreshedAt >= peer.retryAt) continue

        selected.add(peer)
        topicOf.set(peer, topic)
        budget--
      }
    }

    for (const peer of selected) {
      if (this._slots.isFull) break

      peer._refreshedAt = now

      // dial!
      const startedAt = Date.now()
      const attempt = this._dial(peer, topicOf.get(peer), now)
        .then((attempted) => {
          if (!attempted) peer._refreshedAt = -1 // retry
        })
        .catch(this._ondialerror)
        .finally(() => {
          this._inflightWork.delete(attempt)
          this.refresh(now + (Date.now() - startedAt))
        })

      this._inflightWork.add(attempt)
    }

    // auto-refresh

    this._scheduleRefresh(now)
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
    if (this.suspended) return false

    const waitStart = Date.now()

    await this._slots.acquire() // MAX_PARALLEL

    if (this.suspended) {
      this._slots.release()
      return false
    }

    if (this.jitter > 0) {
      await new Promise((resolve) => setTimeout(resolve, Math.random() * this.jitter))

      if (this.suspended) {
        this._slots.release()
        return false
      }
    }

    let postWait = now + (Date.now() - waitStart)

    if (!this._isEligable(peer, postWait) || this._want(topic) < 1) {
      peer._refreshedAt = -1 // let refresh() re-process
      this._slots.release()
      return false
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

    this._settleFlushes(peer)
    this._slots.release()

    return true
  }

  _scheduleRefresh(now = Date.now()) {
    if (this.suspended) return
    if (this._refreshTimer) return // already scheduled

    let nextEvent = Infinity

    const peer = this._expiries.after(now)
    if (peer) nextEvent = peer.expiresAt

    for (const [topic, queue] of this._queues) {
      if (!this._activeTopics.has(topic)) continue

      const peer = queue.after(now)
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

    // drain queues
    for (const req of this._flushes) {
      this._flushes.delete(req)
      req.done()
    }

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

    const queue = this._queues.get(topic)
    if (!queue || this._flushes.size === 0) return

    // captured work loses its dial path with the topic
    for (const peer of queue) {
      if (this._hasActiveTopic(peer)) continue
      this._settleFlushes(peer)
    }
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

function createPeerQueue() {
  return new OrderedSet((peer) => peer.retryAt)
}

module.exports = Dialer
