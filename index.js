const ReadyResource = require('ready-resource')
const DHT = require('hyperdht')
const Dialer = require('./lib/dialer')
const Connection = require('./lib/connection')
const Session = require('./lib/session')
const safetyCatch = require('safety-catch')

const b4a = require('b4a')
const { sortConnections } = require('./lib/heuristics')
const { toHex } = b4a

const AUTO_REFRESH_INTERVAL = 5000

// sessions
const DEFAULT_AUTO_SLOTS = 8
const DEFAULT_SWARM_GC_IDLE_TIME = 30 * 1000

const DEFAULT_DISCOVERY_TIMEOUT = 60 * 1000
const UPDATED_DISCOVERY_TIMEOUT = 10 * 1000
const DISCOVERY_STARTUP_DELAY = 5 * 1000 // 5s
const AUTO_STARTUP_DELAY = 5 * 1000 // 5s
const MIN_ACTIVE_TIME = 30 * 1000

const DHT_FAST_RETRY = 0 // disabled

// connections
const MIN_CONNECTIONS = 30
const MAX_CONNECTIONS = 40
const ERR_DUPLICATE = 'DuplicateConnection'
const ERR_IDLE = 'IdleConnection'
const ERR_DESTROYED = 'ReplicatorDestroyed'
const ERR_SUSPEND = 'SuspendDrop'
const ERR_MAXPEERS = 'MaxPeersCap'

module.exports = class Replicator extends ReadyResource {
  constructor(rootStore, opts = {}) {
    super()

    const {
      seed,
      keyPair,
      relayThrough,
      minConnections = MIN_CONNECTIONS,
      maxConnections = MAX_CONNECTIONS,
      maxParallel,
      firewall = allowAll,
      suspended,
      autoswarm = true,
      manual = false,
      interval = AUTO_REFRESH_INTERVAL,
      gcDisabled = false,

      // Discovery
      defaultDiscoveryTimeout = DEFAULT_DISCOVERY_TIMEOUT,
      updatedDiscoveryTimeout = UPDATED_DISCOVERY_TIMEOUT,
      discoveryStartupDelay = DISCOVERY_STARTUP_DELAY,
      dhtFastRetry = DHT_FAST_RETRY,

      // Idle
      gcIdleTime = DEFAULT_SWARM_GC_IDLE_TIME,

      // autoswarm
      slots = DEFAULT_AUTO_SLOTS,
      autoStartupDelay = AUTO_STARTUP_DELAY,
      minActiveTime = MIN_ACTIVE_TIME
    } = opts

    if (maxConnections < minConnections) {
      throw new Error('maxConnections must be greater than minConnections')
    }

    if (seed) this.keyPair = DHT.keyPair(seed)
    if (keyPair) this.keyPair = keyPair

    this.root = rootStore
    this._dhtOwned = !opts.dht
    this.dht =
      opts.dht ||
      new DHT({
        bootstrap: opts.bootstrap,
        nodes: opts.nodes,
        port: opts.port
      })

    this._firewall = firewall

    const handlers = {
      ondial: (peer) => this._connect(peer),
      ondialerror: safetyCatch,
      isConnected: (key) => this.hasConnection(key),
      canRelay: () => !!this.relayThrough,
      onban: (peer) => this._handleBan(peer),
      want: (topic) => {
        if (this._isTearingdown) return -1 // non-dialable-state

        // prioritize scans
        const session = this.sessions.get(topic)
        if (session && session.isDiscovering) return 1

        // soft-cap
        if (this._minConnections - this.connectionCount < 1) return 0

        // equal share per topic
        let topics = 0
        for (const session of this.sessions.values()) {
          if (session.active && !session._suspended) topics++
        }

        if (topics === 0) return 0

        const share = Math.max(Math.floor(this._minConnections / topics), 1)
        const have = this._distribution.get(topic) || 0

        return share - have
      }
    }

    this.dialer = new Dialer(handlers, {
      backoffs: opts.backoffs,
      jitter: opts.jitter,
      suspended,
      maxParallel
    })

    this.relayThrough = relayThrough && toRelaySelector(relayThrough)

    this.server = this.dht.createServer(
      {
        firewall: this._handleFirewall.bind(this),
        accept: this._handleAccept.bind(this), // older hyperdht ignores this and gc evicts instead
        relayThrough: this._selectRelay.bind(this),
        handshakeClearWait: opts.handshakeClearWait
      },
      this._onincoming.bind(this)
    )

    this.suspended = suspended
    this._presuspended = false
    this._suspending = Promise.resolve()
    this.listening = false
    this._pendingListen = null

    this.sessions = new Map() // hex(discoveryKey) -> Session
    this.inbound = new Map() // hex(peerId) -> Connection
    this.outbound = new Map() // hex(peerId) -> Connection
    this._distribution = new Map() // hex(topic) => number

    this._inflight = new Set() // hex(peerId), dedup in-flight dials
    this._inflightCancel = new Set() // cancelCallbacks
    this._minConnections = minConnections
    this._maxConnections = maxConnections
    this._lastConnectionEvict = 0

    this.slots = slots
    this._autoswarm = autoswarm
    this._autoRefreshInterval = interval
    this._gcIdleTime = gcIdleTime

    this._autoStartupDelay = autoStartupDelay
    this._minActiveTime = minActiveTime

    this._defaultDiscoveryTimeout = defaultDiscoveryTimeout
    this._updatedDiscoveryTimeout = updatedDiscoveryTimeout
    this._discoveryStartupDelay = discoveryStartupDelay
    this._dhtFastRetry = dhtFastRetry

    this._online = this.dht.online
    this._offlineAt = 0

    this.stats = {
      updates: 0,
      bannedPeers: 0,
      connects: {
        client: {
          attempted: 0,
          opened: 0,
          closed: 0
        },
        server: {
          opened: 0,
          closed: 0,
          refused: 0
        }
      },
      dht: {
        lookup: 0,
        announce: 0,
        unannounce: 0
      }
    }

    this._handleNetworkChange = this._handleNetworkChange.bind(this)
    this.dht.on('network-change', this._handleNetworkChange)

    this._handleNetworkUpdate = this._handleNetworkUpdate.bind(this)
    this.dht.on('network-update', this._handleNetworkUpdate)

    this._onrootclose = this._onrootclose.bind(this)
    this.root.once('close', this._onrootclose)

    this.on('update', this._handleUpdate.bind(this))

    this._gcDisabled = gcDisabled
    this._manual = !!manual
    this._refreshInterval = null
    if (!this._manual) this._startAutoRefresh()
  }

  get peerId() {
    if (this.keyPair) return this.keyPair.publicKey

    return null
  }

  get connectionCount() {
    return this.inbound.size + this.outbound.size
  }

  get connecting() {
    return this._inflight.size
  }

  get connections() {
    return this._connections() // combined iterator
  }

  get peers() {
    return this.dialer.peers
  }

  get isPresuspended() {
    return this._presuspended
  }

  get destroyed() {
    return !!(this.closing || this.closed)
  }

  *_connections() {
    yield* this.inbound.values()
    yield* this.outbound.values()
  }

  async _open() {
    // TODO: this await is the root cause
    // for `refresh()` being async.
    this.keyPair ||= await this.root.createKeyPair('replicator')
    this._pendingListen = this._safeListen()
  }

  async _safeListen() {
    try {
      await this.server.listen(this.keyPair)
      this.listening = true

      if (!this._manual) await this.refresh()
    } catch (err) {
      safetyCatch(err)
    }
  }

  getConnection(peerId) {
    if (typeof peerId !== 'string') peerId = toHex(peerId)

    return this.inbound.get(peerId) || this.outbound.get(peerId)
  }

  hasConnection(peerId) {
    if (typeof peerId !== 'string') peerId = toHex(peerId)
    return !!this.getConnection(peerId) || this._inflight.has(peerId)
  }

  get activeSessions() {
    const active = []
    for (const session of this.sessions.values()) {
      if (!session.active || session._suspended) continue
      active.push(session)
    }
    return active
  }

  get announcedSessions() {
    const announced = []
    for (const session of this.sessions.values()) {
      if (!session.isAnnounced) continue
      announced.push(session)
    }
    return announced
  }

  _selectRelay(force) {
    if (!this.relayThrough) return null
    return this.relayThrough(force, this)
  }

  suspend({ log = noop } = {}) {
    if (!this.suspended) {
      this.suspended = true

      this._suspending = this._beginSuspension({ log })
    }

    return this._suspending
  }

  async _beginSuspension({ log = noop } = {}) {
    const suspending = [this.dialer.suspend()]

    this._cancelInflight()

    suspending.push(this.server.suspend({ log }))

    const pending = []

    for (const session of this.sessions.values()) {
      suspending.push(session.suspend({ log }))
    }

    for (const connection of this.connections) {
      connection.info.resetAttempts()
      this.dialer.reschedule(connection.info)
      pending.push(this._evictConnection(connection, ERR_SUSPEND))
    }

    this._inflight.clear()
    this._stopAutoRefresh()

    await Promise.allSettled(suspending)

    if (this._dhtOwned) await this.dht.suspend({ log })

    await Promise.all(pending)
  }

  // unannounce sessions
  presuspend() {
    if (this._presuspended) return

    this._presuspended = true
    this.refresh().catch(safetyCatch)
  }

  async resume({ log = noop, presuspended = false } = {}) {
    if (this._presuspended !== presuspended) {
      this._presuspended = presuspended
      await this.refresh()
    }

    if (!this.suspended) return

    if (this._dhtOwned) await this.dht.resume({ log })

    await this.server.resume({ log })

    this.suspended = false

    this.dialer.resume()

    const pending = []

    for (const session of this.sessions.values()) {
      pending.push(session.resume({ log }))
    }

    await Promise.all(pending)

    if (!this._manual) this._startAutoRefresh()

    return this.refresh()
  }

  join(
    store,
    topic,
    {
      priority = 0,
      pin = false,
      discover = false,
      deferSwarming,
      limit,
      server = true,
      client = true
    } = {}
  ) {
    const dk = toHex(topic)

    const existing = this.sessions.get(dk)

    let wait = null
    if (existing) {
      if (existing.closing === null) throw new Error('session exists')

      // Replace closing session but defer announcing until it finishes closing
      this.sessions.delete(dk)
      wait = existing.closing
    }

    const session = new Session(this, store, topic, {
      priority,
      pin,
      discover,
      limit,
      deferSwarming,
      server,
      client,
      wait
    })
    this.sessions.set(dk, session)

    session.on('close', () => {
      // don't delete session that replaced this session while closing
      if (this.sessions.get(dk) === session) this.sessions.delete(dk)
      this.emit('remove', session)
    })

    session.on('state', () => {
      // Don't update dialer if not the current session (aka replaced while closing)
      if (this.sessions.get(dk) !== session) return

      if (session.active) {
        this.dialer.topicEnable(dk)
      } else {
        this.dialer.topicDisable(dk)
      }
    })
    if (session.active) this.dialer.topicEnable(dk)

    this.emit('join', session)

    return session
  }

  _onincoming(conn) {
    if (this._isTearingdown) {
      conn.on('error', noop)
      return conn.destroy(ERR_DESTROYED)
    }

    const peerId = conn.remotePublicKey
    const hex = toHex(peerId)

    const peerInfo = this.dialer.lookup(peerId)
    const initiator = false

    const attemptDone = peerInfo.markAttempt(initiator)
    const done = (failed = false, cause = null) => {
      attemptDone(failed, cause)
      this.dialer.reschedule(peerInfo)
    }

    if (this.inbound.has(hex)) {
      const existing = this.inbound.get(hex).stream
      // If both connections are from the same peer,
      // - pick the new one if the existing stream is already established (has sent and received bytes),
      //   because the other client must have lost that connection and be reconnecting
      const keepNew = existing.rawBytesRead > 0 && existing.rawBytesWritten > 0

      if (keepNew === false) {
        done(true, ERR_DUPLICATE)

        existing.sendKeepAlive()
        conn.on('error', noop)
        conn.destroy(new Error(ERR_DUPLICATE))
      } else {
        done()

        existing.on('error', noop)
        existing.destroy(new Error(ERR_DUPLICATE))
        this._handleServerConnectionSwap(existing, conn)
      }

      return
    }

    // Hard limit max-drop
    if (this.connectionCount >= this._maxConnections + 5) {
      done(true, ERR_MAXPEERS)
      conn.on('error', noop)
      return conn.destroy(ERR_MAXPEERS)
    }

    done()

    // connection 'opened' on next tick
    this._initConnection(false, peerId, conn)
  }

  // `stream` expected to be fully opened
  _initConnection(initiator, peerId, stream) {
    const hex = toHex(peerId)

    const map = initiator ? this.outbound : this.inbound

    if (map.has(hex)) throw new Error('unreachable: connection leak') // sanity check

    const connection = new Connection(this, stream, peerId, initiator)

    map.set(hex, connection)

    this.root.replicate(connection.stream)
    connection._watchChannels()

    if (initiator) this.stats.connects.client.opened++
    else this.stats.connects.server.opened++

    this.emit('connected', connection)
    this.emit('update')

    return connection
  }

  async _evictConnection(connection, err) {
    if (connection.destroying) return connection.destroyed

    // private - used by gc metrics
    this.emit('_evictConnection', connection.peerId, /* reason */ err)

    connection.destroy(err)
    await connection.destroyed
  }

  _handleServerConnectionSwap(existing, conn) {
    let closed = false

    existing.on('close', () => {
      if (closed) return

      conn.removeListener('error', noop)
      conn.removeListener('close', onclose)

      this._onincoming(conn)
    })

    conn.on('error', noop)
    conn.on('close', onclose)

    function onclose() {
      closed = true
    }
  }

  // at max peers, unless the peer is reconnecting or gc can evict an idle connection for it
  _isFull(remotePublicKey) {
    const hex = toHex(remotePublicKey)
    if (this.connectionCount < this._maxConnections || this.inbound.has(hex)) return false

    // gc dedupe keeps this inbound over our outbound if our key is lower, else drops it
    if (this.outbound.has(hex)) return b4a.compare(this.peerId, remotePublicKey) > 0

    // TODO: redesign or remove remotely triggered idle precheck as it will be costly
    let idle = 0
    for (const connection of this.connections) {
      if (connection.isIdle()) idle++
    }

    return this.connectionCount - idle >= this._maxConnections
  }

  _handleBan(peer) {
    this.stats.bannedPeers++
    this.emit('ban', peer, peer.banReason)
  }

  async _handleFirewall(remotePublicKey, payload) {
    // firewall self
    if (b4a.equals(remotePublicKey, this.keyPair.publicKey)) return true

    const peer = this.dialer.lookup(remotePublicKey)
    if (peer.isBanned) return true

    const firewalled = await this._firewall(remotePublicKey, payload)

    if (firewalled) {
      peer.setBanned('firewalled')
      this.dialer.reschedule(peer)
    }

    return firewalled
  }

  _handleAccept(remotePublicKey) {
    if (!this._isFull(remotePublicKey)) return true

    // tell new peers to try later instead of accepting and evicting them in gc
    this.stats.connects.server.refused++
    return false
  }

  get _isTearingdown() {
    return (
      this.suspended || // replicator
      this.closing ||
      this.closed
    )
  }

  async _connect(peer, topic) {
    if (this._isTearingdown) return true

    const hex = toHex(peer.publicKey)
    if (b4a.equals(peer.publicKey, this.peerId)) return true

    if (this.outbound.has(hex)) return true
    if (this.inbound.has(hex)) return true
    if (this._inflight.has(hex)) return true

    const peerInfo = this.dialer.lookup(peer.publicKey)

    this._inflight.add(hex)

    let firewalled = true
    try {
      firewalled = await this._handleFirewall(peerInfo.publicKey, null)
    } finally {
      // userhandler threw or firewalled - clear ref
      if (firewalled) this._inflight.delete(hex)
    }

    if (firewalled) return true

    if (this._isTearingdown) {
      this._inflight.delete(hex)
      return ERR_SUSPEND
    }

    let stream
    let error = null
    let cancelCallback = null

    const opened = await new Promise((resolve) => {
      const onerror = (err) => {
        error = err
      }

      const onclose = () => {
        stream.off('error', onerror)
        resolve(false)
      }

      const onopen = () => {
        stream.off('error', onerror)
        stream.off('close', onclose)
        resolve(true)
      }

      stream = this.dht.connect(peer.publicKey, {
        keyPair: this.keyPair,
        relayAddresses: peerInfo.relayAddresses,
        relayThrough: this._selectRelay(peerInfo.forceRelaying)
      })

      stream.once('error', onerror)
      stream.once('close', onclose)
      stream.once('open', onopen)

      cancelCallback = () => stream.destroy(ERR_SUSPEND)
      this._inflightCancel.add(cancelCallback)

      this.stats.connects.client.attempted++
      this.emit('update')
    })

    this._inflight.delete(hex)
    if (cancelCallback) this._inflightCancel.delete(cancelCallback)

    if (!opened) {
      this.emit('update')
      return error || true
    }

    // opened after teardown
    if (this._isTearingdown) {
      stream.once('error', noop)
      const e = new Error(ERR_DESTROYED)
      stream.destroy(e)
      return ERR_DESTROYED
    }

    // stream opened - hand-off
    this._initConnection(true, peer.publicKey, stream, topic)

    return false
  }

  async _gc(now = Date.now()) {
    if (this._gcDisabled) return

    const evictions = []
    let connectionsEvicted = 0
    let sessionsEvicted = 0

    let active = 0
    for (const connection of this.connections) {
      if (!connection.destroying) active++
    }

    // peer-dedupe

    const [src, dst] =
      this.inbound.size < this.outbound.size
        ? [this.inbound, this.outbound]
        : [this.outbound, this.inbound]

    for (const [key, connection] of src) {
      if (!dst.has(key)) continue

      const cmp = b4a.compare(this.peerId, connection.peerId)
      if (cmp === 0) throw new Error('unreachable: self connection')

      // low-peerId keeps inbound
      const target = (cmp > 0) ^ connection.initiator ? connection : dst.get(key)
      if (target.destroying) continue

      evictions.push(this._evictConnection(target, ERR_DUPLICATE))
      connectionsEvicted++
    }

    // GC idle sessions

    for (const session of this.sessions.values()) {
      if (!session._shouldEvict(now)) continue
      evictions.push(session.destroy())
      sessionsEvicted++
    }

    // GC Connections

    if (!this._lastConnectionEvict) this._lastConnectionEvict = now

    const gcConn = (connection, reason = ERR_IDLE) => {
      evictions.push(this._evictConnection(connection, reason))
      connectionsEvicted++
      this._lastConnectionEvict = now
    }

    const evict = active - this._maxConnections

    if (evict > 0) {
      // Evict idle connections
      for (const connection of this.connections) {
        if (connectionsEvicted >= evict) {
          break // target reached
        }

        if (connection.destroying) continue
        if (!connection.isIdle(now)) continue

        gcConn(connection, ERR_IDLE)
      }

      // Last resort if still over max capacity
      const nHeuristicEvict = evict - connectionsEvicted

      if (nHeuristicEvict > 0) {
        const remaining = Array.from(this.connections).filter((c) => !c.destroying)
        const sorted = sortConnections(remaining)

        for (let i = 0; i < nHeuristicEvict; i++) {
          gcConn(sorted[i], ERR_MAXPEERS)
        }
      }
    }

    for (const connection of this.connections) {
      if (connection.destroying) continue
      connection._survived++
    }

    await Promise.all(evictions)

    if (sessionsEvicted) this.emit('evicted', sessionsEvicted)

    if (connectionsEvicted) this.emit('dropped', connectionsEvicted)
  }

  _handleUpdate() {
    this.stats.updates++
  }

  _onrootclose() {
    if (this.destroyed) return
    this.destroy().catch(safetyCatch)
  }

  async refresh(now = Date.now()) {
    this._autoselect(now) // updates sessions

    const done = []

    for (const sess of this.sessions.values()) {
      if (sess.closing || sess.closed) continue
      done.push(sess.refresh(now)) // applies state
    }

    for (const conn of this.connections) {
      conn.refresh(now)
    }

    await Promise.all(done)

    await this._gc(now)

    this.dialer.refresh(now)
  }

  async flush() {
    if (this._pendingListen && !this.suspended) {
      await this._pendingListen
      this._pendingListen = null
    }

    const pending = []
    for (const sess of this.sessions.values()) {
      if (sess.closing || sess.closed || sess.state === 'destroyed') continue
      pending.push(sess.flush())
    }
    await Promise.all(pending)

    // pending connects
    await this.dialer.flush()
  }

  /**
   * Autoswarm policies
   */
  _autoselect(now = Date.now()) {
    const pool = []
    let slots = this.slots

    for (const session of this.sessions.values()) {
      if (session.isDiscovering) continue
      if (session.isPinned) continue
      if (session.closing || session.closed) continue

      // don't deactivate pending nor newly-started topics
      if (session.isAuto) {
        const timeActive = now - session._startTime
        const minActive = session._startDelay + this._minActiveTime

        if (this._autoswarm && timeActive < minActive) {
          slots-- // reserved & immovable
          continue
        }
      }

      pool.push(session)
    }

    slots = Math.max(slots, 0) // `slots` reduced during runtime.

    const order = new Map()
    const priorities = pool.map((i) => i.priority).sort((a, b) => a - b)
    for (let i = 0; i < priorities.length; i++) {
      order.set(priorities[i], i)
    }

    function score(session) {
      let v = 0
      v += order.get(session.priority) // primary

      // secondary; rotate over time by last start
      if (session.isAuto) {
        const uptime = now - session._startTime
        v -= (uptime / 60_000) * 0.5
      }

      return v
    }

    function heuristicSort(a, b) {
      return score(b) - score(a)
    }

    // rotate
    pool.sort(heuristicSort)

    if (!this._autoswarm) slots = 0

    // autostop
    for (let i = slots; i < pool.length; i++) {
      pool[i]._autoStop(now)
    }

    // autostart
    const limit = Math.min(pool.length, slots)

    for (let i = 0; i < limit; i++) {
      pool[i]._autoStart(now)
    }
  }

  _incrementTopic(topic) {
    const n = this._distribution.get(topic) || 0
    this._distribution.set(topic, n + 1)
  }

  _decrementTopic(topic) {
    const n = this._distribution.get(topic) || 0

    if (n > 1) this._distribution.set(topic, n - 1)
    else this._distribution.delete(topic)
  }


  // @deprecated
  async setAutoswarm(enabled) {
    if (this._autoswarm === enabled) return

    this._autoswarm = enabled
    await this.refresh()
    await this.flush()
  }

  async _handleNetworkUpdate() {
    // Rising edge for being online
    const networkCameOnline = this.dht.online && !this._online
    if (this._online && !this.dht.online) this._offlineAt = Date.now()
    this._online = this.dht.online
    if (!networkCameOnline) return

    this.dialer.resetBackoff(this._offlineAt) // failures while offline were ours
    await this._handleNetworkChange()
  }

  async _handleNetworkChange() {
    if (this.suspended) return

    for (const connection of this.connections) {
      connection.stream.sendKeepAlive()
    }

    await this.refresh()
  }

  _stopAutoRefresh() {
    if (!this._refreshInterval) return
    clearInterval(this._refreshInterval)
    this._refreshInterval = null
  }

  _startAutoRefresh() {
    if (this._refreshInterval) return
    this._refreshInterval = setInterval(
      () => this.refresh().catch(safetyCatch),
      this._autoRefreshInterval
    )
    this._refreshInterval.unref()
  }

  // TODO: redesign
  _cancelInflight() {
    for (const cancel of this._inflightCancel) cancel()
  }

  async _close() {
    this.root.removeListener('close', this._onrootclose)
    this.dht.removeListener('network-change', this._handleNetworkChange)
    this.dht.removeListener('network-update', this._handleNetworkUpdate)

    this._stopAutoRefresh()

    const tasks = []
    for (const session of this.sessions.values()) {
      tasks.push(session.destroy())
    }

    // wait for all un-announces before dropping connections
    await Promise.all(tasks)

    this.sessions.clear()

    for (const connection of this.connections) {
      tasks.push(this._evictConnection(connection))
    }

    this.inbound.clear()
    this.outbound.clear()

    this._cancelInflight()
    this._inflight.clear()
    this.dialer.destroy()

    await Promise.all(tasks)
    await this.server.close()
    if (this._dhtOwned && !this.dht.destroyed) await this.dht.destroy()
  }

  async destroy() {
    await this.close()
  }
}

function noop() {}

function allowAll() {
  return false
}

function toRelaySelector(relayThrough) {
  return typeof relayThrough === 'function'
    ? relayThrough
    : (force, replicator) => (force || replicator.dht.randomized ? relayThrough : null)
}
