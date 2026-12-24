const ESTABLISHED = 1 << 1
const RECENTLY_ACTIVE = 1 << 2
const SURVIVED = 1 << 3
const PINS = 1 << 5
const SCANS = PINS * 2 - 1 // 2 pins > 1 scan
const LAST_PEER = PINS * 1.5 // 1 pin < last peer < 1 scan

// returns sorted array
// lowest index equals least priority
function sortConnections(connections) {
  return connections.sort(tieredSort)

  function score(connection, other) {
    let w = 0

    // TODO: may suffer on --jitless
    // record used counters similarly to Replicator._distribution or extend
    const { pins, scans, last } = walkTopics(connection)

    // Keep explicit scans
    w += scans * SCANS

    w += pins * PINS

    // Keep the only connection of a topic
    // TODO: sorted once per gc, evicting 2+ may drop every connection of a topic
    w += last * LAST_PEER

    // TODO: this policy is recursive
    if (connection._survived > 0) w += SURVIVED

    // Keep recently active
    if (connection.lastActivity > other.lastActivity) w += RECENTLY_ACTIVE

    // Keep established
    if (connection.connectedAt < other.connectedAt) w += ESTABLISHED

    // TODO: keep
    // - good throughput

    return w
  }

  function tieredSort(a, b) {
    const weightA = score(a, b)
    const weightB = score(b, a)
    return weightA - weightB
  }
}

function walkTopics(connection) {
  let pins = 0
  let scans = 0
  let last = 0

  for (const hex of connection.info._topics.keys()) {
    const session = connection.replicator.sessions.get(hex)
    if (!session) continue

    if (session.isPinned) pins++
    if (session.isDiscovering) scans++
    if (session.active && connection.replicator._distribution.get(hex) === 1) last++
  }

  return { pins, scans, last }
}

module.exports = {
  sortConnections
}
