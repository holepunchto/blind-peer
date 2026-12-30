const setupTestnet = require('hyperdht/testnet')
const HyperDHT = require('hyperdht')
const Corestore = require('corestore')
const tmpDir = require('test-tmp')
const { once } = require('events')
const crypto = require('hypercore-crypto')
const BlindPeerMuxer = require('blind-peer-muxer')
const Hyperswarm = require('hyperswarm')
const ProtomuxRPC = require('protomux-rpc')
const ProtomuxRPCRouter = require('protomux-rpc-router')
const BlindPeerRouter = require('blind-peer-router')
const { ADMIN_CHANNEL_ID } = require('blind-peer-encodings')
const BlindPushGateway = require('blind-push-gateway')
const BlindPeer = require('../..')

const DEBUG = false
let clientCounter = 0 // For clean teardown order

async function getTestnet(t) {
  const testnet = await setupTestnet()
  t.teardown(
    async () => {
      await testnet.destroy()
    },
    { order: Infinity }
  )

  return testnet
}

async function setupCoreHolder(t, bootstrap, { active } = {}) {
  const { swarm, store } = await setupPeer(t, bootstrap, { active })

  const core = store.get({ name: 'core' })
  await core.append('Block 0')
  await core.append('Block 1')
  swarm.join(core.discoveryKey)

  return { swarm, store, core }
}

async function initBlindPeer(t, bootstrap, { storage, ...opts } = {}) {
  if (!storage) storage = await tmpDir(t)

  const blindPeer = new BlindPeer(storage, {
    bootstrap,
    wakeupGcTickTime: 100,
    adminRouter: new ProtomuxRPCRouter(),
    ...opts
  })
  t.teardown(() => blindPeer.close(), { order: clientCounter++ })

  await blindPeer.listen()
  await blindPeer.swarm.flush()
  if (DEBUG) {
    blindPeer.swarm.on('connection', () => {
      console.log('Blind peer connection opened')
    })
  }

  return { blindPeer, storage }
}

async function getBlindPeerStoredLength(blindPeer, key) {
  const [info] = await blindPeer.store.storage.getInfos([crypto.discoveryKey(key)])
  return info?.head?.length ?? 0
}

function waitUntilStoredOn(t, blindPeers, core, count) {
  return waitUntil(
    t,
    async () => {
      const lengths = await Promise.all(
        blindPeers.map((blindPeer) => getBlindPeerStoredLength(blindPeer, core.key))
      )
      return lengths.filter((length) => length === core.length).length === count
    },
    `the core is stored on ${count} blind peers`
  )
}

async function setupAdminClient(t, { bootstrap = null, serverPublicKey, keyPair }) {
  const dht = new HyperDHT({ bootstrap, keyPair })
  t.teardown(() => dht.destroy(), { order: 4000 })

  const stream = dht.connect(serverPublicKey)
  stream.on('error', () => {})
  await stream.opened

  const rpc = new ProtomuxRPC(stream, {
    id: ADMIN_CHANNEL_ID,
    valueEncoding: null
  })

  await rpc.fullyOpened()

  return rpc
}

async function setupPushGateway(t, bootstrap, { send } = {}) {
  const sentMessages = []
  const dht = new HyperDHT({ bootstrap })
  const router = new ProtomuxRPCRouter()
  // push service stub to simulate real fcm send
  const pushServiceStub = {
    send: async (message) => {
      if (send) await send(message)
      sentMessages.push(message)
    }
  }
  const gateway = new BlindPushGateway(dht, router, pushServiceStub)

  t.teardown(
    async () => {
      await gateway.close()
      await dht.destroy()
    },
    { order: clientCounter++ }
  )

  await gateway.ready()

  return { gateway, sentMessages }
}

async function setupRouter(t, swarm, blindPeers) {
  const storage = await tmpDir(t)
  const store = new Corestore(storage)

  const order = clientCounter++

  const router = new ProtomuxRPCRouter()
  const service = new BlindPeerRouter(store, swarm, router, {
    blindPeers: blindPeers.map((item) => ({ key: item.publicKey }))
  })

  t.teardown(
    async () => {
      await service.close()
      await swarm.destroy()
      await store.close()
    },
    { order }
  )

  await service.ready()

  return { storage, store, swarm, router, service }
}

async function setupPeer(t, bootstrap, { active } = {}) {
  const storage = await tmpDir(t)
  const swarm = new Hyperswarm({ bootstrap })
  const store = new Corestore(storage, { active })

  const order = clientCounter++
  swarm.on('connection', (c) => {
    if (DEBUG) console.log('(CORE HOLDER) connection opened')
    store.replicate(c)
    c.on('error', (e) => {
      if (DEBUG) console.warn(`Swarm error: ${e.stack}`)
    })
  })
  t.teardown(
    async () => {
      await swarm.destroy()
      await store.close()
    },
    { order }
  )

  return { swarm, store }
}

async function setupMuxer(
  t,
  swarm,
  store,
  publicKey,
  { replicate = true, handshake, wakeup = null } = {}
) {
  const stream = swarm.dht.connect(publicKey)
  if (replicate) store.replicate(stream)
  if (wakeup) wakeup.addStream(stream)

  const muxer = new BlindPeerMuxer(stream, { handshake })
  const order = clientCounter++
  t.teardown(
    () => {
      muxer.close()
      stream.destroy()
    },
    { order }
  )

  await muxer.channel.fullyOpened()

  return muxer
}

function sleep(delay = 1000) {
  return new Promise((resolve) => setTimeout(resolve, delay))
}

async function poll(condition, timeout) {
  const deadline = Date.now() + timeout
  while (!(await condition())) {
    if (Date.now() >= deadline) return false
    await sleep(10)
  }
  return true
}

async function waitUntil(t, condition, message, { timeout = 10_000 } = {}) {
  if (await poll(condition, timeout)) return true
  t.fail(`timed out waiting until ${message}`)
  return false
}

async function assertUntilIs(t, actual, expected, message, { timeout = 10_000 } = {}) {
  let value
  const ok = await poll(async () => (value = await actual()) === expected, timeout)
  t.is(value, expected, message)
  return ok
}

async function runGc(blindPeer) {
  // blind-peer uses a lock with debouncing
  // so we keep trying to get the lock until it is available
  while (true) if (await blindPeer.lock.lock()) break

  try {
    const [[result]] = await Promise.all([once(blindPeer, 'gc-done'), blindPeer._gc()])
    return result
  } finally {
    blindPeer.lock.unlock()
  }
}

async function waitForCoresDownloaded(blindPeer, cores) {
  await Promise.all(
    cores.map(async ({ key, length }) => {
      const core = blindPeer.store.get({ key })
      await core.ready()
      while (core.contiguousLength < length) await once(core, 'download')
      await core.close()
    })
  )
  await blindPeer.flush()
}

// A blind peer, and a peer holding a core (not added yet) with a muxer connected to the blind peer
async function setup(
  t,
  { bootstrap = null, blindPeerOpts = {}, peerOpts = {}, muxerOpts = {}, trusted = false } = {}
) {
  bootstrap ??= (await getTestnet(t)).bootstrap

  const { swarm, store, core } = await setupCoreHolder(t, bootstrap, peerOpts)

  if (trusted) {
    blindPeerOpts = { ...blindPeerOpts, trustedPubKeys: [swarm.dht.defaultKeyPair.publicKey] }
  }
  const { blindPeer, storage } = await initBlindPeer(t, bootstrap, blindPeerOpts)

  const muxer = await setupMuxer(t, swarm, store, blindPeer.publicKey, muxerOpts)

  return { bootstrap, blindPeer, storage, swarm, store, core, muxer }
}

module.exports = {
  setup,
  DEBUG,
  setupCoreHolder,
  initBlindPeer,
  getBlindPeerStoredLength,
  waitUntilStoredOn,
  waitForCoresDownloaded,
  runGc,
  setupAdminClient,
  setupPushGateway,
  getTestnet,
  setupRouter,
  setupPeer,
  setupMuxer,
  sleep,
  waitUntil,
  assertUntilIs
}
