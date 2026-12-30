const test = require('brittle')
const b4a = require('b4a')
const Wakeup = require('protomux-wakeup')
const {
  initBlindPeer,
  waitForCoresDownloaded,
  getTestnet,
  setupPeer,
  setupMuxer,
  waitUntil,
  assertUntilIs
} = require('./helpers')

test('announces the cores of a referrer to its wakeup peers', async (t) => {
  const { bootstrap } = await getTestnet(t)
  const { blindPeer } = await initBlindPeer(t, bootstrap)
  const referrer = b4a.alloc(32, 1)

  const peer1 = await setupWakeupPeer(t, bootstrap, blindPeer, referrer)
  await peer1.muxer.requestAddCores({ referrer, cores: [peer1.core] })
  await waitForCoresDownloaded(blindPeer, [peer1.core])

  const peer2 = await setupWakeupPeer(t, bootstrap, blindPeer, referrer)
  await peer2.muxer.requestAddCores({ referrer, cores: [peer2.core] })

  await waitUntil(t, () => peer2.announced(peer1.core) === 1, 'peer 2 got the existing core')
  t.pass('a new peer gets the known cores of the referrer')

  await peer1.core.append('Block 1')
  await assertUntilIs(
    t,
    () => peer2.announced(peer1.core),
    2,
    'a connected peer gets the new length of a core it does not replicate'
  )
})

test('peers of the same referrer share a wakeup session, cleaned up once they leave', async (t) => {
  const { bootstrap } = await getTestnet(t)
  const { blindPeer } = await initBlindPeer(t, bootstrap)
  const referrer = b4a.alloc(32, 1)

  const peers = []
  for (let i = 0; i < 3; i++) {
    const peer = await setupWakeupPeer(t, bootstrap, blindPeer, referrer)
    await peer.muxer.requestAddCores({ referrer, cores: [peer.core] })
    peers.push(peer)
  }

  const { stats } = blindPeer.wakeup
  await assertUntilIs(t, () => stats.peersAdded, 3, 'every peer joined')
  t.is(stats.sessionsOpened, 1, 'one session')
  t.is(stats.topicsAdded, 1, 'one topic')

  peers[0].muxer.stream.destroy()
  await assertUntilIs(t, () => stats.peersRemoved, 1, 'one peer left')
  t.is(stats.sessionsClosed, 0, 'session stays open while it has peers')

  peers[1].muxer.stream.destroy()
  peers[2].muxer.stream.destroy()

  await assertUntilIs(t, () => stats.sessionsClosed, 1, 'session closed after all peers left')
  await assertUntilIs(t, () => stats.topicsGcd, 1, 'topic garbage collected after all peers left')
})

// A peer with its own core, interested in wakeups for the referrer
async function setupWakeupPeer(t, bootstrap, blindPeer, referrer) {
  const { swarm, store } = await setupPeer(t, bootstrap)
  const core = store.get({ name: 'core' })
  await core.append('Block 0')

  const wakeup = new Wakeup()
  t.teardown(() => wakeup.destroy())

  const lengths = new Map()
  wakeup.session(referrer, {
    onannounce: (announced) => {
      for (const { key, length } of announced) lengths.set(b4a.toString(key, 'hex'), length)
    }
  })

  const muxer = await setupMuxer(t, swarm, store, blindPeer.publicKey, { wakeup })

  // last announced length of a core
  const announced = (core) => lengths.get(b4a.toString(core.key, 'hex')) ?? 0

  return { swarm, store, core, muxer, announced }
}
