const test = require('brittle')
const { once } = require('events')
const b4a = require('b4a')
const {
  setup,
  initBlindPeer,
  waitForCoresDownloaded,
  setupPeer,
  sleep,
  waitUntil
} = require('./helpers')

test('Trusted peers can set announce: true to have the blind peer announce it', async (t) => {
  const { bootstrap, blindPeer, swarm, core, muxer } = await setup(t, { trusted: true })

  t.is(blindPeer.activeReplication.size, 0, 'sanity check (no cores yet)')

  const coreKey = core.key
  const [[record]] = await Promise.all([
    once(blindPeer, 'add-core'),
    muxer.requestAddCores({ announce: true, cores: [core] })
  ])
  t.alike(record.key, coreKey, 'added the core')
  t.is(record.priority, 0, '0 Default priority')
  t.is(record.announce, true, 'announce set')

  t.is(blindPeer.activeReplication.size, 1, 'added to active replication set')

  await waitForCoresDownloaded(blindPeer, [core])
  muxer.stream.destroy()
  await swarm.destroy() // So the core holder stops announcing the core

  {
    const { swarm, store } = await setupPeer(t, bootstrap)
    const core = store.get({ key: coreKey })
    await core.ready()
    swarm.join(core.discoveryKey)
    await waitUntil(t, () => core.peers.length > 0, 'found the blind peer on the core topic')

    const block = await core.get(1)
    t.is(
      b4a.toString(block),
      'Block 1',
      'The blind peer is swarming directly on the core (announce processed)'
    )
  }
})

test('Untrusted peers cannot set announce: true', async (t) => {
  const { bootstrap, blindPeer, swarm, core, muxer } = await setup(t)

  const coreKey = core.key
  const [[record]] = await Promise.all([
    once(blindPeer, 'add-core'),
    muxer.requestAddCores({ announce: true, cores: [core] })
  ])

  // TODO: a flow for the client to figure out if it got downgraded

  t.alike(record.key, coreKey, 'added the core')
  t.is(record.priority, 0, '0 Default priority')
  t.is(record.announce, false, 'announce corrected to false')

  await waitForCoresDownloaded(blindPeer, [core])
  await swarm.destroy() // So the core holder stops announcing the core
  muxer.stream.destroy()

  {
    const { swarm, store } = await setupPeer(t, bootstrap)
    const core = store.get({ key: coreKey })
    await core.ready()
    swarm.join(core.discoveryKey)

    // TODO: revert to flushing when swarm.flush issue solved
    // await swarm.flush()
    await sleep(1000)

    await t.exception(
      async () => {
        await core.get(1, { timeout: 500 })
      },
      /REQUEST_TIMEOUT/,
      'The blind peer is NOT swarming directly on the core (announce not processed)'
    )
  }
})

test('records with announce: true are announced upon startup', async (t) => {
  const { bootstrap, blindPeer, storage, swarm, core, muxer } = await setup(t, { trusted: true })
  const trustedPubKeys = [swarm.dht.defaultKeyPair.publicKey]

  const coreKey = core.key
  const [[record]] = await Promise.all([
    once(blindPeer, 'add-core'),
    muxer.requestAddCores({ announce: true, cores: [core] })
  ])
  t.is(record.announce, true, 'announce set (sanity check)')

  // TODO: debug why, without this, we get an unhandled rejection
  await waitForCoresDownloaded(blindPeer, [core])

  const replicatedDiscKeys = [...blindPeer.activeReplication.keys()]
  t.alike(replicatedDiscKeys, [b4a.toString(core.discoveryKey, 'hex')])

  muxer.stream.destroy()
  await blindPeer.close()

  await swarm.destroy() // So the core holder stops announcing the core

  {
    const { swarm, store } = await setupPeer(t, bootstrap)
    const core = store.get({ key: coreKey })
    await core.ready()
    const topic = swarm.join(core.discoveryKey)
    await t.exception(
      async () => {
        await core.get(1, { timeout: 500 })
      },
      /REQUEST_TIMEOUT/,
      'Sanity check: core not available without blind peer'
    )

    const { blindPeer } = await initBlindPeer(t, bootstrap, { storage, trustedPubKeys })
    await once(blindPeer, 'announced-initial-cores')

    t.alike(
      [...blindPeer.activeReplication.keys()],
      replicatedDiscKeys,
      'announced core is tracked upon startup'
    )

    // TODO: revert to flushing when swarm.flush issue solved
    // await swarm.flush()
    await topic.refresh()

    const block = await core.get(1)
    t.is(b4a.toString(block), 'Block 1', 'Restarted blind peer announces the core')
  }
})

test('Trusted peers can update an existing record to start announcing it', async (t) => {
  const { blindPeer, swarm, core, muxer } = await setup(t, { trusted: true })

  const coreKey = core.key

  {
    const [[record]] = await Promise.all([
      once(blindPeer, 'add-core'),
      muxer.requestAddCores({ announce: false, cores: [core] })
    ])
    t.alike(record.key, coreKey, 'added the core')
    t.is(record.priority, 0, '0 Default priority')
    t.is(record.announce, false, 'announce not set')
  }

  {
    const [[record]] = await Promise.all([
      once(blindPeer, 'add-core'),
      muxer.requestAddCores({ announce: true, cores: [core] })
    ])
    t.is(record.announce, true, 'announce set in db')
    t.is((await blindPeer.db.getCoreRecord(record.key)).announce, true)
  }

  await swarm.destroy()
})
