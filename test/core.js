const test = require('brittle')
const tmpDir = require('test-tmp')
const { once } = require('events')
const b4a = require('b4a')
const crypto = require('hypercore-crypto')
const BlindPeer = require('..')
const {
  setup,
  setupCoreHolder,
  initBlindPeer,
  waitForCoresDownloaded,
  getTestnet,
  setupPeer,
  setupMuxer,
  sleep,
  waitUntil,
  assertUntilIs
} = require('./helpers')

test('client can use a blind-peer to add a core', async (t) => {
  const { bootstrap, blindPeer, swarm, core, muxer } = await setup(t)

  const coreKey = core.key
  const [[record]] = await Promise.all([
    once(blindPeer, 'add-core'),
    muxer.requestAddCores({ cores: [core] })
  ])
  t.alike(record.key, coreKey, 'added the core')
  t.is(record.priority, 0, '0 Default priority')
  t.is(record.announce, false, 'default no announce')
  t.is(blindPeer.stats.muxerPaired, 1, 'muxerPaired stat')
  t.is(blindPeer.stats.muxerErrors, 0, 'muxerErrors stat')
  t.is(blindPeer.stats.addCoresRx, 1, 'addCoresRx stat')
  t.is(blindPeer.stats.coresAdded, 1, 'coresAdded stat')

  await waitForCoresDownloaded(blindPeer, [core])
  muxer.stream.destroy()
  await swarm.destroy() // So the core holder stops announcing the core

  {
    const { swarm, store } = await setupPeer(t, bootstrap)
    const core = store.get({ key: coreKey })
    await core.ready()
    swarm.joinPeer(blindPeer.publicKey, { dht: swarm.dht })
    await waitUntil(t, () => core.peers.length > 0, 'connected to the blind peer')

    const block = await core.get(1)
    t.is(b4a.toString(block), 'Block 1', 'Can download the core from the blind peer')
  }
})

test('blind-peer can set treeCache options for corestore', async (t) => {
  const dir = await tmpDir(t)
  const blindPeer = new BlindPeer(dir, { treeCache: { maxSize: 2 ** 17, maxAge: 1337 } })
  t.teardown(() => blindPeer.close())
  await blindPeer.ready()

  t.is(blindPeer.store.storage.treeCache.maxSize, 2 ** 17, 'got maxSize')
  t.is(blindPeer.store.storage.treeCache.maxAge, 1337, 'got maxAge')
  t.is(blindPeer.notificationErrorSnapshotDelay, 30_000, 'got snapshot delay default')
})

test('sets correct storage defaults for corestore', async (t) => {
  const dir = await tmpDir(t)
  const blindPeer = new BlindPeer(dir)
  t.teardown(() => blindPeer.close())
  await blindPeer.ready()

  // There's no public API for getting the options. This is the least ugly hack
  const options = blindPeer.store.storage.db._columnFamily._options

  t.is(options.blobGarbageCollectionForceThreshold, 0.5)
})

test('can override the blob garbage collection force threshold', async (t) => {
  const dir = await tmpDir(t)
  const blindPeer = new BlindPeer(dir, {
    storageOpts: { blobGarbageCollectionForceThreshold: 0.6 }
  })
  t.teardown(() => blindPeer.close())
  await blindPeer.ready()

  // There's no public API for getting the options. This is the least ugly hack
  const options = blindPeer.store.storage.db._columnFamily._options

  t.is(options.blobGarbageCollectionForceThreshold, 0.6)
})

test('passes storageOpts to the corestore storage', async (t) => {
  const dir = await tmpDir(t)
  const blindPeer = new BlindPeer(dir, {
    storageOpts: {
      blobGarbageCollectionAgeCutOff: 0.3,
      blobFileSize: 1024
    }
  })
  t.teardown(() => blindPeer.close())
  await blindPeer.ready()

  // There's no public API for getting the options. This is the least ugly hack
  const options = blindPeer.store.storage.db._columnFamily._options

  t.is(options.blobGarbageCollectionAgeCutOff, 0.3, 'age cutoff')
  t.is(options.blobFileSize, 1024, 'blob file size')
  t.is(options.blobGarbageCollectionForceThreshold, 0.5, 'default force threshold still')
})

test('other clients help upload a core even if they did not add it', async (t) => {
  const { bootstrap } = await getTestnet(t)

  const { blindPeer } = await initBlindPeer(t, bootstrap)

  const { core, swarm, store } = await setupCoreHolder(t, bootstrap)
  const { swarm: swarm2, store: store2, core: core2 } = await setupCoreHolder(t, bootstrap)

  const coreCopy = store2.get(core.key)
  await coreCopy.ready()
  swarm.joinPeer(swarm2.keyPair.publicKey)
  await Promise.all([coreCopy.get(0), coreCopy.get(1)])
  t.is(coreCopy.contiguousLength, 2, 'sanity check: copy downloaded the core')

  const muxer = await setupMuxer(t, swarm, store, blindPeer.publicKey)
  await muxer.requestAddCores({ cores: [core] })

  // The second client is also talking to the blind peer, for its own cores
  const muxer2 = await setupMuxer(t, swarm2, store2, blindPeer.publicKey)
  await muxer2.requestAddCores({ cores: [core2] })
  await assertUntilIs(
    t,
    () => coreCopy.peers.length,
    2,
    'sanity check: second peer is also replicating the copy with the blind peer'
  )

  // simulate a sudden disconnect of peer 1
  muxer.stream.destroy()

  const bpCopy = blindPeer.store.get(core.key)
  await bpCopy.ready()
  await waitUntil(t, () => bpCopy.peers.length === 1, 'the blind peer lost the first peer')

  await core.append('another block')
  await assertUntilIs(
    t,
    () => bpCopy.length,
    3,
    'blind peer could see new length through replication with the other peer'
  )
  t.is(bpCopy.contiguousLength, 2, 'blind peer could not download the block')

  // Test: can another peer upload our block to the blind peer?
  await coreCopy.get(2)

  await assertUntilIs(
    t,
    () => bpCopy.contiguousLength,
    3,
    'blind peer got the last block from the other peer'
  )
})

test('repeated add-core requests do not result in db updates', async (t) => {
  const { blindPeer, core, muxer } = await setup(t)

  t.is(await blindPeer.db.getCoreRecord(core.key), null, 'sanity check')
  const coreKey = core.key
  await muxer.requestAddCores({ cores: [core] })
  const record = await blindPeer.db.getCoreRecord(core.key)

  t.alike(record.key, coreKey, 'added the core (sanity check)')

  await waitForCoresDownloaded(blindPeer, [core])
  const initFlushes = blindPeer.db.stats.flushes
  t.is(initFlushes > 0, true, 'sanity check')

  await muxer.requestAddCores({ cores: [core] })
  t.is(blindPeer.db.stats.flushes, initFlushes, 'did not flush db again')

  await muxer.requestAddCores({ priority: 1, cores: [core] })
  t.is(blindPeer.db.stats.flushes, initFlushes, 'flush db not called, even if record changed')
  await blindPeer.flush()
  const record3 = await blindPeer.db.getCoreRecord(core.key)
  t.is(record3.priority, 0, 'cannot change the record after it was added')
})

test('can lookup core after blind peer restart', async (t) => {
  const { bootstrap, blindPeer, storage, core, muxer } = await setup(t)

  await muxer.requestAddCores({ cores: [core] })
  await waitForCoresDownloaded(blindPeer, [core])
  muxer.stream.destroy()
  await blindPeer.close()

  const { blindPeer: restarted } = await initBlindPeer(t, bootstrap, { storage })

  const { swarm: swarm2, store: store2 } = await setupPeer(t, bootstrap)
  const reader = store2.get({ key: core.key })
  await reader.ready()
  swarm2.joinPeer(restarted.publicKey, { dht: swarm2.dht })
  await waitUntil(t, () => reader.peers.length > 0, 'connected to the blind peer')

  const block = await reader.get(1)
  t.is(b4a.toString(block), 'Block 1', 'Can download the core from the restarted blind peer')
})

test('invalid requests are emitted', async (t) => {
  t.plan(2)

  const { bootstrap, blindPeer, swarm, core, muxer } = await setup(t)
  blindPeer.on('invalid-request', (core, err, req, from) => {
    t.is(err.code, 'INVALID_OPERATION', 'invalid-request event received')
  })

  const coreKey = core.key
  await muxer.requestAddCores({ cores: [core] })

  await waitForCoresDownloaded(blindPeer, [core])
  muxer.stream.destroy()
  await swarm.destroy() // So the core holder stops announcing the core

  {
    const { swarm, store } = await setupPeer(t, bootstrap)
    const core = store.get({ key: coreKey })
    await core.ready()
    swarm.joinPeer(blindPeer.publicKey, { dht: swarm.dht })

    await assertUntilIs(t, () => core.replicator.peers.length, 1, 'sanity check (we connected)')

    const invalidReq = {
      peer: core.replicator.peers[0],
      rt: 0,
      id: 1,
      fork: 0,
      block: { index: 0, nodes: 2 },
      hash: null,
      seek: { bytes: 1, padding: 1 }, // invalid to both seek and block when upgrading
      upgrade: { start: 0, length: 2 },
      manifest: false,
      priority: 1,
      timestamp: 1754412092523,
      elapsed: 0
    }
    core.replicator._inflight.add(invalidReq)
    core.replicator.peers[0].wireRequest.send(invalidReq)
  }
})

test('switch client mode depending on core lag', async (t) => {
  t.plan(2)

  const { bootstrap } = await getTestnet(t)

  const { swarm: peer1Swarm, store: peer1Store } = await setupPeer(t, bootstrap)
  const { swarm: peer2Swarm, store: peer2Store } = await setupPeer(t, bootstrap)

  const { blindPeer } = await initBlindPeer(t, bootstrap, {
    replicationLagThreshold: 10,
    trustedPubKeys: [
      peer1Swarm.dht.defaultKeyPair.publicKey,
      peer2Swarm.dht.defaultKeyPair.publicKey
    ]
  })

  const coreToAnnounce = peer1Store.get({ name: 'test' })
  await coreToAnnounce.ready()
  t.teardown(async () => {
    await coreToAnnounce.close()
  })

  for (let i = 0; i < 11; i++) {
    await coreToAnnounce.append(b4a.from(`block${i}`))
  }
  peer1Swarm.join(coreToAnnounce.discoveryKey, { server: true, client: false })

  const muxer = await setupMuxer(t, peer2Swarm, peer2Store, blindPeer.publicKey)
  const coreToAnnounce2 = peer2Store.get({ key: coreToAnnounce.key })
  await coreToAnnounce2.ready()
  await muxer.requestAddCores({ announce: true, cores: [coreToAnnounce2] })

  blindPeer.on('core-client-mode-changed', (core, mode) => {
    t.alike(core.key, coreToAnnounce.key, 'core key')
    t.is(mode, false, 'client mode is false')
  })

  await once(blindPeer, 'core-downloaded')
})

test('corestore replication defaults passive, but can be set active', async (t) => {
  const { bootstrap } = await getTestnet(t)

  {
    const { blindPeer } = await initBlindPeer(t, bootstrap)
    await blindPeer.ready()
    t.is(blindPeer.store.active, false, 'default passive corestore')
  }

  {
    const { blindPeer } = await initBlindPeer(t, bootstrap, { activeCorestore: true })
    await blindPeer.ready()
    t.is(blindPeer.store.active, true, 'can set active corestore')
  }
})

test('coreTracker does not leak when core closes before refresh completes', async (t) => {
  const { bootstrap } = await getTestnet(t)

  const { blindPeer } = await initBlindPeer(t, bootstrap)

  const core = blindPeer.store.get({ name: 'leak-repro' })
  await core.ready()
  t.is(blindPeer.stats.coreTrackersCreated, 1, 'core trackers created stat')

  await core.close() // insta close to trigger race condition

  await core.core.close() // Force close, rather than relying on the gc (takes ~10s otherwise)

  t.is(blindPeer.activeReplication.size, 0, 'activeReplication entry removed after core closed')
  t.is(blindPeer.stats.coreTrackersDestroyed, 1, 'core trackers destroyed stat')
})

test('activating the same core repeatedly does not leak hypercore sessions and stream close listeners', async (t) => {
  // Repeated add-core requests happen when an autobase changes,
  // but to keep the tests simple we hack into the muxer directly
  // (the test is for the server side anyway)

  const { blindPeer, core, muxer } = await setup(t, {
    peerOpts: { active: false },
    // replicate: false because we want to ensure the blind peer doesn't pull in the updates
    muxerOpts: { replicate: false }
  })
  const [conn] = blindPeer.swarm.connections

  const initListeners = conn.listenerCount('close')

  for (let i = 0; i < 5; i++) {
    await muxer.requestAddCores({ cores: [{ key: core.key, length: core.length }] })
  }

  t.is(blindPeer.stats.activations, 5, 'each add-cores triggered an activation (sanity check)')

  t.is(conn.listenerCount('close') - initListeners, 1, `no close listener leak`)

  const bpCore = blindPeer.store.get(core.key)
  await bpCore.ready()
  t.is(bpCore.sessions.length, 2, 'no new session per request')
  t.is(blindPeer.getActiveReplicationSessions(), 1, 'blind peers own view correct')
  t.is(blindPeer.stats.activatedReplications, 1, 'blind peers own stat correct')
  await Promise.all([new Promise((resolve) => conn.once('close', resolve)), muxer.stream.destroy()])
  t.is(blindPeer.getActiveReplicationSessions(), 0, 'blind peers own stat correct')
})

test('db flush updates correctly for existing records', async (t) => {
  const addCore = async (info) => {
    // slight wait between flushes, so that record timestamps always increase
    // more than 1ms due to the flakiness with ms rounding
    await sleep(10)
    blindPeer.db.addCore(info)
    await blindPeer.flush()
  }

  const { bootstrap } = await getTestnet(t)
  const { blindPeer } = await initBlindPeer(t, bootstrap, { enableGc: false })
  await blindPeer.ready()

  const key = crypto.randomBytes(32)
  await addCore({ key, priority: 0 })

  const initialRecord = await blindPeer.db.getCoreRecord(key)
  // sanity check initial values on new record
  t.is(initialRecord.priority, 0, 'initial priority 0')
  t.is(initialRecord.announce, false, 'initial announce false')
  t.ok(initialRecord.updated > 0, 'initial updated stamp not 0')
  t.ok(initialRecord.active > 0, 'initial active stamp not 0')
  t.is(initialRecord.active, initialRecord.updated, 'initial active and updated stamps match')
  t.is(initialRecord.blocksCleared, 0, 'initial blocksCleared 0')
  t.is(initialRecord.bytesCleared, 0, 'initial bytesCleared 0')

  await addCore({ key, priority: 3, blocksCleared: 5, bytesCleared: 10 })

  const updatedRecord = await blindPeer.db.getCoreRecord(key)
  t.is(updatedRecord.priority, 2, 'new priority clamped down 2')
  t.is(updatedRecord.announce, false, 'new announce is same')
  t.ok(updatedRecord.updated > initialRecord.updated, 'new updated stamp increased')
  t.ok(updatedRecord.active > initialRecord.active, 'new active stamp increased')
  t.is(updatedRecord.active, updatedRecord.updated, 'new active and updated stamps match')
  t.is(updatedRecord.blocksCleared, 5, 'new blocksCleared 5')
  t.is(updatedRecord.bytesCleared, 10, 'new bytesCleared 10')

  await addCore({ key, priority: 1 })
  {
    const record = await blindPeer.db.getCoreRecord(key)
    t.alike(record, updatedRecord, 'did not update for lower priority')
  }

  await addCore({ key, priority: 3 })
  {
    const record = await blindPeer.db.getCoreRecord(key)
    t.alike(record, updatedRecord, 'did not update for higher priority outside the clamp range')
  }

  await addCore({ key, priority: 1, announce: true, bytesCleared: 0 })
  const updatedRecord2 = await blindPeer.db.getCoreRecord(key)
  t.is(updatedRecord2.priority, 2, 'new priority clamped up to 2')
  t.ok(updatedRecord2.updated > updatedRecord.updated, 'new updated stamp increased')
  t.ok(updatedRecord2.active > updatedRecord.active, 'new active stamp increased')
  t.is(updatedRecord2.blocksCleared, 5, 'new blocksCleared is same')
  t.is(updatedRecord2.bytesCleared, 0, 'new bytesCleared 0')

  await addCore({ key, announce: true })
  {
    const record = await blindPeer.db.getCoreRecord(key)
    t.ok(record.updated > updatedRecord2.updated, 'announce "true" always updates')
  }
})

test('adding a core does not switch it to active mode', async (t) => {
  const { bootstrap, blindPeer, swarm, core, muxer } = await setup(t)

  const { swarm: swarm2, store: store2 } = await setupPeer(t, bootstrap, { active: false })
  const coreCopy = store2.get({ key: core.key })
  await coreCopy.ready()
  swarm2.joinPeer(blindPeer.publicKey, { dht: swarm.dht })

  await muxer.requestAddCores({ cores: [core] })
  await waitUntil(t, () => swarm2.connections.size > 0, 'existing channel connected')

  {
    const { swarm, store } = await setupPeer(t, bootstrap, { active: false })
    const coreCopy2 = store.get({ key: core.key })
    await coreCopy2.ready()
    swarm.joinPeer(blindPeer.publicKey, { dht: swarm.dht })
    await waitUntil(t, () => swarm.connections.size > 0, 'new channel connected')

    await t.exception(
      () => coreCopy2.get(1, { timeout: 250 }),
      /REQUEST_TIMEOUT/,
      'did not gossip the core on new channel (blind peer still passive)'
    )
    await t.exception(
      () => coreCopy.get(1, { timeout: 250 }),
      /REQUEST_TIMEOUT/,
      'did not gossip the core on existing channel (blind peer still passive)'
    )
  }
})

test('per referrer rate limit sheds load', async (t) => {
  const perReferrerRateLimitParams = { capacity: 2, intervalMs: 100 }
  const { blindPeer, store, muxer } = await setup(t, {
    blindPeerOpts: { perReferrerRateLimitParams }
  })

  const cores = []
  for (let i = 0; i < 4; i++) {
    const core = store.get({ name: `core${i}` })
    await core.append('block1')
    await core.ready()
    cores.push(core)
  }
  const [core, core2, core3, core4] = cores

  const sameCore = await Promise.allSettled([
    muxer.requestAddCores({ referrer: core.key, cores: [core] }),
    muxer.requestAddCores({ referrer: core.key, cores: [core] }),
    muxer.requestAddCores({ referrer: core.key, cores: [core] })
  ])
  t.is(sameCore[0].status, 'fulfilled')
  t.is(sameCore[1].status, 'fulfilled')
  t.is(sameCore[2].status === 'rejected' && sameCore[2].reason.code, 'RATE_LIMITED')
  t.is(blindPeer.stats.referrerRateLimited, 1)
  t.is(blindPeer.stats.addCoresRx, 3)

  await waitUntil(t, () => blindPeer.perReferrerRateLimit.tokens.size === 0, 'rate limits refilled')

  const twoReferrers = await Promise.allSettled([
    muxer.requestAddCores({ referrer: core.key, cores: [core] }),
    muxer.requestAddCores({ referrer: core2.key, cores: [core2] }),
    muxer.requestAddCores({ referrer: core.key, cores: [core] }),
    muxer.requestAddCores({ referrer: core2.key, cores: [core2] }),
    muxer.requestAddCores({ referrer: core.key, cores: [core] }),
    muxer.requestAddCores({ referrer: core2.key, cores: [core2] })
  ])
  t.is(twoReferrers[0].status, 'fulfilled')
  t.is(twoReferrers[1].status, 'fulfilled')
  t.is(twoReferrers[2].status, 'fulfilled')
  t.is(twoReferrers[3].status, 'fulfilled')
  t.is(twoReferrers[4].status, 'rejected', 'rate limits keys separately')
  t.is(twoReferrers[5].status, 'rejected', 'rate limits keys separately')
  t.is(blindPeer.stats.referrerRateLimited, 3)
  t.is(blindPeer.stats.addCoresRx, 9)

  await waitUntil(t, () => blindPeer.perReferrerRateLimit.tokens.size === 0, 'rate limits refilled')

  const sharedReferrer = await Promise.allSettled([
    muxer.requestAddCores({ referrer: core.key, cores: [core] }),
    muxer.requestAddCores({ referrer: core.key, cores: [core3] }),
    muxer.requestAddCores({ referrer: core.key, cores: [core4] })
  ])
  t.is(sharedReferrer[0].status, 'fulfilled')
  t.is(sharedReferrer[1].status, 'fulfilled')
  t.is(sharedReferrer[2].status, 'rejected', 'different cores share the limit of their referrer')
  t.is(blindPeer.stats.referrerRateLimited, 4)
  t.is(blindPeer.stats.addCoresRx, 12)
  t.is(await blindPeer.db.hasCore(core3.key), true, 'core 3 got added')
  t.is(await blindPeer.db.hasCore(core4.key), false, 'core 4 got skipped due to rate limit')

  await assertUntilIs(t, () => blindPeer.perReferrerRateLimit.tokens.size, 0, 'gc works')
})

test('enables alwaysLatestBlock on corestore', async (t) => {
  const { bootstrap } = await getTestnet(t)
  const { blindPeer } = await initBlindPeer(t, bootstrap)
  await blindPeer.ready()
  t.is(blindPeer.store.alwaysLatestBlock, true)
})

test('add-cores only activates cores with a length difference', async (t) => {
  const { blindPeer, swarm, store, core, muxer } = await setup(t)
  const core2 = store.get({ name: 'core2' })
  await core2.append('Block 0')

  {
    const res = await muxer.requestAddCores({ cores: [core, core2] })
    t.alike(
      res.cores.map((c) => c.activated),
      [true, true],
      'new cores are activated'
    )
    await waitForCoresDownloaded(blindPeer, [core, core2])
    await Promise.all([once(muxer.stream, 'close'), muxer.stream.destroy()])
  }

  {
    const muxer = await setupMuxer(t, swarm, store, blindPeer.publicKey)
    const res = await muxer.requestAddCores({ cores: [core, core2] })
    t.alike(
      res.cores.map((c) => c.activated),
      [false, false],
      'unchanged cores are not activated'
    )
    t.is(blindPeer.stats.activations, 2, 'no extra activations')
    await Promise.all([once(muxer.stream, 'close'), muxer.stream.destroy()])
  }

  await core.append('Block 2') // while disconnected

  {
    const muxer = await setupMuxer(t, swarm, store, blindPeer.publicKey)
    const res = await muxer.requestAddCores({ cores: [core, core2] })
    t.alike(
      res.cores.map((c) => c.activated),
      [true, false],
      'only the changed core is activated'
    )
    t.is(res.cores[0].length, 2, 'responds with the length known before the request')
    t.is(blindPeer.stats.activations, 3, 'one extra activation')
    await waitForCoresDownloaded(blindPeer, [core])
    t.pass('downloaded the new block')
  }
})
