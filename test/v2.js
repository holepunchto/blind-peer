const test = require('brittle')
const { once } = require('events')
const b4a = require('b4a')
const HyperDHTAddress = require('hyperdht-address')
const IdEnc = require('hypercore-id-encoding')
const blindPush = require('blind-push')
const Client = require('blind-peering')
const Autobase = require('autobase')
const Autobee = require('autobee')
const {
  DEBUG,
  setupCoreHolder,
  initBlindPeer,
  setupPushGateway,
  getBlindPeerStoredLength,
  waitUntilStoredOn,
  waitForCoresDownloaded,
  getTestnet,
  setupPeer,
  sleep,
  waitUntil,
  assertUntilIs
} = require('./helpers')

const clientOpts = { batchIdleWait: 250, batchMaxWait: 1000 }

test('client can use a blind-peer to add a core', async (t) => {
  const { bootstrap } = await getTestnet(t)

  const { blindPeer } = await initBlindPeer(t, bootstrap)

  const { core, swarm, store } = await setupCoreHolder(t, bootstrap)
  const client = createClient(t, swarm.dht, store, { keys: [blindPeer.publicKey] })
  const coreKey = core.key
  const [[record]] = await Promise.all([once(blindPeer, 'add-core'), client.addCore(core)])
  t.alike(record.key, coreKey, 'added the core')
  t.is(record.priority, 0, '0 Default priority')
  t.is(record.announce, false, 'default no announce')

  await waitForCoresDownloaded(blindPeer, [core])
  await client.close()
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

test('client can use a blind-peer to add an autobase', async (t) => {
  const tFirstAdd = t.test()
  tFirstAdd.plan(1)

  const { bootstrap } = await getTestnet(t)

  const { blindPeer } = await initBlindPeer(t, bootstrap)

  const {
    swarm: indexerSwarm,
    base: indexer,
    store: indexerStore
  } = await setupAutobaseHolder(t, bootstrap)
  await indexerSwarm.flush()

  const bases = []
  for (let i = 0; i < 2; i++) {
    const { swarm, base, store } = await setupAutobaseHolder(t, bootstrap, indexer.local.key)
    await swarm.flush()
    await Promise.all([
      once(base, 'is-indexer'),
      indexer.append({ add: b4a.toString(base.local.key, 'hex') })
    ])

    await base.append({ some: 'thing' })
    bases.push({ base, swarm, store })
  }

  await indexer.append({ some: 'thing' })
  for (const { base } of bases) {
    await base.append({ other: 'thing' })
  }

  await sleep(1000) // Give time to stabilise the signed lengths
  t.is(indexer.activeWriters.map.size, 3, '3 active writers (sanity check)')

  const nrCoresInAutobase = 6 // could change if autobase internals change

  // A first writer adds the autobase
  {
    const expectedAddedKeys = new Set([
      ...[...indexer.views()].map((v) => b4a.toString(v.key, 'hex')),
      ...[...indexer.activeWriters].map((w) => b4a.toString(w.core.key, 'hex'))
    ])
    t.is(expectedAddedKeys.size, nrCoresInAutobase, 'sanity check')

    let nrAdded = 0
    const addedKeys = new Set()

    let done = false
    const onaddcore = (record) => {
      nrAdded++
      addedKeys.add(b4a.toString(record.key, 'hex'))
      if (addedKeys.size > expectedAddedKeys.size) {
        t.fail('more keys added than expected')
      }
      if (addedKeys.size === expectedAddedKeys.size && !done) {
        done = true // We don't want to test that a core never gets added twice here (too restrictive, and causes flakiness)
        if (DEBUG) {
          console.log('total add core requests received', nrAdded, 'unique:', addedKeys.size)
        }
        tFirstAdd.alike(addedKeys, expectedAddedKeys, 'expected cores added')
      }
    }
    blindPeer.on('add-core', onaddcore)

    const client = createClient(t, indexerSwarm.dht, indexerStore, {
      ...clientOpts,
      keys: [blindPeer.publicKey]
    })
    await client.addAutobase(indexer)
    await tFirstAdd

    // Give some time to sync
    await sleep(500)
    blindPeer.off('add-core', onaddcore)
  }

  // Another writer adds the autobase as well.
  // No cores get re-added when they didn't change
  // Note: this test originally flaked because due to autobase acks,
  // some cores can change. So we merely test that at most 1 core gets added
  {
    let nrAdded = 0
    const addedKeys = new Set()
    const onaddcore = (record) => {
      nrAdded++
      if (DEBUG) console.log('added core', nrAdded)
      addedKeys.add(b4a.toString(record.key, 'hex'))
    }
    blindPeer.on('add-core', onaddcore)
    const requestProcessed = once(blindPeer, 'add-cores-done')

    const client = createClient(t, bases[0].swarm.dht, bases[0].store, {
      keys: [blindPeer.publicKey]
    })
    await client.addAutobase(bases[0].base)
    await requestProcessed

    t.is(addedKeys.size <= 1, true, 'no more than 1 key was added in the second run')
  }
})

test('client can use a blind-peer to add an autobee', async (t) => {
  const { bootstrap } = await getTestnet(t)
  const { blindPeer } = await initBlindPeer(t, bootstrap)
  const { swarm, store, bee } = await setupAutobeeHolder(t, bootstrap)
  await bee.append(JSON.stringify({ block: 1 }))

  const client = createClient(t, swarm.dht, store, { keys: [blindPeer.publicKey] })

  const addedKeys = []
  const onaddcore = (record) => {
    addedKeys.push(b4a.toString(record.key, 'hex'))
  }
  blindPeer.on('add-core', onaddcore)

  await client.addAutobase(bee)
  await waitUntil(t, () => addedKeys.length >= 3, 'the blind peer added the cores')
  await sleep(500) // no further cores should get added

  const expectedKeys = [
    b4a.toString(bee.key, 'hex'),
    b4a.toString(bee.bee.core.key, 'hex'),
    b4a.toString(bee.system.bee.core.key, 'hex')
  ]

  t.alike(addedKeys.sort(), expectedKeys.sort(), 'correct cores were added')

  await client.close()
  await bee.close()
  await swarm.destroy()

  {
    const { swarm, bee: reader } = await setupAutobeeHolder(t, bootstrap, bee.key)
    await swarm.flush()

    const node = await reader.view.get(Buffer.from('latest'))
    t.absent(node, 'no data before joining blind-peer')

    swarm.joinPeer(blindPeer.publicKey, { dht: swarm.dht })
    await assertUntilIs(
      t,
      async () => {
        const node = await reader.view.get(Buffer.from('latest'))
        return node && JSON.parse(node.value).block
      },
      1,
      'get data from blind-peer'
    )
  }
})

test('client can ask a blind-peer to create and forward a push notification', async (t) => {
  const { bootstrap } = await getTestnet(t)

  const { gateway, sentMessages } = await setupPushGateway(t, bootstrap)
  const { blindPeer } = await initBlindPeer(t, bootstrap, {
    pushGatewayKeys: [gateway.publicKey]
  })

  const { core, swarm, store } = await setupCoreHolder(t, bootstrap)
  await core.setUserData('referrer', core.key)
  const client = createClient(t, swarm.dht, store, { keys: [blindPeer.publicKey] })

  const upgrade = { start: 0, length: 1 }

  await Promise.all([once(blindPeer, 'add-cores-done'), client.addCore(core)])
  const [, response] = await Promise.all([
    once(blindPeer, 'notification-sent'),
    client.sendNotification(core, { extra: b4a.from('extra'), upgrade })
  ])

  t.is(sentMessages.length, 1, 'gateway received one forwarded push')
  t.is(response.length, core.length, 'push notification length is correct')

  const rawPayload = b4a.from(sentMessages[0].android.data.payload, 'base64')
  const notification = blindPush.decode(rawPayload)
  t.alike(notification.discoveryKey, core.discoveryKey, 'room discovery key forwarded')

  const result = await blindPush.readNotification(
    core.state.storage.store,
    core.key,
    notification.payload
  )

  t.ok(result, 'forwarded payload can be verified')
  t.alike(result.extra, b4a.from('extra'), 'notification extra')
  t.alike(result.result.key, core.key, 'verified payload targets the sender core')
  t.is(result.result.block.index, core.length - 1, 'verified payload contains the latest block')
  t.is(
    result.result.proof.upgrade.length,
    upgrade.length,
    'verified payload contains the chosen upgrade length'
  )
  t.is(blindPeer.stats.notificationsRx, 1, 'blind-peer notification rx stat')
  t.is(blindPeer.stats.notificationsSent, 1, 'blind-peer notification sent stat')
  t.is(client.stats.notificationsTx, 1, 'blind-peering notification tx stat')
})

// TODO: revisit. These cover v2-only client features (setKeys, keys option), which
// no longer exist in blind-peering v3, so they have no equivalent there

test('client can change to a new blind-peer', async (t) => {
  const { bootstrap } = await getTestnet(t)

  const { blindPeer } = await initBlindPeer(t, bootstrap)

  const { blindPeer: blindPeer2 } = await initBlindPeer(t, bootstrap)

  const { core, swarm, store } = await setupCoreHolder(t, bootstrap)
  const client = createClient(t, swarm.dht, store, { keys: [blindPeer.publicKey] })
  const coreKey = core.key
  await Promise.all([once(blindPeer, 'add-core'), client.addCore(core)])

  const addedToBlindPeer2 = once(blindPeer2, 'add-core')
  client.setKeys([blindPeer2.publicKey])
  await addedToBlindPeer2

  {
    const { swarm, store } = await setupPeer(t, bootstrap)
    const core = store.get({ key: coreKey })
    await core.ready()
    swarm.joinPeer(blindPeer2.publicKey, { dht: swarm.dht })

    await waitUntil(t, () => core.peers.length > 0, 'connected to the blind peer')

    const block = await core.get(1)
    t.is(b4a.toString(block), 'Block 1', 'Can download the core from the blind peer')
  }
})

test('client can migrate multiple cores to multiple blind-peers and preserve settings', async (t) => {
  const { bootstrap } = await getTestnet(t)
  const [blindPeer1, blindPeer2, blindPeer3, blindPeer4, blindPeer5, blindPeer6] =
    await setupBlindPeers(t, bootstrap, 6)

  const { core, swarm, store } = await setupCoreHolder(t, bootstrap)
  const core2 = store.get({ name: 'core2' })
  await core2.append('Block 0')

  const coreKey = core.key
  const coreKey2 = core2.key

  const client = createClient(t, swarm.dht, store, {
    keys: [blindPeer1.publicKey, blindPeer2.publicKey, blindPeer3.publicKey]
  })
  await client.addCore(core, { priority: 1, pick: 1, target: blindPeer5.publicKey })
  await client.addCore(core2, { pick: 3 })

  await waitUntilStoredOn(t, [blindPeer1, blindPeer2, blindPeer3], core, 1)
  await waitUntilStoredOn(t, [blindPeer1, blindPeer2, blindPeer3], core2, 3)

  const core1Results = await Promise.all([
    getBlindPeerStoredLength(blindPeer1, coreKey),
    getBlindPeerStoredLength(blindPeer2, coreKey),
    getBlindPeerStoredLength(blindPeer3, coreKey)
  ])

  // Sanity check that it is what we expect before keys change
  t.ok(core1Results.indexOf(2) === core1Results.lastIndexOf(2), '1 blindPeer swarmed for core1')
  t.ok(core1Results.indexOf(0) !== core1Results.lastIndexOf(0), '2 blindPeers not swarm for core1')

  t.is(await getBlindPeerStoredLength(blindPeer1, coreKey2), 1, 'blindPeer1 swarmed for core2')
  t.is(await getBlindPeerStoredLength(blindPeer2, coreKey2), 1, 'blindPeer2 swarmed for core2')
  t.is(await getBlindPeerStoredLength(blindPeer3, coreKey2), 1, 'blindPeer3 swarmed for core2')

  const bp5AddsCore1 = t.test()
  bp5AddsCore1.plan(1)
  const bp5AddsCore2 = t.test()
  bp5AddsCore2.plan(1)
  blindPeer5.on('add-core', (record) => {
    if (record.key.equals(coreKey)) {
      bp5AddsCore1.is(record.priority, 1, 'blindPeer5 added core1 with priority 1')
      return
    }
    if (record.key.equals(coreKey2)) {
      bp5AddsCore2.is(record.priority, 0, 'blindPeer5 added core2 with priority 0')
      return
    }
    bp5AddsCore1.fail('blindPeer5 should add only two cores')
  })

  client.setKeys([blindPeer4.publicKey, blindPeer5.publicKey, blindPeer6.publicKey])

  await bp5AddsCore1
  await bp5AddsCore2

  await waitUntilStoredOn(t, [blindPeer5], core, 1)
  await waitUntilStoredOn(t, [blindPeer4, blindPeer5, blindPeer6], core2, 3)

  t.is(await getBlindPeerStoredLength(blindPeer4, coreKey), 0, 'blindPeer4 not swarm for core1')
  t.is(await getBlindPeerStoredLength(blindPeer5, coreKey), 2, 'blindPeer5 swarmed for core1')
  t.is(await getBlindPeerStoredLength(blindPeer6, coreKey), 0, 'blindPeer6 not swarm for core1')

  t.is(await getBlindPeerStoredLength(blindPeer4, coreKey2), 1, 'blindPeer4 swarmed for core2')
  t.is(await getBlindPeerStoredLength(blindPeer5, coreKey2), 1, 'blindPeer5 swarmed for core2')
  t.is(await getBlindPeerStoredLength(blindPeer6, coreKey2), 1, 'blindPeer6 swarmed for core2')
})

test('client can change blind-peer for an autobase', async (t) => {
  const { bootstrap } = await getTestnet(t)

  const { blindPeer } = await initBlindPeer(t, bootstrap)

  const { blindPeer: blindPeer2 } = await initBlindPeer(t, bootstrap)

  const {
    swarm: indexerSwarm,
    base: indexer,
    store: indexerStore
  } = await setupAutobaseHolder(t, bootstrap)
  await indexerSwarm.flush()

  await indexer.append({ block: 0 })

  const client = createClient(t, indexerSwarm.dht, indexerStore, {
    keys: [blindPeer.publicKey]
  })
  await client.addAutobase(indexer)
  await indexer.append({ block: 1 })

  const view = { key: indexer.views()[0].key, length: 2 }
  await waitForCoresDownloaded(blindPeer, [view])

  client.setKeys([blindPeer2.publicKey])

  await waitForCoresDownloaded(blindPeer2, [view])

  await client.close()
  await indexerSwarm.destroy()

  await replicateAndAssert(blindPeer.publicKey, 'Can read from blindPeer1')
  await replicateAndAssert(blindPeer2.publicKey, 'Can read from blindPeer2')

  async function replicateAndAssert(blindPeerKey, message) {
    const { swarm: readerSwarm, store: readerStore } = await setupAutobaseHolder(
      t,
      bootstrap,
      indexer.local.key
    )
    await readerSwarm.flush()
    const core = readerStore.get({ key: indexer.views()[0].key, valueEncoding: 'json' })
    await core.ready()
    readerSwarm.joinPeer(blindPeerKey, { dht: readerSwarm.dht })
    await waitUntil(t, () => core.peers.length > 0, 'connected to the blind peer')

    const block = await core.get(1)
    t.alike(block, { block: 1 }, `${message} - alike`)

    await readerSwarm.destroy()
  }
})

test('client can change multiple blind-peers for multiple autobases', async (t) => {
  const { bootstrap } = await getTestnet(t)

  const { blindPeer: blindPeer1 } = await initBlindPeer(t, bootstrap)
  const { blindPeer: blindPeer2 } = await initBlindPeer(t, bootstrap)
  const { blindPeer: blindPeer3 } = await initBlindPeer(t, bootstrap)
  const { blindPeer: blindPeer4 } = await initBlindPeer(t, bootstrap)

  const { swarm, store } = await setupPeer(t, bootstrap)
  const base1 = await initAutobase()
  const base2 = await initAutobase('base2')
  await base2.append({ block: 3 })

  const client = createClient(t, swarm.dht, store, {
    keys: [blindPeer1.publicKey, blindPeer2.publicKey]
  })

  await client.addAutobase(base1, { pick: 1, target: blindPeer3.publicKey })
  await client.addAutobase(base2, { pick: 2 })
  await sleep(1000)

  const lengths = await Promise.all([
    getCoreLength(blindPeer1, base1),
    getCoreLength(blindPeer2, base1)
  ])

  // sanity check that it swarms as we expect before keys change
  // for base1, it is random on which blind-peer it will end up
  t.ok(lengths.indexOf(0) !== -1 && lengths.indexOf(2) !== -1, '1 blindPeer swarmed base1')
  t.is(await getCoreLength(blindPeer1, base2), 3, 'blindPeer1 swarmed base2')
  t.is(await getCoreLength(blindPeer2, base2), 3, 'blindPeer2 swarmed base2')

  client.setKeys([blindPeer3.publicKey, blindPeer4.publicKey])
  await sleep(1000)

  t.is(await getCoreLength(blindPeer3, base1), 2, 'blindPeer3 swarmed base1')
  t.is(await getCoreLength(blindPeer4, base1), 0, 'blindPeer4 did not swarm base1')
  t.is(await getCoreLength(blindPeer3, base2), 3, 'blindPeer3 swarmed base2')
  t.is(await getCoreLength(blindPeer4, base2), 3, 'blindPeer4 swarmed base2')

  async function getCoreLength(blindPeer, key) {
    const core = blindPeer.store.get({ key: key.view.key })
    await core.ready()
    return core.length
  }

  async function initAutobase(namespace = 'base') {
    const { base } = await loadAutobase(t, store, null, { namespace })
    await base.append({ block: 0 })
    await base.append({ block: 1 })

    return base
  }
})

test('client only acceps valid keys', async (t) => {
  const { bootstrap } = await getTestnet(t)

  const aaa = b4a.from('a'.repeat(64), 'hex')
  const bbb = b4a.from('b'.repeat(64), 'hex')
  const validKeys = [HyperDHTAddress.encode(aaa, bootstrap), bbb, 'c'.repeat(64)]

  const { swarm, store } = await setupCoreHolder(t, bootstrap)
  const client = createClient(t, swarm.dht, store, { keys: validKeys })
  t.alike(
    new Set(client.keys),
    new Set([aaa, bbb, b4a.from('c'.repeat(64), 'hex')]),
    'uses expected keys'
  )
  t.alike(
    new Set(client.keys),
    new Set([aaa, bbb, b4a.from('c'.repeat(64), 'hex')]),
    'uses expected keys'
  )

  t.exception(() => createClient(t, swarm.dht, store, { keys: [...validKeys, 'a'.repeat(63)] }))
  t.exception(() =>
    createClient(t, swarm.dht, store, { keys: [...validKeys, b4a.from('a'.repeat(63))] })
  )
})

// TODO: add delete to client

test.skip('Trusted peers can delete a core', async (t) => {
  const tEvents = t.test('events')
  tEvents.plan(7)

  const { bootstrap } = await getTestnet(t)

  const { core, swarm, store } = await setupCoreHolder(t, bootstrap)

  const trustedPubKeys = [swarm.dht.defaultKeyPair.publicKey]
  const { blindPeer } = await initBlindPeer(t, bootstrap, { trustedPubKeys })

  let firstDelete = true
  blindPeer.on('delete-core', (stream, { key, existing }) => {
    if (firstDelete) {
      tEvents.alike(stream.remotePublicKey, trustedPubKeys[0], 'delete-core stream')
      tEvents.alike(key, core.key, 'delete-core key')
      tEvents.is(existing, true, 'delete-core existing')
      firstDelete = false
      return
    }
    tEvents.is(existing, false, 'delete-core existing when it is not')
  })
  blindPeer.on('delete-core-end', (stream, { key, announced }) => {
    tEvents.alike(stream.remotePublicKey, trustedPubKeys[0], 'delete-core-end stream')
    tEvents.alike(key, core.key, 'delete-core-end key')
    tEvents.is(announced, true, 'delete-core-end announced')
  })
  const client = createClient(t, swarm.dht, store, { keys: [blindPeer.publicKey] })
  const coreKey = core.key
  const [[record]] = await Promise.all([
    once(blindPeer, 'add-core'),
    client.addCore(core, { announce: true })
  ])
  t.alike(record.key, coreKey, 'added the core')
  t.is(await blindPeer.db.hasCore(coreKey), true, 'core in db')

  await waitForCoresDownloaded(blindPeer, [core])

  t.is(blindPeer.db.digest.cores, 1, '1 core in digest (sanity check)')
  t.is(blindPeer.db.digest.bytesAllocated > 0, true, 'digest has bytes allocated of the core')

  const [res] = await client.deleteCore(coreKey)
  t.is(res, true, 'returns true if core existed and is now deleted')
  t.is(await blindPeer.db.hasCore(coreKey), false, 'core removed from db')
  t.is(blindPeer.db.digest.cores, 0, 'core removed from digest')
  t.is(blindPeer.db.digest.bytesAllocated === 0, true, 'digest no longer has bytes allocated')

  const [res2] = await client.deleteCore(coreKey)
  t.is(res2, false, 'returns false if core did not exist')

  await swarm.destroy()
})

// TODO: add delete to client

test.skip('Untrusted peers cannot delete a core', async (t) => {
  t.plan(6)
  const { bootstrap } = await getTestnet(t)

  const { core, swarm, store } = await setupCoreHolder(t, bootstrap)

  const { blindPeer } = await initBlindPeer(t, bootstrap, {
    trustedPubKeys: [IdEnc.decode('a'.repeat(64))]
  })

  blindPeer.once('delete-blocked', (stream, { key }) => {
    t.alike(stream.remotePublicKey, swarm.dht.defaultKeyPair.publicKey, 'delete-blocked stream')
    t.alike(key, core.key, 'delete-blocked key')
  })

  const client = createClient(t, swarm.dht, store, { keys: [blindPeer.publicKey] })
  const coreKey = core.key
  const [[record]] = await Promise.all([once(blindPeer, 'add-core'), client.addCore(core, coreKey)])
  t.alike(record.key, coreKey, 'added the core')
  t.is(await blindPeer.db.hasCore(coreKey), true, 'core in db')

  try {
    await client.deleteCore(coreKey)
  } catch (e) {
    t.is(e.cause.message.includes('Only trusted peers can delete cores'), true, 'expected err msg')
  }
  t.is(await blindPeer.db.hasCore(coreKey), true, 'core still in db')

  await swarm.destroy()
})

// Helpers

function createClient(t, dht, store, opts) {
  const client = new Client(dht, store, opts)
  t.teardown(async () => await client.close())
  return client
}

async function loadAutobase(
  t,
  store,
  autobaseBootstrap = null,
  { addIndexers = true, namespace = 'base', autobaseOpts = {} } = {}
) {
  const open = (store) => {
    return store.get('view', { valueEncoding: 'json' })
  }

  const apply = async (batch, view, base) => {
    for (const { value } of batch) {
      if (value.add) {
        const key = b4a.from(value.add, 'hex')
        await base.addWriter(key, { indexer: addIndexers })
        continue
      }

      if (view) await view.append(value)
    }
  }

  const base = new Autobase(store.namespace(namespace), autobaseBootstrap, {
    open,
    apply,
    valueEncoding: 'json',
    ackInterval: 10,
    ackThreshold: 0,
    ...autobaseOpts
  })
  await base.ready()
  t.teardown(
    async () => {
      if (!base.closing) await base.update()
      await base.close()
    },
    { order: -1 }
  )
  return { base }
}

async function loadAutobee(t, store, key = null) {
  async function apply(nodes, view, host) {
    for (const node of nodes) {
      const op = JSON.parse(node.value)

      if (op.addWriter) host.addWriter(op.addWriter)
      if (op.removeWriter) host.removeWriter(op.removeWriter)

      const w = view.write()
      w.tryPut(Buffer.from('latest'), node.value)
      await w.flush()
    }
  }

  const bee = new Autobee(store.namespace('autobee'), key, {
    isTrusted: (key) => true,
    mostRecentTrusted: () => ({ key: bee.local.key, length: bee.local.length }),
    apply
  })
  t.teardown(async () => await bee.close())
  await bee.ready()

  return { bee }
}

async function setupBlindPeers(t, bootstrap, amount) {
  const blindPeers = []

  for (let i = 0; i < amount; i++) {
    const { blindPeer } = await initBlindPeer(t, bootstrap)
    blindPeers.push(blindPeer)
  }

  return blindPeers
}

async function setupAutobaseHolder(t, bootstrap, autobaseBootstrap = null, autobaseOpts = {}) {
  const { swarm, store } = await setupPeer(t, bootstrap)
  const { wakeup, base } = await loadAutobase(t, store, autobaseBootstrap, { autobaseOpts })
  swarm.join(base.discoveryKey)

  return { swarm, store, base, wakeup }
}

async function setupAutobeeHolder(t, bootstrap, key = null) {
  const { swarm, store } = await setupPeer(t, bootstrap)
  const { bee } = await loadAutobee(t, store, key)
  swarm.join(bee.discoveryKey)

  return { swarm, store, bee }
}
