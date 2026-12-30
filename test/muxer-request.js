const test = require('brittle')
const b4a = require('b4a')
const crypto = require('hypercore-crypto')
const { setup, waitUntilStoredOn } = require('./helpers')

test('muxer requestAddCores resolves with the per-core response', async (t) => {
  const { core, muxer } = await setup(t)

  const res = await muxer.requestAddCores({ cores: [{ key: core.key, length: core.length }] })
  t.is(res.cores.length, 1, 'one entry per requested core')
  t.ok(b4a.equals(res.cores[0].key, core.key), 'response refers to the requested core')
  t.is(res.cores[0].length, 0, 'blind peer did not have the core yet')
  t.is(res.cores[0].activated, true, 'new core is activated')
})

test('muxer requestSendNotification resolves once processed', async (t) => {
  const { blindPeer, core, muxer } = await setup(t)

  const request = {
    block: { key: core.key, index: core.length - 1 },
    destination: { key: core.key, discoveryKey: crypto.discoveryKey(core.key) }
  }

  t.alike(
    await muxer.requestSendNotification(request),
    { length: 0 },
    'resolves with an empty response'
  )
  t.is(blindPeer.stats.notificationsRx, 1)
})

test('muxer requestSendNotification for an unknown core rejects without closing the channel', async (t) => {
  const { core, muxer } = await setup(t, {
    blindPeerOpts: {
      pushGatewayKeys: ['a'.repeat(64)]
    }
  })

  const request = {
    block: { key: core.key, index: core.length - 1 },
    destination: { key: core.key, discoveryKey: crypto.discoveryKey(core.key) }
  }

  try {
    await muxer.requestSendNotification(request)
    t.fail('must error')
  } catch (e) {
    t.is(e.code, 'UNKNOWN_CORE')
  }

  const res = await muxer.requestAddCores({ cores: [{ key: core.key, length: core.length }] })
  t.is(res.cores.length, 1, 'channel still usable')
})

test('core in corestore but missing from db is re-added after UNKNOWN_CORE', async (t) => {
  const { blindPeer, core, muxer } = await setup(t, {
    blindPeerOpts: {
      pushGatewayKeys: ['a'.repeat(64)],
      retryRecordLookupTimeout: 10
    }
  })

  await muxer.requestAddCores({ cores: [{ key: core.key, length: core.length }] })
  await waitUntilStoredOn(t, [blindPeer], core, 1)

  // Simulate the edge case: core stays in the corestore, but its db record is gone
  blindPeer.db.deleteCore(core.key)
  await blindPeer.flush()
  t.is(await blindPeer.db.getCoreRecord(core.key), null, 'sanity: record removed')

  const request = {
    block: { key: core.key, index: core.length }, // block the blind peer does not have
    destination: { key: core.key, discoveryKey: crypto.discoveryKey(core.key) }
  }
  await t.exception(() => muxer.requestSendNotification(request), /UNKNOWN_CORE/)
  t.is(blindPeer.unknownCores.size, 1, 'core tracked as unknown')
  t.is(blindPeer.stats.unknownCoresReAdded, 0, 'sanity: not re-added yet')

  const readded = []
  blindPeer.on('unknown-core-readded', (record) => readded.push(record))

  await muxer.requestAddCores({ cores: [{ key: core.key, length: core.length }] })
  const record = await blindPeer.db.getCoreRecord(core.key)
  t.ok(record, 'record re-added to the db')
  t.is(record.length, core.length, 'stored length restored')
  t.is(record.bytesAllocated, core.byteLength, 'bytesAllocated restored')
  t.is(blindPeer.digest.bytesAllocated, core.byteLength, 'digest bytesAllocated includes the core')
  t.is(readded.length, 1, 'unknown-core-readded emitted once')
  t.ok(b4a.equals(readded[0].key, core.key), 'event refers to the re-added core')
  t.is(blindPeer.unknownCores.size, 0, 'removed from the set')
  t.is(blindPeer.stats.unknownCoresReAdded, 1, 'counter incremented')
})
