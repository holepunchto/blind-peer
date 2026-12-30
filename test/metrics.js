const test = require('brittle')
const { once } = require('events')
const promClient = require('bare-prom-client')
const Wakeup = require('protomux-wakeup')
const IdEnc = require('hypercore-id-encoding')
const crypto = require('hypercore-crypto')
const { AdminQueryTopKEncoding } = require('blind-peer-encodings')
const TopKWindow = require('../lib/top-k.js')
const {
  setup,
  setupCoreHolder,
  initBlindPeer,
  waitForCoresDownloaded,
  runGc,
  setupAdminClient,
  getTestnet,
  setupPeer,
  setupMuxer,
  assertUntilIs
} = require('./helpers')

test('Prometheus metrics', async (t) => {
  // DEVNOTE: mostly copies the 'garbage collection when space limit reached' test
  const { bootstrap } = await getTestnet(t)

  const enableGc = false // We trigger it manually, so we can test the accounting
  const { blindPeer } = await initBlindPeer(t, bootstrap, { enableGc, maxBytes: 10_000 })
  blindPeer.registerMetrics(promClient)
  t.teardown(() => {
    promClient.register.clear()
  })

  {
    const metrics = await promClient.register.metrics()
    t.ok(metrics.includes('blind_peer_bytes_allocated 0'), 'blind_peer_bytes_allocated included')
    t.ok(metrics.includes('blind_peer_bytes_gcd 0'), 'blind_peer_bytes_gcd included')
    t.ok(metrics.includes('blind_peer_gc_prio_0 0'), 'blind_peer_gc_prio_0 included')
    t.ok(metrics.includes('blind_peer_gc_prio_1 0'), 'blind_peer_gc_prio_1 included')
    t.ok(metrics.includes('blind_peer_gc_prio_2 0'), 'blind_peer_gc_prio_2 included')
    t.ok(metrics.includes('blind_peer_gc_cores_total 0'), 'blind_peer_gc_cores_total included')
    t.ok(
      metrics.includes('blind_peer_gc_cores_first_time_total 0'),
      'blind_peer_gc_cores_first_time_total included'
    )
    t.ok(metrics.includes('blind_peer_cores_added 0'), 'blind_peer_cores_added included')
    t.ok(metrics.includes('blind_peer_cores 0'), 'blind_peer_cores included')
    t.ok(metrics.includes('blind_peer_core_activations 0'), 'blind_peer_core_activations included')
    t.ok(
      metrics.includes('blind_peer_active_replication_sessions 0'),
      'blind_peer_active_replication_sessions included'
    )
    t.ok(
      metrics.includes('blind_peer_replication_sessions_opened 0'),
      'blind_peer_replication_sessions_opened included'
    )
    t.ok(metrics.includes('# TYPE blind_peer_wakeups gauge'), 'blind_peer_wakeups')
    t.ok(metrics.includes('blind_peer_db_flushes 0'), 'blind_peer_db_flushes')
    t.ok(metrics.includes('blind_peer_announced_cores 0'), 'blind_peer_announced_cores')
    t.ok(metrics.includes('protomux_wakeup_topics_added 0'), 'protomux_wakeup_topics_added')
    t.ok(metrics.includes('blind_peer_rocks_gets'), 'blind_peer_rocks_gets')
    t.ok(metrics.includes('blind_peer_rocks_puts'), 'blind_peer_rocks_puts')
    t.ok(metrics.includes('blind_peer_rocks_deletes'), 'blind_peer_rocks_deletes')
    t.ok(metrics.includes('blind_peer_rocks_range_deletes'), 'blind_peer_rocks_range_deletes')
    t.ok(metrics.includes('blind_peer_rocks_read_batches'), 'blind_peer_rocks_read_batches')
    t.ok(metrics.includes('blind_peer_rocks_write_batches'), 'blind_peer_rocks_write_batches')
    t.ok(metrics.includes('blind_peer_add_cores_rx 0'), 'blind_peer_add_cores_rx')
    t.ok(metrics.includes('blind_peer_referrer_rate_limited 0'), 'blind_peer_referrer_rate_limited')
    t.ok(metrics.includes('blind_peer_muxer_paired 0'), 'blind_peer_muxer_paired')
    t.ok(metrics.includes('blind_peer_muxer_errors 0'), 'blind_peer_muxer_error')
    t.ok(metrics.includes('blind_peer_corestore_active 0'), 'blind_peer_corestore_active')
    t.ok(
      metrics.includes('blind_peer_push_notifications_active 0'),
      'blind_peer_push_notifications_active'
    )
    t.ok(metrics.includes('blind_peer_push_notifications_rx 0'), 'blind_peer_push_notifications_rx')
    t.ok(
      metrics.includes('blind_peer_push_notifications_sent 0'),
      'blind_peer_push_notifications_sent'
    )
    t.ok(
      metrics.includes('blind_peer_push_notifications_errors 0'),
      'blind_peer_push_notifications_errors'
    )

    t.ok(metrics.includes('blind_peer_core_trackers_created 0'), 'blind_peer_core_trackers_created')
    t.ok(
      metrics.includes('blind_peer_core_trackers_destroyed 0'),
      'blind_peer_core_trackers_destroyed'
    )
    t.ok(metrics.includes('blind_peer_core_reset_download 0'), 'blind_peer_core_reset_download')
    t.ok(metrics.includes('blind_peer_unknown_cores_readded 0'), 'blind_peer_unknown_cores_readded')
  }

  const nrCores = 10
  const nrBlocks = 200
  const cores = []

  const { swarm, store } = await setupCoreHolder(t, bootstrap)
  {
    const muxer = await setupMuxer(t, swarm, store, blindPeer.publicKey)

    for (let i = 0; i < nrCores; i++) {
      const core = store.get({ name: `core-${i}` })
      cores.push(core)
      const blocks = []
      for (let j = 0; j < nrBlocks; j++) blocks.push(`core-${i}-block-${j}`)
      await core.append(blocks)
      await muxer.requestAddCores({ cores: [core] })
    }
  }

  await waitForCoresDownloaded(blindPeer, cores)

  const { bytesCleared } = await runGc(blindPeer)

  const nowBytes = blindPeer.digest.bytesAllocated
  t.is(nowBytes < 10_000, true, 'gcd till below limit')

  const getMetricValue = (text, name) => {
    return parseInt(text.split(`\n${name} `)[1].split('\n')[0]) // hack
  }

  {
    const metrics = await promClient.register.metrics()
    t.is(getMetricValue(metrics, 'blind_peer_bytes_gcd'), bytesCleared, 'blind_peer_bytes_gcd')
    t.is(getMetricValue(metrics, 'blind_peer_cores_added'), nrCores, 'blind_peer_cores_added')
    t.is(
      getMetricValue(metrics, 'blind_peer_bytes_allocated'),
      nowBytes,
      'blind_peer_bytes_allocated'
    )
    t.is(getMetricValue(metrics, 'blind_peer_cores'), nrCores, 'blind_peer_cores')
    t.is(getMetricValue(metrics, 'blind_peer_db_flushes') > 0, true, 'blind_peer_db_flushes')
  }

  {
    const metrics = await promClient.register.metrics()
    const blindPeerRocksDeletes = getMetricValue(metrics, 'blind_peer_rocks_deletes')
    t.ok(blindPeerRocksDeletes > 0, `blind_peer_rocks_deletes ${blindPeerRocksDeletes}`)
    const blindPeerRocksRangeDeletes = getMetricValue(metrics, 'blind_peer_rocks_range_deletes')
    t.ok(
      blindPeerRocksRangeDeletes > 0,
      `blind_peer_rocks_range_deletes ${blindPeerRocksRangeDeletes}`
    )
    const blindPeerRocksGets = getMetricValue(metrics, 'blind_peer_rocks_gets')
    t.ok(blindPeerRocksGets > 0, `blind_peer_rocks_gets ${blindPeerRocksGets}`)
    const blindPeerRocksPuts = getMetricValue(metrics, 'blind_peer_rocks_puts')
    t.ok(blindPeerRocksPuts > 0, `blind_peer_rocks_puts ${blindPeerRocksPuts}`)
    const blindPeerRocksReadBatches = getMetricValue(metrics, 'blind_peer_rocks_read_batches')
    t.ok(
      blindPeerRocksReadBatches > 0,
      `blind_peer_rocks_read_batches ${blindPeerRocksReadBatches}`
    )
    const blindPeerRocksWriteBatches = getMetricValue(metrics, 'blind_peer_rocks_write_batches')
    t.ok(
      blindPeerRocksWriteBatches > 0,
      `blind_peer_rocks_write_batches ${blindPeerRocksWriteBatches}`
    )
  }
})

test('push notification metrics include client pool stats when configured', async (t) => {
  const { blindPeer } = await setup(t, { blindPeerOpts: { pushGatewayKeys: ['a'.repeat(64)] } })
  blindPeer.registerMetrics(promClient)
  t.teardown(() => {
    promClient.register.clear()
  })

  const metrics = await promClient.register.metrics()
  t.ok(metrics.includes('blind_peer_push_notifications_active 1'))
  t.ok(metrics.includes('blind_peer_push_notifications_make_request_attempted 0'))
  t.ok(metrics.includes('blind_peer_push_notifications_make_request_failed'))
  t.ok(metrics.includes('blind_peer_push_notifications_make_request_succeed 0'))
  t.ok(metrics.includes('blind_peer_push_notifications_try_attempted'))
  t.ok(metrics.includes('blind_peer_push_notifications_try_failed'))
  t.ok(metrics.includes('blind_peer_push_notifications_try_succeeded'))
})

test('Prometheus metrics include client labels when metricsOpts is set', async (t) => {
  const { bootstrap, blindPeer } = await setup(t, {
    blindPeerOpts: {
      metricsOpts: { allowedClientNames: ['app1', 'app2'], maxUniqueClientVersions: 2 }
    }
  })
  blindPeer.registerMetrics(promClient)
  t.teardown(() => {
    promClient.register.clear()
  })

  {
    const metrics = await promClient.register.metrics()
    t.ok(
      metrics.includes('blind_peer_add_cores_rx{client_name="other",client_version="other"} 0'),
      'labeled metrics are seeded with 0 before any client is seen'
    )
  }

  const handshakes = [
    { clientName: 'app1', clientVersion: '3.2.1' },
    { clientName: 'app1', clientVersion: '3.2.7' }, // same minor as the first
    { clientName: 'app1', clientVersion: '3.3.0' },
    { clientName: 'app1', clientVersion: '3.4.0' }, // over the version cap
    { clientName: 'app1', clientVersion: 'abc' }, // invalid semver
    { clientName: 'app1' }, // null version
    { clientName: 'app2', clientVersion: '1.0.0' }, // app2 has its own version set
    { clientName: 'app2', clientVersion: '1.1.0' },
    { clientName: 'app2', clientVersion: '1.2.0' }, // over the version cap
    { clientName: 'nope', clientVersion: '1.0.0' }, // not an allowed name
    { blindPeeringVersion: '3.0.0' }, // null name and version
    {} // no metadata
  ]

  for (const handshake of handshakes) {
    const { core, swarm, store } = await setupCoreHolder(t, bootstrap)
    const muxer = await setupMuxer(t, swarm, store, blindPeer.publicKey, { handshake })
    await muxer.requestAddCores({ cores: [core] })
  }

  const metrics = await promClient.register.metrics()

  t.ok(
    metrics.includes('blind_peer_add_cores_rx{client_name="app1",client_version="3.2"} 2'),
    'minor versions are merged'
  )
  t.ok(
    metrics.includes('blind_peer_add_cores_rx{client_name="app1",client_version="3.3"} 1'),
    'second unique version'
  )
  t.ok(
    metrics.includes('blind_peer_add_cores_rx{client_name="app1",client_version="other"} 3'),
    'versions over the cap, invalid and null versions are other'
  )
  t.ok(
    metrics.includes('blind_peer_add_cores_rx{client_name="app2",client_version="1.0"} 1'),
    'app2 not capped by app1'
  )
  t.ok(
    metrics.includes('blind_peer_add_cores_rx{client_name="app2",client_version="1.1"} 1'),
    'app2 second unique version'
  )
  t.ok(
    metrics.includes('blind_peer_add_cores_rx{client_name="app2",client_version="other"} 1'),
    'app2 version cap'
  )
  t.ok(
    metrics.includes('blind_peer_add_cores_rx{client_name="other",client_version="other"} 3'),
    'unknown, null and missing client names are other'
  )
  t.ok(
    metrics.includes('blind_peer_core_activations{client_name="app1",client_version="3.2"} 2'),
    'blind_peer_core_activations is labeled'
  )
  t.absent(metrics.includes('\nblind_peer_add_cores_rx '), 'no unlabeled add-cores series')
})

test('TopKWindow tracks the top-k keys across a rolling window', async (t) => {
  const topK = new TopKWindow(2, 50, 2)
  await topK.ready()
  t.teardown(async () => {
    await topK.close()
  })

  topK.hit('a')
  topK.hit('a')
  topK.hit('b')
  await once(topK, 'rotated')

  topK.hit('c')
  topK.hit('c')
  topK.hit('c')
  topK.hit('d')
  await once(topK, 'rotated')

  t.alike(topK.topK, [
    { key: 'c', count: 3 },
    { key: 'a', count: 2 }
  ])
  t.is(topK.topKSum(), 5, 'sums the cached top-k counts')

  await once(topK, 'rotated')

  t.alike(topK.topK, [
    { key: 'c', count: 3 },
    { key: 'd', count: 1 }
  ])
  t.is(topK.topKSum(), 4, 'drops counts from the oldest bucket after rotation')

  await once(topK, 'rotated')

  t.alike(topK.topK, [])
  t.is(topK.topKSum(), 0, 'expires the full rolling window')
})

test('TopKWindow emits spike events during rotation only for entries that stay in top-k', async (t) => {
  const topK = new TopKWindow(1, 50, 2, 4)
  await topK.ready()
  t.teardown(async () => {
    await topK.close()
  })

  const spikes = []
  topK.on('spike', (key, count) => {
    spikes.push({ key, count })
  })

  topK.hit('a')
  topK.hit('a')
  topK.hit('a')
  topK.hit('a')
  topK.hit('a')
  topK.hit('a')

  topK.hit('b')
  topK.hit('b')
  topK.hit('b')
  topK.hit('b')
  topK.hit('b')

  topK.hit('c')
  topK.hit('c')
  topK.hit('c')
  topK.hit('c')

  t.alike(spikes, [], 'does not emit until rotation recalculates the rankings')

  await once(topK, 'rotated')

  t.alike(
    spikes,
    [
      { key: 'a', count: 6 },
      { key: 'b', count: 5 }
    ],
    'emits only the top-k threshold crossings and skips lower-ranked entries'
  )
})

test('Prometheus top-k metrics reflect add-cores traffic', async (t) => {
  const topK = { bucketCount: 100, bucketTime: 100, k: 5 }
  const { bootstrap, blindPeer } = await setup(t, { blindPeerOpts: { topK } })
  blindPeer.registerMetrics(promClient)
  t.teardown(() => {
    promClient.register.clear()
  })

  // we create 6 peers, with the 1st one send 1 request, 2nd one send 2 request ...
  const nrPeers = 6
  // with that the sum of top 5 request will be sum of 1+2+3+4+5+6 or (6*5)/2
  const totalRequests = (nrPeers * (nrPeers + 1)) / 2
  // with that the sum of top 5 request will be sum of 2+3+4+5+6 or totalRequest - 1
  const top5Requests = totalRequests - 1

  const muxers = []
  for (let i = 0; i < nrPeers; i++) {
    const { swarm, store } = await setupPeer(t, bootstrap)
    const core = store.get({ name: `top-k-core-${i}` })
    await core.ready()

    const muxer = await setupMuxer(t, swarm, store, blindPeer.publicKey)
    muxers.push({ muxer, core })
  }

  // wait for both of the top-k to rotated before schedule addCores,
  // to prevent them from scheduled into different rotate cycle
  await Promise.all([
    once(blindPeer.topKByPeer, 'rotated'),
    once(blindPeer.topKByReferrer, 'rotated'),
    once(blindPeer.topKByIp, 'rotated')
  ])

  const requests = []
  for (let i = 0; i < nrPeers; i++) {
    for (let j = 0; j <= i; j++) {
      const { muxer, core } = muxers[i]
      requests.push(
        muxer.requestAddCores({
          referrer: core.key,
          priority: 0,
          announce: false,
          cores: [{ key: core.key, length: core.length }]
        })
      )
    }
  }
  await Promise.all(requests)
  await Promise.all([
    once(blindPeer.topKByPeer, 'rotated'),
    once(blindPeer.topKByReferrer, 'rotated'),
    once(blindPeer.topKByIp, 'rotated')
  ])

  const metrics = await promClient.register.metrics()
  const getMetricValue = (name) => {
    return parseInt(metrics.split(`\n${name} `)[1].split('\n')[0])
  }

  t.is(getMetricValue('blind_peer_add_cores_rx'), totalRequests, 'tracked add-cores requests')
  t.is(blindPeer.topKByIp.spikeThreshold, null, 'remote IP top-k does not emit spike alerts')
  t.is(
    getMetricValue('blind_peer_add_cores_top5_by_remote_key'),
    top5Requests,
    'top-5 remote peers'
  )
  t.is(getMetricValue('blind_peer_add_cores_top5_by_referrer'), top5Requests, 'top-5 referrers')
  // since we're doing simple testing where all requests come from one IP, this is just a sanity check
  t.is(getMetricValue('blind_peer_add_cores_top5_by_remote_ip'), totalRequests, 'top-5 remote IPs')
})

test('trusted peers can query top-k over admin RPC', async (t) => {
  const adminKeyPair = crypto.keyPair()

  const { bootstrap, blindPeer, store, core, muxer } = await setup(t, {
    blindPeerOpts: {
      topK: {
        bucketCount: 200,
        bucketTime: 50,
        k: 5
      },
      trustedPubKeys: [adminKeyPair.publicKey]
    }
  })

  const referrer = store.get({ name: 'referrer' })
  await referrer.ready()
  await referrer.append('referrer block')

  await muxer.requestAddCores({ referrer: referrer.key, cores: [core] })
  await Promise.all([
    once(blindPeer.topKByPeer, 'rotated'),
    once(blindPeer.topKByReferrer, 'rotated'),
    once(blindPeer.topKByIp, 'rotated')
  ])

  const adminClient = await setupAdminClient(t, {
    bootstrap,
    serverPublicKey: blindPeer.publicKey,
    keyPair: adminKeyPair
  })
  const response = await adminClient.request('query-top-k', null, AdminQueryTopKEncoding)

  t.alike(response.peerPublicKey, blindPeer.topKByPeer.topK)
  t.alike(response.referrer, blindPeer.topKByReferrer.topK)
  t.alike(response.ip, blindPeer.topKByIp.topK)
})

test('untrusted peers cannot query top-k over admin RPC', async (t) => {
  const nonAdminKeyPair = crypto.keyPair()

  const { bootstrap, blindPeer } = await setup(t, {
    blindPeerOpts: { trustedPubKeys: [IdEnc.decode('a'.repeat(64))] }
  })

  const adminClient = await setupAdminClient(t, {
    bootstrap,
    serverPublicKey: blindPeer.publicKey,
    keyPair: nonAdminKeyPair
  })

  try {
    await adminClient.request('query-top-k', null, AdminQueryTopKEncoding)
    t.fail('expected query-top-k to reject an untrusted peer')
  } catch (e) {
    t.is(
      e.cause.message,
      'Only trusted peers can query top-k',
      'query-top-k rejects untrusted admin RPC requests'
    )
  }
})

test('wakeup metrics', async (t) => {
  const wakeup = new Wakeup()
  t.teardown(() => wakeup.destroy())

  const { blindPeer, store, core, muxer } = await setup(t, { muxerOpts: { wakeup } })
  blindPeer.registerMetrics(promClient)
  t.teardown(() => {
    promClient.register.clear()
  })

  await muxer.requestAddCores({ cores: [core] })
  t.is(blindPeer.stats.wakeups, 0, 'no wakeup without referrer')

  const core2 = store.get({ name: 'core2' })
  await core2.append('block')

  wakeup.session(core2.key)
  await assertUntilIs(t, () => blindPeer.stats.wakeups, 1, 'direct wakeup')

  await muxer.requestAddCores({ referrer: core2.key, cores: [core2] })

  const metrics = await promClient.register.metrics()
  t.is(blindPeer.stats.wakeups, 2, 'referrer triggered add-cores wakeup')
  t.ok(
    metrics.includes('blind_peer_wakeups{source="direct",result="unknown_topic"} 1'),
    '1 direct wakeup for unknown topic'
  )
  t.ok(
    metrics.includes('blind_peer_wakeups{source="onaddcores",result="added_inactive"} 1'),
    '1 addCores wakeup added'
  )
})

test('bytes received metrics are tracked by core priority', async (t) => {
  const { blindPeer, store, muxer } = await setup(t)
  blindPeer.registerMetrics(promClient)
  t.teardown(() => {
    promClient.register.clear()
  })

  const core0 = store.get({ name: 'prio-0-core' })
  await core0.append(['a', 'bb', 'ccc'])
  const core1 = store.get({ name: 'prio-1-core' })
  await core1.append(['dddd', 'eeeee'])

  await muxer.requestAddCores({ priority: 0, cores: [core0] })
  await muxer.requestAddCores({ priority: 1, cores: [core1] })
  await waitForCoresDownloaded(blindPeer, [core0, core1])

  const metrics = await promClient.register.metrics()
  t.ok(
    metrics.includes(`blind_peer_bytes_received{priority="0"} ${core0.byteLength}`),
    'priority 0 bytes'
  )
  t.ok(
    metrics.includes(`blind_peer_bytes_received{priority="1"} ${core1.byteLength}`),
    'priority 1 bytes'
  )
  t.ok(metrics.includes('blind_peer_bytes_received{priority="2"} 0'), 'no priority 2 bytes')
  t.ok(metrics.includes('blind_peer_bytes_received{priority="unknown"} 0'), 'no unknown bytes')

  const { bytesReceived } = blindPeer.stats
  t.alike(
    bytesReceived,
    { prio0: core0.byteLength, prio1: core1.byteLength, prio2: 0, unknown: 0 },
    'stats object matches'
  )

  const totalReceived = bytesReceived.prio0 + bytesReceived.prio1
  await assertUntilIs(
    t,
    () => blindPeer.digest.bytesAllocated,
    totalReceived,
    'total bytes received equals bytes allocated'
  )
})

test('bytes transmitted metrics are tracked by core priority', async (t) => {
  const { bootstrap, blindPeer, store, muxer } = await setup(t)
  blindPeer.registerMetrics(promClient)
  t.teardown(() => {
    promClient.register.clear()
  })

  const core = store.get({ name: 'prio-1-core' })
  await core.append(['dddd', 'eeeee', 'ffffff'])
  await muxer.requestAddCores({ priority: 1, cores: [core] })
  await waitForCoresDownloaded(blindPeer, [core])

  const { swarm: readerSwarm, store: readerStore } = await setupPeer(t, bootstrap)
  const readerCore = readerStore.get({ key: core.key })
  await readerCore.ready()
  readerSwarm.joinPeer(blindPeer.publicKey, { dht: readerSwarm.dht })
  await readerCore.download({ start: 0, end: core.length }).done()

  const metrics = await promClient.register.metrics()
  t.ok(
    metrics.includes(`blind_peer_bytes_transmitted{priority="1"} ${core.byteLength}`),
    'priority 1 bytes transmitted to the reader'
  )
  t.alike(
    blindPeer.stats.bytesTransmitted,
    { prio0: 0, prio1: core.byteLength, prio2: 0, unknown: 0 },
    'stats object matches'
  )
})
