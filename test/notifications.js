const test = require('brittle')
const { once } = require('events')
const b4a = require('b4a')
const crypto = require('hypercore-crypto')
const blindPush = require('blind-push')
const { performance } = require('perf_hooks')

const { setup, setupPushGateway, getTestnet, setupPeer, setupMuxer, sleep } = require('./helpers')

test('client can ask a blind-peer to create and forward a push notification', async (t) => {
  const { blindPeer, sentMessages, core, muxer } = await setupNotifications(t)
  await core.setUserData('referrer', core.key)

  const upgrade = { start: 0, length: 1 }

  await muxer.requestAddCores({ cores: [core] })
  const [, response] = await Promise.all([
    once(blindPeer, 'notification-sent'),
    muxer.requestSendNotification({
      block: { key: core.key, index: core.length - 1, upgrade },
      destination: { key: core.key, discoveryKey: crypto.discoveryKey(core.key) },
      extra: b4a.from('extra')
    })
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
})

test('sendNotification does not leak core sessions', async (t) => {
  const { blindPeer, core, muxer } = await setupNotifications(t)

  await muxer.requestAddCores({ cores: [core] })

  const probe = blindPeer.store.get({ key: core.key })
  await probe.ready()
  const sessionsBefore = probe.sessions.length

  await Promise.all([
    once(blindPeer, 'notification-sent'),
    muxer.requestSendNotification(notificationRequest(core))
  ])

  t.is(probe.sessions.length, sessionsBefore, 'core session count is unchanged')
  await probe.close()
})

test('sets up core replication on notification if not present and the core is outdated', async (t) => {
  const {
    bootstrap,
    blindPeer,
    sentMessages,
    swarm,
    core,
    muxer: initMuxer
  } = await setupNotifications(t)

  // needs both sides to have a passive corestore, otherwise this side will
  // set up hypercore replication for the core always
  const { swarm: swarm2, store: store2 } = await setupPeer(t, bootstrap, { active: false })
  const coreCopy = store2.get(core.key)
  await coreCopy.ready()
  swarm2.joinPeer(swarm.keyPair.publicKey)
  coreCopy.download({ start: 0, end: -1 })

  await initMuxer.requestAddCores({ cores: [core] })
  await Promise.all([once(initMuxer.stream, 'close'), initMuxer.stream.destroy()])

  await Promise.all([core.append('another block'), once(coreCopy, 'append')])

  const muxer = await setupMuxer(t, swarm2, store2, blindPeer.publicKey)

  blindPeer.on('notification-error', (e) => {
    console.error(e)
    t.fail('notification should work')
  })

  await coreCopy.get(2) // ensure synced
  t.is(coreCopy.length, core.length, 'sanity check')

  await Promise.all([
    once(blindPeer, 'notification-sent'),
    muxer.requestSendNotification(notificationRequest(coreCopy))
  ])

  t.is(sentMessages.length, 1, 'gateway received one forwarded push')
})

test('push notification timeout when getting block does not close the connection and emits a delayed error snapshot', async (t) => {
  const {
    bootstrap,
    blindPeer,
    core,
    muxer: initMuxer
  } = await setupNotifications(t, {
    blindPeerOpts: {
      notificationTimeout: 1000,
      notificationErrorSnapshotDelay: 100
    }
  })

  await initMuxer.requestAddCores({ cores: [core] })
  await Promise.all([once(initMuxer.stream, 'close'), initMuxer.stream.destroy()])

  // We'll add the core of a different peer, so the blind peer can't get the block
  const { swarm, store } = await setupPeer(t, bootstrap)

  blindPeer.swarm.on('connection', (conn) => {
    conn.on('error', (err) => {
      t.fail('connection should not error')
      console.error(err)
    })
  })

  await core.append('Block2')

  const muxer = await setupMuxer(t, swarm, store, blindPeer.publicKey)
  const snapshotPromise = once(blindPeer, 'notification-error-snapshot')
  await t.exception(
    () => muxer.requestSendNotification(notificationRequest(core)),
    'No peers available'
  )

  const [snapshot] = await snapshotPromise
  t.ok(snapshot.coreInfoBefore, 'captured core info before notification')
  t.ok(snapshot.coreInfoOnError, 'captured core info when notification failed')
  t.ok(snapshot.coreInfoAfterDelay, 'captured core info after snapshot delay')

  // some time for swarm error to trigger if any
  await sleep(500)

  t.pass('notification error emitted, but conn did not close')
})

test('notification racing an in-flight add-cores waits for the core instead of erroring', async (t) => {
  const { blindPeer, sentMessages, core, muxer } = await setupNotifications(t, {
    blindPeerOpts: {
      retryRecordLookupTimeout: 500
    }
  })

  await core.setUserData('referrer', core.key)

  blindPeer.on('notification-error', (e) => {
    console.error(e)
    t.fail('notification errored')
  })

  const request = {
    block: { key: core.key, index: core.length - 1 },
    destination: {
      key: core.key,
      discoveryKey: crypto.discoveryKey(core.key)
    }
  }

  muxer.addCores({
    cores: [{ key: core.key, length: core.length }]
  })
  await Promise.all([once(blindPeer, 'notification-sent'), muxer.sendNotification(request)])

  t.is(sentMessages.length, 1, 'notification forwarded after the core landed')
})

test('notification for an unknown core errors', async (t) => {
  const { blindPeer, sentMessages, core, muxer } = await setupNotifications(t, {
    blindPeerOpts: {
      retryRecordLookupTimeout: 500
    }
  })

  const request = {
    block: { key: core.key, index: core.length - 1 },
    destination: {
      key: core.key,
      discoveryKey: crypto.discoveryKey(core.key)
    }
  }

  const start = performance.now()
  await Promise.all([once(blindPeer, 'notification-error'), muxer.sendNotification(request)])

  // timeouts can fire up to 0.99ms early, for the test case setting it to 490
  t.ok(performance.now() - start >= 490, 'waited the retry timeout before erroring')
  t.is(sentMessages.length, 0, 'nothing forwarded for an unknown core')
})

test('notification errors when no push service available, but does not crash the connection', async (t) => {
  const tError = t.test('notification error')
  tError.plan(1)

  const { blindPeer, store, core, muxer } = await setup(t, {
    blindPeerOpts: {
      pushGatewayKeys: ['a'.repeat(64)],
      pushGatewayPoolOpts: { rpcTimeout: 100 }
    }
  })

  await Promise.all([
    once(blindPeer, 'add-cores-done'),
    muxer.addCores({
      cores: [{ key: core.key, length: core.length }]
    })
  ])

  const request = {
    block: { key: core.key, index: core.length - 1 },
    destination: {
      key: core.key,
      discoveryKey: crypto.discoveryKey(core.key)
    }
  }

  blindPeer.on('notification-error', (e) => {
    tError.is(e.code, 'TOO_MANY_RETRIES')
  })
  muxer.sendNotification(request)

  await tError

  const core2 = store.get({ name: 'core2' })
  await core2.append('block')

  await Promise.all([
    once(blindPeer, 'add-cores-done'),
    muxer.addCores({
      cores: [{ key: core2.key, length: core2.length }]
    })
  ])

  t.pass('muxer did not close (can still send requests')
})

test('push notification retries with another gateway when firebase rate limit is exceeded', async (t) => {
  const { bootstrap } = await getTestnet(t)

  let sendCalls = 0
  const send = () => {
    // the first attempt hits the firebase rate limit
    if (sendCalls++ === 0) throw firebaseError('messaging/message-rate-exceeded')
  }

  const gw1 = await setupPushGateway(t, bootstrap, { send })
  const gw2 = await setupPushGateway(t, bootstrap, { send })
  const { blindPeer, core, muxer } = await setup(t, {
    bootstrap,
    blindPeerOpts: {
      pushGatewayKeys: [gw1.gateway.publicKey, gw2.gateway.publicKey]
    }
  })

  await muxer.requestAddCores({ cores: [{ key: core.key, length: core.length }] })

  const initKey = blindPeer.gatewayPool.chosenKey

  await muxer.requestSendNotification(notificationRequest(core))

  t.is(sendCalls, 2, 'push service called twice')
  t.is(gw1.sentMessages.length + gw2.sentMessages.length, 1, 'one push forwarded')
  t.not(b4a.equals(blindPeer.gatewayPool.chosenKey, initKey), 'switched to the other gateway')
  t.is(blindPeer.stats.notificationsSent, 1)
  t.is(blindPeer.stats.notificationErrors, 0)
})

test('push notification does not retry on non-retryable firebase errors', async (t) => {
  const { bootstrap } = await getTestnet(t)

  let sendCalls = 0
  const send = () => {
    sendCalls++
    throw firebaseError('messaging/invalid-argument')
  }

  const gw1 = await setupPushGateway(t, bootstrap, { send })
  const gw2 = await setupPushGateway(t, bootstrap, { send })
  const { blindPeer, core, muxer } = await setup(t, {
    bootstrap,
    blindPeerOpts: {
      pushGatewayKeys: [gw1.gateway.publicKey, gw2.gateway.publicKey]
    }
  })

  await muxer.requestAddCores({ cores: [{ key: core.key, length: core.length }] })

  const initKey = blindPeer.gatewayPool.chosenKey
  const notificationError = once(blindPeer, 'notification-error')

  await t.exception(() => muxer.requestSendNotification(notificationRequest(core)))

  const [err] = await notificationError
  t.is(err.code, 'REQUEST_ERROR')
  t.is(err.cause.code, 'messaging/invalid-argument', 'firebase error code forwarded')
  t.is(sendCalls, 1, 'push service called once')
  t.alike(blindPeer.gatewayPool.chosenKey, initKey, 'did not switch gateway')
})

// A blind peer connected to a push gateway
async function setupNotifications(t, { blindPeerOpts = {} } = {}) {
  const { bootstrap } = await getTestnet(t)
  const { gateway, sentMessages } = await setupPushGateway(t, bootstrap)
  const res = await setup(t, {
    bootstrap,
    blindPeerOpts: { pushGatewayKeys: [gateway.publicKey], ...blindPeerOpts }
  })
  return { ...res, sentMessages }
}

function notificationRequest(core) {
  return {
    block: { key: core.key, index: core.length - 1 },
    destination: { key: core.key, discoveryKey: crypto.discoveryKey(core.key) }
  }
}

function firebaseError(code) {
  // mimics FirebaseMessagingError from firebase-admin
  const err = new Error('firebase error')
  err.code = code
  return err
}
