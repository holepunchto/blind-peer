const test = require('brittle')
const { once } = require('events')
const Hyperswarm = require('hyperswarm')
const crypto = require('hypercore-crypto')
const { setup, getTestnet, setupRouter } = require('./helpers')

test('add-cores with a referrer calls the router to resolve peers', async (t) => {
  const { bootstrap } = await getTestnet(t)

  const swarmRouter = new Hyperswarm({ bootstrap })
  // in the first run, router needs blind peer keys, and blind peer needs router key,
  // so we need to create swarm and get router key before creating blind peer
  // note that this assumes router key is the same as swarm public key
  const routerKey = swarmRouter.keyPair.publicKey

  const { blindPeer, core, muxer } = await setup(t, { bootstrap, blindPeerOpts: { routerKey } })

  await setupRouter(t, swarmRouter, [blindPeer])
  await swarmRouter.flush()

  const [[res]] = await Promise.all([
    once(blindPeer, 'resolve-peers'),
    muxer.requestAddCores({ referrer: core.key, cores: [core] })
  ])

  t.alike(res.key, core.key, 'resolved the referrer')
  t.alike(res.result.peers[0].key, blindPeer.publicKey, 'correct blind peer key')
})

test('resolve-peers-error emitted when router is unreachable', async (t) => {
  const routerKey = crypto.keyPair().publicKey // random key, not from any router

  const { blindPeer, core, muxer } = await setup(t, {
    blindPeerOpts: {
      routerKey,
      routerPoolOpts: { totalTimeout: 1000, rpcTimeout: 500, retries: 1 }
    }
  })

  const [[res], response] = await Promise.all([
    once(blindPeer, 'resolve-peers-error'),
    muxer.requestAddCores({ referrer: core.key, cores: [core] })
  ])

  t.is(response.cores.length, 1, 'add-cores succeeds regardless')
  t.alike(res.key, core.key, 'referrer is correct')
  t.is(
    res.error.message,
    'TOO_MANY_RETRIES: Too many failed attempts to reach a server',
    'error message is correct'
  )
})
