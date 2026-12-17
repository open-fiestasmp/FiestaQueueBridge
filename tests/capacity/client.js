'use strict'
const fs = require('node:fs')
const mc = require(process.env.MINECRAFT_PROTOCOL_MODULE || 'minecraft-protocol')
let queueVisits = 0
let gameVisits = 0
const returnSignal = process.argv[3]

function connect () {
  const client = mc.createClient({
    host: '127.0.0.1', port: Number(process.argv[2]), username: 'CapacityTest',
    auth: 'offline', version: '1.21.11', hideErrors: true, disableChatSigning: true
  })
  let reconnect = false
  const watch = setInterval(() => {
    if (!returnSignal || !fs.existsSync(returnSignal) || client.state !== 'play') return
    fs.unlinkSync(returnSignal)
    reconnect = true
    client.end('reconnect test')
  }, 100)
  client.on('position', packet => {
    if (packet.x === 1) console.log('CLIENT_QUEUE', ++queueVisits)
    if (packet.x === 2) console.log('CLIENT_GAME', ++gameVisits)
  })
  client.on('end', () => {
    clearInterval(watch)
    if (reconnect) setTimeout(connect, 1000)
    else console.log('CLIENT_END')
  })
  client.on('error', error => {
    console.error('CLIENT_ERROR', error.message)
    process.exitCode = 1
  })
}

connect()
setTimeout(() => process.exit(1), 150000).unref()
