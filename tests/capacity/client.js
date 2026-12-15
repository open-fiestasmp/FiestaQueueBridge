'use strict'
const mc = require(process.env.MINECRAFT_PROTOCOL_MODULE || 'minecraft-protocol')
const client = mc.createClient({
  host: '127.0.0.1', port: Number(process.argv[2]), username: 'CapacityTest',
  auth: 'offline', version: '1.21.11', hideErrors: true, disableChatSigning: true
})
client.on('playerJoin', () => console.log('CLIENT_JOIN'))
client.on('error', error => {
  console.error('CLIENT_ERROR', error.message)
  process.exitCode = 1
})
setTimeout(() => client.end('test complete'), 45000).unref()
