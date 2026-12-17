'use strict'
const fs = require('node:fs')
const mc = require(process.env.MINECRAFT_PROTOCOL_MODULE || 'minecraft-protocol')
const dataPath = require.resolve('minecraft-data', {
  paths: [require.resolve(process.env.MINECRAFT_PROTOCOL_MODULE || 'minecraft-protocol')]
})
const data = require(dataPath)('1.21.11')
const config = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'))
let returnedToQueue = false

function utf (value) {
  const bytes = Buffer.from(value)
  const size = Buffer.alloc(2)
  size.writeUInt16BE(bytes.length)
  return Buffer.concat([size, bytes])
}

for (const name of ['queue', 'fiesta']) {
  const server = mc.createServer({
    host: '127.0.0.1',
    port: config[name],
    version: '1.21.11',
    'online-mode': false,
    'max-players': name === 'fiesta' ? config.backendMax : 100,
    hideErrors: true,
    beforePing: (response, client, answerToPing) => {
      if (name === 'fiesta') response.players.online = Number(fs.readFileSync(config.count, 'utf8'))
      const delay = name === 'fiesta' ? config.pingDelayMs : 0
      const answer = () => {
        answerToPing(null, response)
        if (name === 'fiesta') fs.writeFileSync(config.seenCount, String(response.players.online))
      }
      if (delay) setTimeout(answer, delay)
      else answer()
    }
  })
  server.on('playerJoin', client => {
    console.log('BACKEND_JOIN', name)
    client.write('login', {
      ...data.loginPacket, enforceSecureChat: false, entityId: client.id,
      isHardcore: false, gameMode: 0, previousGameMode: 1, hashedSeed: [0, 0],
      maxPlayers: server.maxPlayers, viewDistance: 10, reducedDebugInfo: false,
      enableRespawnScreen: true, isDebug: false, isFlat: true
    })
    client.write('position', { x: name === 'queue' ? 1 : 2, y: 100, z: 0, yaw: 0, pitch: 0, flags: 0 })
    if (name === 'fiesta' && config.reportHealth) {
      const report = () => client.write('custom_payload', {
        channel: 'ajqueue:toproxy',
        data: Buffer.concat([utf('health'), utf(`mspt=${config.healthMspt};tps=${config.healthTps}`)])
      })
      const first = setTimeout(report, 700)
      const repeat = setInterval(report, 2000)
      client.on('end', () => { clearTimeout(first); clearInterval(repeat) })
    }
    if (name === 'fiesta' && !config.reconnect && !returnedToQueue) {
      const watch = setInterval(() => {
        if (!fs.existsSync(config.returnToQueue)) return
        clearInterval(watch)
        returnedToQueue = true
        client.write('custom_payload', {
          channel: 'bungeecord:main',
          data: Buffer.concat([utf('Connect'), utf('queue')])
        })
      }, 100)
      client.on('end', () => clearInterval(watch))
    }
  })
  server.on('error', error => console.error('MOCK_ERROR', error.message))
  server.on('listening', () => console.log('MOCK_READY', name))
}
