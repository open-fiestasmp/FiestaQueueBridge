'use strict'
const fs = require('node:fs')
const mc = require(process.env.MINECRAFT_PROTOCOL_MODULE || 'minecraft-protocol')
const dataPath = require.resolve('minecraft-data', {
  paths: [require.resolve(process.env.MINECRAFT_PROTOCOL_MODULE || 'minecraft-protocol')]
})
const data = require(dataPath)('1.21.11')
const config = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'))

for (const name of ['queue', 'fiesta']) {
  const server = mc.createServer({
    host: '127.0.0.1',
    port: config[name],
    version: '1.21.11',
    'online-mode': false,
    'max-players': name === 'fiesta' ? config.backendMax : 100,
    hideErrors: true,
    beforePing: response => {
      if (name === 'fiesta') response.players.online = Number(fs.readFileSync(config.count, 'utf8'))
      return response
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
    client.write('position', { x: 0, y: 100, z: 0, yaw: 0, pitch: 0, flags: 0 })
  })
  server.on('error', error => console.error('MOCK_ERROR', error.message))
  server.on('listening', () => console.log('MOCK_READY', name))
}
