import { Boom } from '@hapi/boom'
import { jest } from '@jest/globals'
import { EventEmitter } from 'events'
import P from 'pino'
import { proto } from '../../../WAProto/index.js'
import { type BinaryNode } from '../../WABinary/types'

class FakeWebSocketClient extends EventEmitter {
	isOpen = true
	isClosed = false
	isClosing = false
	sentFrames: Uint8Array[] = []
	onSendHook?: (frame: Uint8Array, ws: FakeWebSocketClient) => void

	async connect() {}

	async close() {
		this.isOpen = false
		this.isClosed = true
	}

	send(data: Uint8Array, cb?: (err?: Error) => void) {
		this.sentFrames.push(data)
		cb?.()
		this.onSendHook?.(data, this)
	}
}

let lastWs: FakeWebSocketClient | null = null

await jest.unstable_mockModule('../../Socket/Client/websocket', () => ({
	WebSocketClient: jest.fn().mockImplementation(() => {
		lastWs = new FakeWebSocketClient()
		return lastWs
	})
}))

await jest.unstable_mockModule('../../Utils/noise-handler', () => ({
	makeNoiseHandler: ({ NOISE_HEADER }: { NOISE_HEADER: Uint8Array }) => {
		let sentIntro = false
		return {
			encodeFrame: (data: Buffer | Uint8Array) => {
				const intro = sentIntro ? Buffer.alloc(0) : Buffer.from(NOISE_HEADER)
				sentIntro = true
				const frame = Buffer.alloc(intro.length + 3 + data.byteLength)
				intro.copy(frame, 0)
				frame.writeUIntBE(data.byteLength, intro.length, 3)
				Buffer.from(data).copy(frame, intro.length + 3)
				return frame
			},
			encrypt: (plaintext: Uint8Array) => plaintext,
			decrypt: (ciphertext: Uint8Array) => ciphertext,
			processHandshake: () => new Uint8Array(32),
			finishInit: async () => {},
			decodeFrame: async () => {}
		}
	}
}))

const { DEFAULT_CONNECTION_CONFIG } = await import('../../Defaults')
const { DisconnectReason } = await import('../../Types')
const { initAuthCreds } = await import('../../Utils/auth-utils')
const { aesEncryptCTR, derivePairingCodeKey } = await import('../../Utils/crypto')
const { decodeBinaryNode, getBinaryNodeChild, getBinaryNodeChildBuffer } = await import('../../WABinary')
const { makeSocket } = await import('../../Socket/socket')

const logger = P({ level: 'silent' })

function makeInMemoryAuthState() {
	return {
		creds: initAuthCreds(),
		keys: {
			get: async () => ({}),
			set: async () => {}
		} as any
	}
}

function findActiveQueryTag(ws: FakeWebSocketClient): string {
	const tagEvent = ws
		.eventNames()
		.map(String)
		.find(name => name.startsWith('TAG:'))
	if (!tagEvent) {
		throw new Error('Expected active TAG:<id> listener from query()')
	}
	return tagEvent.slice('TAG:'.length)
}

describe('makeSocket.requestPairingCode (C-2 query + wire parity + activePairingRef + login guard)', () => {
	afterEach(() => {
		jest.useRealTimers()
		lastWs = null
	})

	it('awaits companion_hello IQ result before mutating creds or emitting creds.update, sends BINARY_8 [0x00] nonce, and captures activePairingRef', async () => {
		const state = makeInMemoryAuthState()
		const sock = makeSocket({
			...DEFAULT_CONNECTION_CONFIG,
			logger,
			auth: state
		})
		const ws = lastWs!
		const credsUpdates: unknown[] = []
		sock.ev.on('creds.update', u => credsUpdates.push({ ...u }))

		expect(sock.getActivePairingRef()).toBeUndefined()

		let credsBeforeReply: {
			pairingCode?: string
			me?: unknown
			activeRef?: Buffer
			updatesCount: number
		} | null = null
		let sentStanza: BinaryNode | null = null
		let sentRawPayload: Buffer | null = null

		ws.onSendHook = (rawFrame, client) => {
			// Before Noise finishInit, encodeFrame prepends 4-byte NOISE_WA_HEADER + 3-byte big-endian length
			const payload = Buffer.from(rawFrame.slice(7))
			sentRawPayload = payload
			void decodeBinaryNode(payload).then(decoded => {
				sentStanza = decoded
				const msgId = findActiveQueryTag(client)
				credsBeforeReply = {
					pairingCode: state.creds.pairingCode,
					me: state.creds.me,
					activeRef: sock.getActivePairingRef(),
					updatesCount: credsUpdates.length
				}
				client.emit(`TAG:${msgId}`, {
					tag: 'iq',
					attrs: {
						from: 's.whatsapp.net',
						type: 'result',
						id: msgId
					},
					content: [
						{
							tag: 'link_code_companion_reg',
							attrs: { stage: 'companion_hello' },
							content: [
								{
									tag: 'link_code_pairing_ref',
									attrs: {},
									content: Buffer.from('server-ref')
								}
							]
						}
					]
				} satisfies BinaryNode)
			})
		}

		const customCode = '1234ABCD'
		const returned = await sock.requestPairingCode('447700900123', customCode)

		expect(returned).toBe(customCode)
		// Crucial C-2 invariant: nothing mutated BEFORE WhatsApp responded with type=result
		expect(credsBeforeReply).toEqual({
			pairingCode: undefined,
			me: undefined,
			activeRef: undefined,
			updatesCount: 0
		})
		// Committed AFTER query() succeeded
		expect(state.creds.pairingCode).toBe(customCode)
		expect(state.creds.me).toEqual({
			id: '447700900123@s.whatsapp.net',
			name: '~'
		})
		expect(sock.getActivePairingRef()).toEqual(Buffer.from('server-ref'))
		expect(credsUpdates.length).toBe(1)

		// Verify wire stanza + wrapped ephemeral key + BINARY_8 [0x00] nonce
		expect(sentStanza).not.toBeNull()
		const regNode = getBinaryNodeChild(sentStanza!, 'link_code_companion_reg')
		expect(regNode?.attrs.jid).toBe('447700900123@s.whatsapp.net')
		expect(regNode?.attrs.stage).toBe('companion_hello')
		expect(regNode?.attrs.should_show_push_notification).toBe('true')

		const nonceNode = getBinaryNodeChild(regNode, 'link_code_pairing_nonce')
		expect(nonceNode?.content).toBeInstanceOf(Uint8Array)
		expect(Buffer.from(getBinaryNodeChildBuffer(regNode, 'link_code_pairing_nonce')!)).toEqual(Buffer.from([0x00]))
		// Confirm raw WABinary wire bytes encode BINARY_8 (0xfc, len 0x01, byte 0x00) after tag 'link_code_pairing_nonce'
		const nonceTagAscii = Buffer.from('link_code_pairing_nonce', 'utf8')
		const tagIdx = sentRawPayload!.indexOf(nonceTagAscii)
		expect(tagIdx).toBeGreaterThan(-1)
		expect(sentRawPayload!.subarray(tagIdx + nonceTagAscii.length, tagIdx + nonceTagAscii.length + 3)).toEqual(
			Buffer.from([0xfc, 0x01, 0x00])
		)

		const wrappedNode = getBinaryNodeChild(regNode, 'link_code_pairing_wrapped_companion_ephemeral_pub')
		const wrapped = Buffer.from(wrappedNode?.content as Uint8Array)
		expect(wrapped.byteLength).toBe(80) // 32 salt + 16 iv + 32 pubkey
		const salt = wrapped.subarray(0, 32)
		const iv = wrapped.subarray(32, 48)
		const ciphered = wrapped.subarray(48, 80)
		const derivedKey = await derivePairingCodeKey(customCode, salt)
		const decryptedPub = aesEncryptCTR(ciphered, derivedKey, iv)
		expect(Buffer.from(decryptedPub)).toEqual(Buffer.from(state.creds.pairingEphemeralKeyPair.public))

		sock.clearActivePairingRef()
		expect(sock.getActivePairingRef()).toBeUndefined()

		await sock.end(new Error('done'))
	})

	it('sends should_show_push_notification="false" when shouldShowPushNotification = false', async () => {
		const state = makeInMemoryAuthState()
		const sock = makeSocket({
			...DEFAULT_CONNECTION_CONFIG,
			logger,
			auth: state
		})
		const ws = lastWs!
		let sentStanza: BinaryNode | null = null

		ws.onSendHook = (rawFrame, client) => {
			const payload = Buffer.from(rawFrame.slice(7))
			void decodeBinaryNode(payload).then(decoded => {
				sentStanza = decoded
				const msgId = findActiveQueryTag(client)
				client.emit(`TAG:${msgId}`, {
					tag: 'iq',
					attrs: { from: 's.whatsapp.net', type: 'result', id: msgId },
					content: [
						{
							tag: 'link_code_companion_reg',
							attrs: { stage: 'companion_hello' },
							content: [
								{
									tag: 'link_code_pairing_ref',
									attrs: {},
									content: Buffer.from('reissue-ref-2')
								}
							]
						}
					]
				} satisfies BinaryNode)
			})
		}

		const code = await sock.requestPairingCode('447700900123', '4567DEFG', false)
		expect(code).toBe('4567DEFG')

		const regNode = getBinaryNodeChild(sentStanza!, 'link_code_companion_reg')
		expect(regNode?.attrs.should_show_push_notification).toBe('false')
		expect(Buffer.from(getBinaryNodeChildBuffer(regNode, 'link_code_pairing_nonce')!)).toEqual(Buffer.from([0x00]))
		expect(sock.getActivePairingRef()).toEqual(Buffer.from('reissue-ref-2'))

		await sock.end(new Error('done'))
	})

	it('throws Boom with err.data === 429 on rate-overlimit IQ error without mutating creds', async () => {
		const state = makeInMemoryAuthState()
		const sock = makeSocket({
			...DEFAULT_CONNECTION_CONFIG,
			logger,
			auth: state
		})
		const ws = lastWs!
		const credsListener = jest.fn()
		sock.ev.on('creds.update', credsListener)

		ws.onSendHook = (_rawFrame, client) => {
			const msgId = findActiveQueryTag(client)
			setImmediate(() => {
				client.emit(`TAG:${msgId}`, {
					tag: 'iq',
					attrs: {
						from: 's.whatsapp.net',
						type: 'error',
						id: msgId
					},
					content: [
						{
							tag: 'error',
							attrs: {
								code: '429',
								text: 'rate-overlimit'
							}
						}
					]
				} satisfies BinaryNode)
			})
		}

		let caught: unknown
		try {
			await sock.requestPairingCode('447700900123', '2345BCDE')
		} catch (err) {
			caught = err
		}

		expect(caught).toBeInstanceOf(Boom)
		expect((caught as Boom).message).toBe('rate-overlimit')
		expect((caught as Boom).data).toBe(429)
		expect(state.creds.pairingCode).toBeUndefined()
		expect(state.creds.me).toBeUndefined()
		expect(sock.getActivePairingRef()).toBeUndefined()
		expect(credsListener).not.toHaveBeenCalled()

		await sock.end(new Error('done'))
	})

	it('throws timedOut Boom after 20s when companion_hello receives no response, without mutating creds', async () => {
		const state = makeInMemoryAuthState()
		jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate'] })

		const sock = makeSocket({
			...DEFAULT_CONNECTION_CONFIG,
			logger,
			auth: state
		})
		const ws = lastWs!
		const credsListener = jest.fn()
		sock.ev.on('creds.update', credsListener)

		ws.onSendHook = () => {
			// Once sendNode fires inside query(iqNode, 20_000), the 20s timer is armed
			setImmediate(() => {
				void jest.advanceTimersByTimeAsync(20_000)
			})
		}

		let caught: unknown
		await sock.requestPairingCode('447700900123', '3456CDEF').catch(err => {
			caught = err
		})

		expect(caught).toBeInstanceOf(Boom)
		expect((caught as Boom).output.statusCode).toBe(DisconnectReason.timedOut)
		expect(state.creds.pairingCode).toBeUndefined()
		expect(state.creds.me).toBeUndefined()
		expect(sock.getActivePairingRef()).toBeUndefined()
		expect(credsListener).not.toHaveBeenCalled()

		jest.useRealTimers()
		await sock.end(new Error('done'))
	})

	it('rejects customPairingCode whose length !== 8 before sending any stanza', async () => {
		const state = makeInMemoryAuthState()
		const sock = makeSocket({
			...DEFAULT_CONNECTION_CONFIG,
			logger,
			auth: state
		})
		const ws = lastWs!

		await expect(sock.requestPairingCode('447700900123', 'SHORT')).rejects.toThrow(
			'Custom pairing code must be exactly 8 chars'
		)
		expect(ws.sentFrames.length).toBe(0)
		expect(state.creds.pairingCode).toBeUndefined()

		await sock.end(new Error('done'))
	})

	it('validateConnection sends registration payload when creds.me is set without creds.account, and login payload only when creds.account is present', async () => {
		const runHandshakeAndDecodePayload = async (state: ReturnType<typeof makeInMemoryAuthState>) => {
			const sock = makeSocket({
				...DEFAULT_CONNECTION_CONFIG,
				logger,
				auth: state
			})
			const ws = lastWs!
			const clientFinishFrame = await new Promise<Uint8Array>(resolve => {
				ws.onSendHook = (frame, client) => {
					if (client.sentFrames.length === 1) {
						setImmediate(() => {
							client.emit('frame', proto.HandshakeMessage.encode({ serverHello: {} }).finish())
						})
					} else if (client.sentFrames.length === 2) {
						resolve(frame)
					}
				}
				ws.emit('open')
			})
			await new Promise(resolve => setImmediate(resolve))
			await sock.end(new Error('done'))

			// Second frame has no 4-byte NOISE_WA_HEADER, only 3-byte big-endian length prefix
			const handshakeMsg = proto.HandshakeMessage.decode(clientFinishFrame.subarray(3))
			return proto.ClientPayload.decode(handshakeMsg.clientFinish!.payload!)
		}

		// Case 1: interrupted companion_hello set creds.me, but pair-success never set creds.account
		const partialState = makeInMemoryAuthState()
		partialState.creds.me = { id: '447700900123@s.whatsapp.net', name: '~' }
		expect(partialState.creds.account).toBeUndefined()

		const regPayload = await runHandshakeAndDecodePayload(partialState)
		expect(regPayload.devicePairingData).toBeTruthy()
		expect(regPayload.passive).toBe(false)

		// Case 2: completed pair-success has BOTH creds.me and creds.account
		const fullState = makeInMemoryAuthState()
		fullState.creds.me = { id: '447700900123:4@s.whatsapp.net', name: 'Tester' }
		fullState.creds.account = {
			details: new Uint8Array([1, 2, 3]),
			accountSignatureKey: new Uint8Array(32),
			accountSignature: new Uint8Array(64),
			deviceSignature: new Uint8Array(64)
		}

		const loginPayload = await runHandshakeAndDecodePayload(fullState)
		expect(Number(loginPayload.username)).toBe(447700900123)
		expect(loginPayload.device).toBe(4)
		expect(loginPayload.passive).toBe(true)
		expect(loginPayload.devicePairingData).toBeFalsy()
	})
})
