import { Boom } from '@hapi/boom'
import { jest } from '@jest/globals'
import { randomBytes } from 'crypto'
import { EventEmitter } from 'events'
import P from 'pino'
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
		this.emit('sent', data)
	}
}

let lastWs: FakeWebSocketClient | null = null

await jest.unstable_mockModule('../../Socket/Client/websocket', () => ({
	WebSocketClient: jest.fn().mockImplementation(() => {
		lastWs = new FakeWebSocketClient()
		return lastWs
	})
}))

const { DEF_CALLBACK_PREFIX, DEFAULT_CONNECTION_CONFIG, NOISE_WA_HEADER } = await import('../../Defaults')
const { DisconnectReason } = await import('../../Types')
const { initAuthCreds } = await import('../../Utils/auth-utils')
const { aesDecryptGCM, aesEncryptCTR, Curve, derivePairingCodeKey, hkdf } = await import('../../Utils/crypto')
const { decodeBinaryNode, getBinaryNodeChild, getBinaryNodeChildBuffer } = await import('../../WABinary')
const { default: makeWASocket } = await import('../../Socket')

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

function decodeSentFrame(rawFrame: Uint8Array): Promise<BinaryNode> {
	const buf = Buffer.from(rawFrame)
	const offset = buf.subarray(0, NOISE_WA_HEADER.length).equals(NOISE_WA_HEADER) ? NOISE_WA_HEADER.length : 0
	const byteLength = buf.readUIntBE(offset, 3)
	return decodeBinaryNode(buf.subarray(offset + 3, offset + 3 + byteLength))
}

function deliverStanza(ws: EventEmitter, frame: BinaryNode) {
	const l0 = frame.tag
	const l1 = frame.attrs || {}
	const l2 = Array.isArray(frame.content) ? frame.content[0]?.tag : ''

	for (const key of Object.keys(l1)) {
		ws.emit(`${DEF_CALLBACK_PREFIX}${l0},${key}:${l1[key]},${l2}`, frame)
		ws.emit(`${DEF_CALLBACK_PREFIX}${l0},${key}:${l1[key]}`, frame)
		ws.emit(`${DEF_CALLBACK_PREFIX}${l0},${key}`, frame)
	}

	ws.emit(`${DEF_CALLBACK_PREFIX}${l0},,${l2}`, frame)
	ws.emit(`${DEF_CALLBACK_PREFIX}${l0}`, frame)
}

async function wrapPrimaryEphemeralPub(pairingCode: string, primaryEphemeralPub: Uint8Array): Promise<Buffer> {
	const salt = randomBytes(32)
	const iv = randomBytes(16)
	const key = await derivePairingCodeKey(pairingCode, salt)
	const ciphered = aesEncryptCTR(primaryEphemeralPub, key, iv)
	return Buffer.concat([salt, iv, ciphered])
}

async function bootPairedHelloSocket(pairingCode = '1234ABCD', pairingRef = 'active-ref-1') {
	const state = makeInMemoryAuthState()
	const sock = makeWASocket({
		...DEFAULT_CONNECTION_CONFIG,
		logger,
		auth: state
	})
	const ws = lastWs!

	ws.onSendHook = (rawFrame, client) => {
		void decodeSentFrame(rawFrame).then(decoded => {
			if (decoded.tag === 'iq') {
				const reg = getBinaryNodeChild(decoded, 'link_code_companion_reg')
				if (reg?.attrs.stage === 'companion_hello') {
					const msgId = decoded.attrs.id!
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
										content: Buffer.from(pairingRef)
									}
								]
							}
						]
					} satisfies BinaryNode)
				}
			}
		})
	}

	await sock.requestPairingCode('447700900123', pairingCode)
	ws.sentFrames = []
	ws.onSendHook = undefined

	return { sock, state, ws }
}

async function waitForAckFrame(ws: FakeWebSocketClient, expectedAckId: string): Promise<BinaryNode[]> {
	const hasMatchingAck = async () => {
		const decoded = await Promise.all(ws.sentFrames.map(decodeSentFrame))
		return decoded.some(n => n.tag === 'ack' && n.attrs.id === expectedAckId) ? decoded : null
	}

	const immediate = await hasMatchingAck()
	if (immediate) {
		await new Promise(resolve => setImmediate(resolve))
		return Promise.all(ws.sentFrames.map(decodeSentFrame))
	}

	return new Promise<BinaryNode[]>(resolve => {
		const onSent = () => {
			void hasMatchingAck().then(decoded => {
				if (decoded) {
					ws.off('sent', onSent)
					// Let processNodeWithBuffer's .catch(reportUnexpectedError) settle on next tick
					setImmediate(() => {
						void Promise.all(ws.sentFrames.map(decodeSentFrame)).then(resolve)
					})
				}
			})
		}
		ws.on('sent', onSent)
	})
}

describe('messages-recv link_code_companion_reg Stage 2/3 guards & dynamic onUnexpectedError', () => {
	afterEach(() => {
		jest.restoreAllMocks()
		jest.useRealTimers()
		lastWs = null
	})

	it('(a) ignores notifications where stage !== "primary_hello" (including empty missing_keys_abort) without sending companion_finish while keeping CB:notification,type:link_code_companion_reg active', async () => {
		const { sock, state, ws } = await bootPairedHelloSocket()
		const unexpectedErrors: Array<{ err: Error; msg: string }> = []
		sock.onUnexpectedError = (err, msg) => unexpectedErrors.push({ err, msg })

		const inspectorSeen: BinaryNode[] = []
		ws.on('CB:notification,type:link_code_companion_reg', (node: BinaryNode) => {
			inspectorSeen.push(node)
		})

		// 1. Server empty abort stanza (missing_keys_abort)
		deliverStanza(ws, {
			tag: 'notification',
			attrs: {
				from: '447700900123@s.whatsapp.net',
				id: 'notif-abort-1',
				type: 'link_code_companion_reg'
			}
		})
		const sentAfterAbort = await waitForAckFrame(ws, 'notif-abort-1')

		// 2. Non-primary_hello stage
		deliverStanza(ws, {
			tag: 'notification',
			attrs: {
				from: '447700900123@s.whatsapp.net',
				id: 'notif-other-stage-2',
				type: 'link_code_companion_reg'
			},
			content: [
				{
					tag: 'link_code_companion_reg',
					attrs: { stage: 'primary_abort' },
					content: []
				}
			]
		})
		const allSent = await waitForAckFrame(ws, 'notif-other-stage-2')

		expect(inspectorSeen).toHaveLength(2)
		expect(unexpectedErrors).toEqual([])
		expect(state.creds.registered).toBe(false)
		expect(sentAfterAbort.filter(n => n.tag === 'iq')).toHaveLength(0)
		expect(allSent.filter(n => n.tag === 'iq')).toHaveLength(0)
		expect(allSent.filter(n => n.tag === 'ack')).toHaveLength(2)

		await sock.end(new Error('done'))
	})

	it('(b) rejects stale/mismatched link_code_pairing_ref without sending companion_finish or burning the latch', async () => {
		const { sock, state, ws } = await bootPairedHelloSocket('1234ABCD', 'expected-ref-1')
		const unexpectedErrors: Array<{ err: Error; msg: string }> = []
		sock.onUnexpectedError = (err, msg) => unexpectedErrors.push({ err, msg })

		const primaryIdentity = Curve.generateKeyPair()
		const primaryEphemeral = Curve.generateKeyPair()
		const wrappedPub = await wrapPrimaryEphemeralPub('1234ABCD', primaryEphemeral.public)

		deliverStanza(ws, {
			tag: 'notification',
			attrs: {
				from: '447700900123@s.whatsapp.net',
				id: 'notif-stale-ref',
				type: 'link_code_companion_reg'
			},
			content: [
				{
					tag: 'link_code_companion_reg',
					attrs: { stage: 'primary_hello' },
					content: [
						{ tag: 'link_code_pairing_ref', attrs: {}, content: Buffer.from('stale-ref-0') },
						{ tag: 'primary_identity_pub', attrs: {}, content: Buffer.from(primaryIdentity.public) },
						{ tag: 'link_code_pairing_wrapped_primary_ephemeral_pub', attrs: {}, content: wrappedPub }
					]
				}
			]
		})

		const sentAfterStale = await waitForAckFrame(ws, 'notif-stale-ref')
		expect(sentAfterStale.filter(n => n.tag === 'iq')).toHaveLength(0)
		expect(unexpectedErrors).toEqual([])
		expect(state.creds.registered).toBe(false)

		await sock.end(new Error('done'))
	})

	it('(c) rejects truncated (<80B wrapped ephemeral / <32B identity / 0B empty) payloads, missing pairingCode, and all-zero Curve25519 shared secrets', async () => {
		const { sock, state, ws } = await bootPairedHelloSocket('1234ABCD', 'ref-len-check')
		const unexpectedErrors: Array<{ err: Error; msg: string }> = []
		sock.onUnexpectedError = (err, msg) => unexpectedErrors.push({ err, msg })

		const validIdentity = Curve.generateKeyPair()
		const validEphemeral = Curve.generateKeyPair()
		const validWrapped = await wrapPrimaryEphemeralPub('1234ABCD', validEphemeral.public)

		// 1. Truncated <32B primary_identity_pub (16 bytes)
		deliverStanza(ws, {
			tag: 'notification',
			attrs: { from: '447700900123@s.whatsapp.net', id: 'notif-short-id', type: 'link_code_companion_reg' },
			content: [
				{
					tag: 'link_code_companion_reg',
					attrs: { stage: 'primary_hello' },
					content: [
						{ tag: 'link_code_pairing_ref', attrs: {}, content: Buffer.from('ref-len-check') },
						{ tag: 'primary_identity_pub', attrs: {}, content: Buffer.alloc(16, 1) },
						{ tag: 'link_code_pairing_wrapped_primary_ephemeral_pub', attrs: {}, content: validWrapped }
					]
				}
			]
		})
		await waitForAckFrame(ws, 'notif-short-id')
		expect(unexpectedErrors).toHaveLength(1)
		expect(unexpectedErrors[0]!.err.message).toMatch(/primary_identity_pub.*expected 32 bytes, got 16/)

		// 2. Truncated <80B wrapped ephemeral key (48 bytes)
		deliverStanza(ws, {
			tag: 'notification',
			attrs: { from: '447700900123@s.whatsapp.net', id: 'notif-short-eph', type: 'link_code_companion_reg' },
			content: [
				{
					tag: 'link_code_companion_reg',
					attrs: { stage: 'primary_hello' },
					content: [
						{ tag: 'link_code_pairing_ref', attrs: {}, content: Buffer.from('ref-len-check') },
						{ tag: 'primary_identity_pub', attrs: {}, content: Buffer.from(validIdentity.public) },
						{
							tag: 'link_code_pairing_wrapped_primary_ephemeral_pub',
							attrs: {},
							content: validWrapped.subarray(0, 48)
						}
					]
				}
			]
		})
		await waitForAckFrame(ws, 'notif-short-eph')
		expect(unexpectedErrors).toHaveLength(2)
		expect(unexpectedErrors[1]!.err.message).toMatch(
			/link_code_pairing_wrapped_primary_ephemeral_pub.*expected 80 bytes, got 48/
		)

		// 3. Low-order Curve25519 point returning 32 zero bytes
		jest.spyOn(Curve, 'sharedKey').mockReturnValueOnce(Buffer.alloc(32))
		deliverStanza(ws, {
			tag: 'notification',
			attrs: { from: '447700900123@s.whatsapp.net', id: 'notif-zero-dh', type: 'link_code_companion_reg' },
			content: [
				{
					tag: 'link_code_companion_reg',
					attrs: { stage: 'primary_hello' },
					content: [
						{ tag: 'link_code_pairing_ref', attrs: {}, content: Buffer.from('ref-len-check') },
						{ tag: 'primary_identity_pub', attrs: {}, content: Buffer.from(validIdentity.public) },
						{ tag: 'link_code_pairing_wrapped_primary_ephemeral_pub', attrs: {}, content: validWrapped }
					]
				}
			]
		})
		await waitForAckFrame(ws, 'notif-zero-dh')
		expect(unexpectedErrors).toHaveLength(3)
		expect(unexpectedErrors[2]!.err.message).toMatch(/Invalid Curve25519 shared secret/)

		// 4. Empty pairingCode
		state.creds.pairingCode = ''
		deliverStanza(ws, {
			tag: 'notification',
			attrs: { from: '447700900123@s.whatsapp.net', id: 'notif-no-code', type: 'link_code_companion_reg' },
			content: [
				{
					tag: 'link_code_companion_reg',
					attrs: { stage: 'primary_hello' },
					content: [
						{ tag: 'link_code_pairing_ref', attrs: {}, content: Buffer.from('ref-len-check') },
						{ tag: 'primary_identity_pub', attrs: {}, content: Buffer.from(validIdentity.public) },
						{ tag: 'link_code_pairing_wrapped_primary_ephemeral_pub', attrs: {}, content: validWrapped }
					]
				}
			]
		})
		const allSent = await waitForAckFrame(ws, 'notif-no-code')
		expect(unexpectedErrors).toHaveLength(4)
		expect(unexpectedErrors[3]!.err.message).toMatch(/Missing active pairingCode/)
		expect(allSent.filter(n => n.tag === 'iq')).toHaveLength(0)
		expect(state.creds.registered).toBe(false)

		await sock.end(new Error('done'))
	})

	it('(d) blocks duplicate primary_hello on the same socket via one-shot latch', async () => {
		const { sock, state, ws } = await bootPairedHelloSocket('1234ABCD', 'latch-ref-1')
		const unexpectedErrors: Array<{ err: Error; msg: string }> = []
		sock.onUnexpectedError = (err, msg) => unexpectedErrors.push({ err, msg })

		let companionFinishCount = 0
		ws.onSendHook = (rawFrame, client) => {
			void decodeSentFrame(rawFrame).then(decoded => {
				if (decoded.tag === 'iq') {
					const reg = getBinaryNodeChild(decoded, 'link_code_companion_reg')
					if (reg?.attrs.stage === 'companion_finish') {
						companionFinishCount++
						client.emit(`TAG:${decoded.attrs.id!}`, {
							tag: 'iq',
							attrs: { from: 's.whatsapp.net', type: 'result', id: decoded.attrs.id! }
						} satisfies BinaryNode)
					}
				}
			})
		}

		const primaryIdentity = Curve.generateKeyPair()
		const primaryEphemeral = Curve.generateKeyPair()
		const wrappedPub = await wrapPrimaryEphemeralPub('1234ABCD', primaryEphemeral.public)

		const makeHello = (id: string): BinaryNode => ({
			tag: 'notification',
			attrs: { from: '447700900123@s.whatsapp.net', id, type: 'link_code_companion_reg' },
			content: [
				{
					tag: 'link_code_companion_reg',
					attrs: { stage: 'primary_hello' },
					content: [
						{ tag: 'link_code_pairing_ref', attrs: {}, content: Buffer.from('latch-ref-1') },
						{ tag: 'primary_identity_pub', attrs: {}, content: Buffer.from(primaryIdentity.public) },
						{ tag: 'link_code_pairing_wrapped_primary_ephemeral_pub', attrs: {}, content: wrappedPub }
					]
				}
			]
		})

		deliverStanza(ws, makeHello('notif-hello-1'))
		await waitForAckFrame(ws, 'notif-hello-1')
		expect(companionFinishCount).toBe(1)
		expect(state.creds.registered).toBe(true)

		// Second duplicate primary_hello must NOT emit a second companion_finish IQ
		deliverStanza(ws, makeHello('notif-hello-2'))
		await waitForAckFrame(ws, 'notif-hello-2')
		expect(companionFinishCount).toBe(1)
		expect(unexpectedErrors).toEqual([])

		// Calling requestPairingCode again on the same socket resets the latch for the new pairing ref
		ws.onSendHook = (rawFrame, client) => {
			void decodeSentFrame(rawFrame).then(decoded => {
				if (decoded.tag === 'iq') {
					const reg = getBinaryNodeChild(decoded, 'link_code_companion_reg')
					if (reg?.attrs.stage === 'companion_hello') {
						client.emit(`TAG:${decoded.attrs.id!}`, {
							tag: 'iq',
							attrs: { from: 's.whatsapp.net', type: 'result', id: decoded.attrs.id! },
							content: [
								{
									tag: 'link_code_companion_reg',
									attrs: { stage: 'companion_hello' },
									content: [{ tag: 'link_code_pairing_ref', attrs: {}, content: Buffer.from('latch-ref-2') }]
								}
							]
						} satisfies BinaryNode)
					} else if (reg?.attrs.stage === 'companion_finish') {
						companionFinishCount++
						client.emit(`TAG:${decoded.attrs.id!}`, {
							tag: 'iq',
							attrs: { from: 's.whatsapp.net', type: 'result', id: decoded.attrs.id! }
						} satisfies BinaryNode)
					}
				}
			})
		}
		await sock.requestPairingCode('447700900123', '5678EFGH', false)
		const wrappedPub2 = await wrapPrimaryEphemeralPub('5678EFGH', primaryEphemeral.public)
		deliverStanza(ws, {
			tag: 'notification',
			attrs: { from: '447700900123@s.whatsapp.net', id: 'notif-hello-3', type: 'link_code_companion_reg' },
			content: [
				{
					tag: 'link_code_companion_reg',
					attrs: { stage: 'primary_hello' },
					content: [
						{ tag: 'link_code_pairing_ref', attrs: {}, content: Buffer.from('latch-ref-2') },
						{ tag: 'primary_identity_pub', attrs: {}, content: Buffer.from(primaryIdentity.public) },
						{ tag: 'link_code_pairing_wrapped_primary_ephemeral_pub', attrs: {}, content: wrappedPub2 }
					]
				}
			]
		})
		await waitForAckFrame(ws, 'notif-hello-3')
		expect(companionFinishCount).toBe(2)

		await sock.end(new Error('done'))
	})

	it('(e) times out companion_finish IQ after 15_000ms without setting creds.registered=true and invokes dynamic makeWASocket().onUnexpectedError', async () => {
		jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate'] })
		const { sock, state, ws } = await bootPairedHelloSocket('1234ABCD', 'timeout-ref-1')
		const initialAdvSecret = state.creds.advSecretKey

		// Dynamic override on outermost makeWASocket() instance (mirrors WhatsAppClient.ts:2193)
		const unexpectedErrors: Array<{ err: Error | Boom; msg: string }> = []
		sock.onUnexpectedError = (err, msg) => {
			unexpectedErrors.push({ err, msg })
		}

		const credsUpdates: Array<Record<string, unknown>> = []
		sock.ev.on('creds.update', u => credsUpdates.push({ ...u }))

		let finishIqSent = false
		ws.onSendHook = rawFrame => {
			void decodeSentFrame(rawFrame).then(decoded => {
				if (decoded.tag === 'iq') {
					const reg = getBinaryNodeChild(decoded, 'link_code_companion_reg')
					if (reg?.attrs.stage === 'companion_finish') {
						finishIqSent = true
						// Do NOT reply; advance fake clock by 15_000ms (proving 15s bounded timeout, not 60s default)
						setImmediate(() => {
							void jest.advanceTimersByTimeAsync(15_000)
						})
					}
				}
			})
		}

		const primaryIdentity = Curve.generateKeyPair()
		const primaryEphemeral = Curve.generateKeyPair()
		const wrappedPub = await wrapPrimaryEphemeralPub('1234ABCD', primaryEphemeral.public)

		deliverStanza(ws, {
			tag: 'notification',
			attrs: { from: '447700900123@s.whatsapp.net', id: 'notif-timeout-1', type: 'link_code_companion_reg' },
			content: [
				{
					tag: 'link_code_companion_reg',
					attrs: { stage: 'primary_hello' },
					content: [
						{ tag: 'link_code_pairing_ref', attrs: {}, content: Buffer.from('timeout-ref-1') },
						{ tag: 'primary_identity_pub', attrs: {}, content: Buffer.from(primaryIdentity.public) },
						{ tag: 'link_code_pairing_wrapped_primary_ephemeral_pub', attrs: {}, content: wrappedPub }
					]
				}
			]
		})

		await waitForAckFrame(ws, 'notif-timeout-1')

		expect(finishIqSent).toBe(true)
		expect(state.creds.registered).toBe(false)
		expect(state.creds.advSecretKey).toBe(initialAdvSecret)
		expect(credsUpdates).toHaveLength(0)
		expect(unexpectedErrors).toHaveLength(1)
		expect(unexpectedErrors[0]!.msg).toBe('handling notification')
		expect(unexpectedErrors[0]!.err).toBeInstanceOf(Boom)
		expect((unexpectedErrors[0]!.err as Boom).output.statusCode).toBe(DisconnectReason.timedOut)
		expect((unexpectedErrors[0]!.err as Boom).message).toMatch(/Timed Out|companion_finish IQ timed out/)

		jest.useRealTimers()
		await sock.end(new Error('done'))

		// Also verify explicit undefined return from query(..., 15_000) throws 'companion_finish IQ timed out'
		const { sock: sockUndef, state: stateUndef, ws: wsUndef } = await bootPairedHelloSocket('1234ABCD', 'undef-ref-1')
		const undefErrors: Array<{ err: Error | Boom; msg: string }> = []
		sockUndef.onUnexpectedError = (err, msg) => undefErrors.push({ err, msg })
		// When waitForMessage resolves undefined (e.g. TAG:<id> emitted undefined), !finishRes guard must throw
		wsUndef.onSendHook = (rawFrame, client) => {
			void decodeSentFrame(rawFrame).then(decoded => {
				if (decoded.tag === 'iq') {
					const reg = getBinaryNodeChild(decoded, 'link_code_companion_reg')
					if (reg?.attrs.stage === 'companion_finish') {
						client.emit(`TAG:${decoded.attrs.id!}`, undefined)
					}
				}
			})
		}
		deliverStanza(wsUndef, {
			tag: 'notification',
			attrs: { from: '447700900123@s.whatsapp.net', id: 'notif-undef-1', type: 'link_code_companion_reg' },
			content: [
				{
					tag: 'link_code_companion_reg',
					attrs: { stage: 'primary_hello' },
					content: [
						{ tag: 'link_code_pairing_ref', attrs: {}, content: Buffer.from('undef-ref-1') },
						{ tag: 'primary_identity_pub', attrs: {}, content: Buffer.from(primaryIdentity.public) },
						{ tag: 'link_code_pairing_wrapped_primary_ephemeral_pub', attrs: {}, content: wrappedPub }
					]
				}
			]
		})
		await waitForAckFrame(wsUndef, 'notif-undef-1')
		expect(stateUndef.creds.registered).toBe(false)
		expect(undefErrors).toHaveLength(1)
		expect((undefErrors[0]!.err as Boom).message).toBe('companion_finish IQ timed out')
		expect((undefErrors[0]!.err as Boom).output.statusCode).toBe(DisconnectReason.timedOut)
		await sockUndef.end(new Error('done'))
	})

	it('(f) valid primary_hello sends decryptable companion_finish IQ (15_000ms timeout) and emits creds.update({ registered: true }) only after IQ result', async () => {
		const { sock, state, ws } = await bootPairedHelloSocket('1234ABCD', 'valid-ref-1')
		const unexpectedErrors: Array<{ err: Error; msg: string }> = []
		sock.onUnexpectedError = (err, msg) => unexpectedErrors.push({ err, msg })

		const credsUpdates: Array<Record<string, unknown>> = []
		sock.ev.on('creds.update', u => credsUpdates.push({ ...u }))

		let registeredBeforeFinishReply: boolean | null = null
		let credsUpdatesBeforeFinishReply = -1
		let sentFinishIq: BinaryNode | null = null

		ws.onSendHook = (rawFrame, client) => {
			void decodeSentFrame(rawFrame).then(decoded => {
				if (decoded.tag === 'iq') {
					const reg = getBinaryNodeChild(decoded, 'link_code_companion_reg')
					if (reg?.attrs.stage === 'companion_finish') {
						sentFinishIq = decoded
						registeredBeforeFinishReply = state.creds.registered
						credsUpdatesBeforeFinishReply = credsUpdates.length
						client.emit(`TAG:${decoded.attrs.id!}`, {
							tag: 'iq',
							attrs: { from: 's.whatsapp.net', type: 'result', id: decoded.attrs.id! }
						} satisfies BinaryNode)
					}
				}
			})
		}

		const primaryIdentity = Curve.generateKeyPair()
		const primaryEphemeral = Curve.generateKeyPair()
		const wrappedPub = await wrapPrimaryEphemeralPub('1234ABCD', primaryEphemeral.public)

		deliverStanza(ws, {
			tag: 'notification',
			attrs: { from: '447700900123@s.whatsapp.net', id: 'notif-valid-1', type: 'link_code_companion_reg' },
			content: [
				{
					tag: 'link_code_companion_reg',
					attrs: { stage: 'primary_hello' },
					content: [
						{ tag: 'link_code_pairing_ref', attrs: {}, content: Buffer.from('valid-ref-1') },
						{ tag: 'primary_identity_pub', attrs: {}, content: Buffer.from(primaryIdentity.public) },
						{ tag: 'link_code_pairing_wrapped_primary_ephemeral_pub', attrs: {}, content: wrappedPub }
					]
				}
			]
		})

		await waitForAckFrame(ws, 'notif-valid-1')

		expect(unexpectedErrors).toEqual([])
		expect(registeredBeforeFinishReply).toBe(false)
		expect(credsUpdatesBeforeFinishReply).toBe(0)
		expect(state.creds.registered).toBe(true)
		expect(credsUpdates).toHaveLength(1)
		expect(credsUpdates[0]!.registered).toBe(true)

		// Verify Stage 3 companion_finish wire payload & phone-side AES-256-GCM decryption + adv_secret HKDF parity
		expect(sentFinishIq).not.toBeNull()
		const finishReg = getBinaryNodeChild(sentFinishIq!, 'link_code_companion_reg')
		expect(finishReg?.attrs).toEqual({
			jid: '447700900123@s.whatsapp.net',
			stage: 'companion_finish'
		})
		expect(Buffer.from(getBinaryNodeChildBuffer(finishReg, 'link_code_pairing_ref')!)).toEqual(
			Buffer.from('valid-ref-1')
		)
		expect(Buffer.from(getBinaryNodeChildBuffer(finishReg, 'companion_identity_public')!)).toEqual(
			Buffer.from(state.creds.signedIdentityKey.public)
		)

		const wrappedBundle = Buffer.from(getBinaryNodeChildBuffer(finishReg, 'link_code_pairing_wrapped_key_bundle')!)
		expect(wrappedBundle.byteLength).toBe(156) // 32B salt + 12B IV + 96B plaintext + 16B GCM tag
		const bundleSalt = wrappedBundle.subarray(0, 32)
		const bundleIv = wrappedBundle.subarray(32, 44)
		const bundleCiphertext = wrappedBundle.subarray(44)

		const phoneSharedKey = Curve.sharedKey(primaryEphemeral.private, state.creds.pairingEphemeralKeyPair.public)
		const phoneBundleKey = hkdf(phoneSharedKey, 32, {
			salt: bundleSalt,
			info: 'link_code_pairing_key_bundle_encryption_key'
		})
		const decryptedBundle = Buffer.from(aesDecryptGCM(bundleCiphertext, phoneBundleKey, bundleIv, Buffer.alloc(0)))
		expect(decryptedBundle.byteLength).toBe(96)
		expect(decryptedBundle.subarray(0, 32)).toEqual(Buffer.from(state.creds.signedIdentityKey.public))
		expect(decryptedBundle.subarray(32, 64)).toEqual(Buffer.from(primaryIdentity.public))
		const randomSecret = decryptedBundle.subarray(64, 96)

		const phoneIdentityShared = Curve.sharedKey(primaryIdentity.private, state.creds.signedIdentityKey.public)
		const expectedAdvSecret = Buffer.from(
			hkdf(Buffer.concat([Buffer.from(phoneSharedKey), Buffer.from(phoneIdentityShared), randomSecret]), 32, {
				info: 'adv_secret'
			})
		).toString('base64')
		expect(state.creds.advSecretKey).toBe(expectedAdvSecret)

		await sock.end(new Error('done'))
	})
})
