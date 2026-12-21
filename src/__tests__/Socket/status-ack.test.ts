import { jest } from '@jest/globals'
import { EventEmitter } from 'events'
import { DEFAULT_CONNECTION_CONFIG, DEF_CALLBACK_PREFIX } from '../../Defaults'
import type { AuthenticationState, WAMessage } from '../../Types'
import type { ILogger } from '../../Utils/logger'
import { type BinaryNode, binaryNodeToString } from '../../WABinary'

class MockWsClient extends EventEmitter {
	isOpen = true
}

let currentWs: MockWsClient
let currentAuthState: {
	creds: { me?: { id: string; lid?: string } }
	keys: {
		get: (_type: string, _ids: string[]) => Promise<Record<string, unknown>>
		set: (_data: Record<string, Record<string, unknown>>) => Promise<void>
	}
}
let currentOnUnexpectedError: ((_err: Error, _msg: string) => void) | undefined

const sendNode = jest.fn<(_node: BinaryNode) => Promise<void>>(async () => undefined)
const upsertMessage = jest.fn<(_msg: WAMessage, _type: 'notify' | 'append') => Promise<void>>(async () => undefined)
const decryptMessage = jest.fn(async () => new Uint8Array())
const evEmit = jest.fn()
const evBuffer = jest.fn()
const evFlush = jest.fn()

jest.unstable_mockModule('../../Socket/messages-send', () => ({
	makeMessagesSocket: jest.fn(() => ({
		authState: currentAuthState,
		sendNode,
		uploadPreKeys: jest.fn(async () => undefined),
		assertSessions: jest.fn(async () => true),
		onUnexpectedError: currentOnUnexpectedError,
		upsertMessage,
		notificationMutex: { mutex: <T>(fn: () => Promise<T>) => fn() },
		messageMutex: { mutex: <T>(fn: () => Promise<T>) => fn() },
		receiptMutex: { mutex: <T>(fn: () => Promise<T>) => fn() },
		devicesMutex: { mutex: <T>(fn: () => Promise<T>) => fn() },
		ws: currentWs,
		ev: {
			on: jest.fn(),
			emit: evEmit,
			buffer: evBuffer,
			flush: evFlush
		},
		registerSocketEndHandler: jest.fn(),
		signalRepository: {
			lidMapping: {
				getLIDForPN: jest.fn(async () => null)
			},
			decryptMessage,
			injectE2ESession: jest.fn(),
			validateSession: jest.fn(async () => ({ exists: false }))
		}
	}))
}))

const { makeMessagesRecvSocket } = await import('../../Socket/messages-recv')

const makeLogger = (): ILogger => ({
	level: 'silent',
	child: jest.fn().mockReturnThis() as unknown as ILogger['child'],
	trace: jest.fn(),
	debug: jest.fn(),
	info: jest.fn(),
	warn: jest.fn(),
	error: jest.fn()
})

/**
 * Replicates the exact `CB:*` event fan-out in `socket.ts:onMessageReceived`
 * so duplicate listener registrations would fire multiple times.
 */
const deliverIncomingFrame = (ws: EventEmitter, frame: BinaryNode): boolean => {
	let anyTriggered = false
	const l0 = frame.tag
	const l1 = frame.attrs || {}
	const l2 = Array.isArray(frame.content) ? frame.content[0]?.tag : ''

	for (const key of Object.keys(l1)) {
		anyTriggered = ws.emit(`${DEF_CALLBACK_PREFIX}${l0},${key}:${l1[key]},${l2}`, frame) || anyTriggered
		anyTriggered = ws.emit(`${DEF_CALLBACK_PREFIX}${l0},${key}:${l1[key]}`, frame) || anyTriggered
		anyTriggered = ws.emit(`${DEF_CALLBACK_PREFIX}${l0},${key}`, frame) || anyTriggered
	}

	anyTriggered = ws.emit(`${DEF_CALLBACK_PREFIX}${l0},,${l2}`, frame) || anyTriggered
	anyTriggered = ws.emit(`${DEF_CALLBACK_PREFIX}${l0}`, frame) || anyTriggered
	return anyTriggered
}

const flushMicrotasks = () => new Promise<void>(resolve => setImmediate(resolve))

describe('CB:status stanza acknowledgement', () => {
	let logger: ILogger
	let onUnexpectedErrorMock: jest.Mock<(_err: Error, _msg: string) => void>

	beforeEach(() => {
		currentWs = new MockWsClient()
		currentAuthState = {
			creds: { me: { id: '15550001111:4@s.whatsapp.net', lid: '111222333444@lid' } },
			keys: {
				get: jest.fn(async () => ({})),
				set: jest.fn(async () => undefined)
			}
		}
		onUnexpectedErrorMock = jest.fn()
		currentOnUnexpectedError = onUnexpectedErrorMock
		logger = makeLogger()

		sendNode.mockReset()
		sendNode.mockResolvedValue(undefined)
		upsertMessage.mockClear()
		decryptMessage.mockClear()
		evEmit.mockClear()
		evBuffer.mockClear()
		evFlush.mockClear()
	})

	it('acks live and offline <status> stanzas once via sendNode without decrypting, buffering, or emitting Story payloads', async () => {
		makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			auth: currentAuthState as unknown as AuthenticationState,
			logger
		})

		expect(currentWs.listenerCount('CB:status')).toBe(1)

		const liveStatus: BinaryNode = {
			tag: 'status',
			attrs: {
				from: 'status@broadcast',
				id: '3AA2BA924B004B26A7C1F12C049A25C8',
				notify: 'StorySender',
				participant: '98765432109876@lid',
				participant_pn: '15559876543@s.whatsapp.net',
				type: 'media'
			},
			content: [
				{
					tag: 'enc',
					attrs: { v: '2', type: 'skmsg' },
					content: new Uint8Array([1, 2, 3, 4])
				}
			]
		}

		const offlineStatus: BinaryNode = {
			tag: 'status',
			attrs: {
				from: 'status@broadcast',
				id: 'A53C8AF17E71577BEBD9DE0E1D98D642',
				notify: 'OfflineSender',
				offline: '12',
				participant: '12345678901234@lid',
				participant_pn: '15551234567@s.whatsapp.net',
				type: 'text'
			},
			content: [
				{
					tag: 'enc',
					attrs: { v: '2', type: 'skmsg' },
					content: new Uint8Array([5, 6, 7, 8])
				}
			]
		}

		expect(deliverIncomingFrame(currentWs, liveStatus)).toBe(true)
		expect(deliverIncomingFrame(currentWs, offlineStatus)).toBe(true)
		await flushMicrotasks()

		expect(sendNode).toHaveBeenCalledTimes(2)
		expect(sendNode).toHaveBeenNthCalledWith(1, {
			tag: 'ack',
			attrs: {
				id: '3AA2BA924B004B26A7C1F12C049A25C8',
				to: 'status@broadcast',
				class: 'status',
				participant: '98765432109876@lid',
				type: 'media'
			}
		})
		expect(sendNode).toHaveBeenNthCalledWith(2, {
			tag: 'ack',
			attrs: {
				id: 'A53C8AF17E71577BEBD9DE0E1D98D642',
				to: 'status@broadcast',
				class: 'status',
				participant: '12345678901234@lid',
				type: 'text'
			}
		})

		expect(binaryNodeToString(sendNode.mock.calls[0]![0])).toBe(
			"<ack id='3AA2BA924B004B26A7C1F12C049A25C8' to='status@broadcast' class='status' participant='98765432109876@lid' type='media'/>"
		)
		expect(binaryNodeToString(sendNode.mock.calls[1]![0])).toBe(
			"<ack id='A53C8AF17E71577BEBD9DE0E1D98D642' to='status@broadcast' class='status' participant='12345678901234@lid' type='text'/>"
		)

		expect(decryptMessage).not.toHaveBeenCalled()
		expect(upsertMessage).not.toHaveBeenCalled()
		expect(evBuffer).not.toHaveBeenCalled()
		expect(evFlush).not.toHaveBeenCalled()
		expect(evEmit).not.toHaveBeenCalled()
		expect(onUnexpectedErrorMock).not.toHaveBeenCalled()
	})

	it('acks <status> stanzas cleanly even when creds.me is unset', async () => {
		currentAuthState.creds = {}
		makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			auth: currentAuthState as unknown as AuthenticationState,
			logger
		})

		const statusWithoutMe: BinaryNode = {
			tag: 'status',
			attrs: {
				from: 'status@broadcast',
				id: 'BEF00112233445566778899AABBCCDDE',
				offline: '1',
				participant: '555666777888@lid',
				type: 'media'
			}
		}

		expect(deliverIncomingFrame(currentWs, statusWithoutMe)).toBe(true)
		await flushMicrotasks()

		expect(sendNode).toHaveBeenCalledTimes(1)
		expect(sendNode).toHaveBeenCalledWith({
			tag: 'ack',
			attrs: {
				id: 'BEF00112233445566778899AABBCCDDE',
				to: 'status@broadcast',
				class: 'status',
				participant: '555666777888@lid',
				type: 'media'
			}
		})
		expect(onUnexpectedErrorMock).not.toHaveBeenCalled()
	})

	it('safely ignores <status> stanzas missing id or from without throwing or sending an ack', async () => {
		makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			auth: currentAuthState as unknown as AuthenticationState,
			logger
		})

		expect(currentWs.listenerCount('CB:status')).toBe(1)

		const malformedNodes: BinaryNode[] = [
			{ tag: 'status', attrs: { from: 'status@broadcast', type: 'media' } },
			{ tag: 'status', attrs: { id: '', from: 'status@broadcast', type: 'media' } },
			{ tag: 'status', attrs: { id: '3AA2BA924B004B26A7C1F12C049A25C8', type: 'media' } },
			{ tag: 'status', attrs: { id: '3AA2BA924B004B26A7C1F12C049A25C8', from: '', type: 'media' } },
			{ tag: 'status', attrs: {} },
			{ tag: 'status', attrs: undefined as unknown as BinaryNode['attrs'] }
		]

		for (const malformed of malformedNodes) {
			expect(() => currentWs.emit('CB:status', malformed)).not.toThrow()
		}

		await flushMicrotasks()

		expect(sendNode).not.toHaveBeenCalled()
		expect(onUnexpectedErrorMock).not.toHaveBeenCalled()
		expect(logger.error).not.toHaveBeenCalled()
	})

	it('routes sendNode rejections to reportUnexpectedError without crashing or unhandled rejection', async () => {
		const wsError = new Error('WebSocket is closed')
		sendNode.mockRejectedValueOnce(wsError)

		makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			auth: currentAuthState as unknown as AuthenticationState,
			logger
		})

		const statusNode: BinaryNode = {
			tag: 'status',
			attrs: {
				from: 'status@broadcast',
				id: 'DEAD0123456789ABCDEF0123456789AB',
				participant: '12345678901234@lid',
				type: 'media'
			}
		}

		expect(() => deliverIncomingFrame(currentWs, statusNode)).not.toThrow()
		await flushMicrotasks()

		expect(sendNode).toHaveBeenCalledTimes(1)
		expect(onUnexpectedErrorMock).toHaveBeenCalledTimes(1)
		expect(onUnexpectedErrorMock).toHaveBeenCalledWith(wsError, 'acking status')

		// Also verify fallback logger.error branch when sock.onUnexpectedError is undefined
		currentOnUnexpectedError = undefined
		currentWs = new MockWsClient()
		const fallbackError = new Error('Socket transport closed')
		sendNode.mockRejectedValueOnce(fallbackError)

		makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			auth: currentAuthState as unknown as AuthenticationState,
			logger
		})

		expect(() => deliverIncomingFrame(currentWs, statusNode)).not.toThrow()
		await flushMicrotasks()

		expect(logger.error).toHaveBeenCalledWith({ err: fallbackError }, "unexpected error in 'acking status'")
	})
})
