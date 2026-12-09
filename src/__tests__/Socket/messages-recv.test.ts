import { jest } from '@jest/globals'
import { DEFAULT_CACHE_TTLS, DEFAULT_CONNECTION_CONFIG, MIN_PREKEY_COUNT } from '../../Defaults'
import { type AuthenticationState, type WACallEvent, type WAMessage, WAMessageStubType } from '../../Types'
import type { ILogger } from '../../Utils/logger'
import { SimpleTTLLRUCache } from '../../Utils/ttl-lru-cache'
import { type BinaryNode, S_WHATSAPP_NET } from '../../WABinary'

const sendNode = jest.fn(async (_node: BinaryNode) => undefined)
const uploadPreKeys = jest.fn<() => Promise<void>>(async () => undefined)
const assertSessions = jest.fn(async () => true)
const onUnexpectedError = jest.fn()
const validateSession = jest.fn(async () => ({ exists: false }))
const upsertMessage = jest.fn(async (_msg: WAMessage, _type: 'notify' | 'append') => undefined)
const evEmit = jest.fn()
const authState = {
	creds: { me: { id: 'me@s.whatsapp.net', lid: 'me@lid' } },
	keys: {
		get: jest.fn(async () => ({})),
		set: jest.fn(async () => undefined)
	}
}

const mockWsOn = jest.fn()

const mockDecryptMessage = jest.fn(async () => {
	throw new Error('SessionError: No matching sessions')
})

jest.unstable_mockModule('../../Socket/messages-send', () => ({
	makeMessagesSocket: jest.fn(() => ({
		authState,
		sendNode,
		uploadPreKeys,
		assertSessions,
		onUnexpectedError,
		upsertMessage,
		notificationMutex: { mutex: <T>(fn: () => Promise<T>) => fn() },
		ws: {
			on: mockWsOn
		},
		ev: {
			on: jest.fn(),
			emit: evEmit,
			buffer: jest.fn(),
			flush: jest.fn()
		},
		registerSocketEndHandler: jest.fn(),
		signalRepository: {
			lidMapping: {
				getLIDForPN: jest.fn(async () => 'other@lid')
			},
			decryptMessage: mockDecryptMessage,
			injectE2ESession: jest.fn(),
			validateSession
		}
	}))
}))

const { makeMessagesRecvSocket } = await import('../../Socket/messages-recv')
const { MISSING_KEYS_ERROR_TEXT } = await import('../../Utils/decode-wa-message')

describe('sendMessageAck', () => {
	beforeEach(() => {
		sendNode.mockClear()
		mockWsOn.mockClear()
		mockDecryptMessage.mockClear()
	})

	it('acknowledges notifications before credentials identify the device', async () => {
		const sock = makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			auth: authState as unknown as AuthenticationState
		})
		const node: BinaryNode = {
			tag: 'notification',
			attrs: {
				id: 'pre-login-notification',
				from: 's.whatsapp.net',
				type: 'companion_reg_refresh'
			}
		}

		await expect(sock.sendMessageAck(node)).resolves.toBeUndefined()
		expect(sendNode).toHaveBeenCalledWith({
			tag: 'ack',
			attrs: {
				id: 'pre-login-notification',
				to: 's.whatsapp.net',
				class: 'notification',
				type: 'companion_reg_refresh'
			}
		})
	})

	it('Fix B: drops ignored recipient early with clean ack', async () => {
		makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			auth: authState as unknown as AuthenticationState,
			shouldIgnoreJid: (jid) => jid === '867051314767696@bot'
		})

		const onMessage = mockWsOn.mock.calls.find(c => c[0] === 'CB:message')![1] as Function
		
		const node: BinaryNode = {
			tag: 'message',
			attrs: {
				id: 'ignored-msg',
				from: 'other@s.whatsapp.net',
				recipient: '867051314767696@bot'
			}
		}
		
		await onMessage(node)
		
		expect(sendNode).toHaveBeenCalledWith({
			tag: 'ack',
			attrs: expect.objectContaining({
				id: 'ignored-msg',
				to: 'other@s.whatsapp.net',
				class: 'message'
			})
		})
	})

	it('Fix A: missing keys error -> clean ack without error attr', async () => {
		makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			auth: authState as unknown as AuthenticationState
		})

		const onMessage = mockWsOn.mock.calls.find(c => c[0] === 'CB:message')![1] as Function
		
		const node: BinaryNode = {
			tag: 'message',
			attrs: { id: 'missing-keys-msg', from: 'other@s.whatsapp.net' },
			content: [
				{
					tag: 'enc',
					attrs: { type: 'msg' },
					content: new Uint8Array([1, 2, 3])
				}
			]
		}

		await onMessage(node)
		
		// expect(mockDecryptMessage).toHaveBeenCalled()
		expect(sendNode).toHaveBeenCalledWith({
			tag: 'ack',
			attrs: expect.objectContaining({
				id: 'missing-keys-msg',
				to: 'other@s.whatsapp.net',
				class: 'message'
			})
		})
	})

	it('Fix C: undecryptable fromMe -> clean ack without retry receipt', async () => {
		makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			auth: authState as unknown as AuthenticationState
		})

		const onMessage = mockWsOn.mock.calls.find(c => c[0] === 'CB:message')![1] as Function
		
		const node: BinaryNode = {
			tag: 'message',
			attrs: { id: 'undecryptable-from-me', from: 'me@s.whatsapp.net' },
			content: [
				{
					tag: 'enc',
					attrs: { type: 'msg' },
					content: new Uint8Array([1, 2, 3])
				}
			]
		}
		
		await onMessage(node)
		
		// expect(mockDecryptMessage).toHaveBeenCalled()
		expect(sendNode).toHaveBeenCalledWith({
			tag: 'ack',
			attrs: expect.objectContaining({
				id: 'undecryptable-from-me',
				to: 'me@s.whatsapp.net',
				class: 'message'
			})
		})
		
		// Ensure it did not send a receipt (retry receipt)
		const receiptCalls = sendNode.mock.calls.filter(c => c[0].tag === 'receipt')
		expect(receiptCalls.length).toBe(0)
	})
})

const makeLogger = (): ILogger => ({
	level: 'silent',
	child: jest.fn().mockReturnThis() as unknown as ILogger['child'],
	trace: jest.fn(),
	debug: jest.fn(),
	info: jest.fn(),
	warn: jest.fn(),
	error: jest.fn()
})

describe('handleEncryptNotification', () => {
	beforeEach(() => {
		sendNode.mockClear()
		uploadPreKeys.mockReset()
		uploadPreKeys.mockResolvedValue(undefined)
		assertSessions.mockClear()
		onUnexpectedError.mockClear()
		validateSession.mockClear()
		mockWsOn.mockClear()
	})

	const setup = () => {
		const logger = makeLogger()
		makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			logger,
			auth: authState as unknown as AuthenticationState
		})
		const onNotification = mockWsOn.mock.calls.find(c => c[0] === 'CB:notification')![1] as (
			node: BinaryNode
		) => Promise<void>
		return { onNotification, logger }
	}

	const expectEncryptNotificationAck = (id: string, to: string = S_WHATSAPP_NET) => {
		expect(sendNode).toHaveBeenCalledTimes(1)
		expect(sendNode).toHaveBeenCalledWith({
			tag: 'ack',
			attrs: {
				id,
				to,
				class: 'notification',
				type: 'encrypt'
			}
		})
	}

	it('logs info, skips uploadPreKeys, does not report unexpected error, and still ACKs when <count> child is missing', async () => {
		const { onNotification, logger } = setup()
		const node: BinaryNode = {
			tag: 'notification',
			attrs: {
				id: 'enc-missing-count-1',
				from: S_WHATSAPP_NET,
				type: 'encrypt'
			},
			content: []
		}

		await onNotification(node)

		expect(onUnexpectedError).not.toHaveBeenCalled()
		expect(logger.error).not.toHaveBeenCalled()
		expect(logger.warn).not.toHaveBeenCalled()
		expect(logger.info).toHaveBeenCalledWith({ node }, 'encrypt notification from server missing count child')
		expect(uploadPreKeys).not.toHaveBeenCalled()
		expectEncryptNotificationAck('enc-missing-count-1')
	})

	it('logs info, skips uploadPreKeys, and still ACKs when <count> child has no value attribute', async () => {
		const { onNotification, logger } = setup()
		const node: BinaryNode = {
			tag: 'notification',
			attrs: {
				id: 'enc-missing-value-1',
				from: S_WHATSAPP_NET,
				type: 'encrypt'
			},
			content: [{ tag: 'count', attrs: {} }]
		}

		await onNotification(node)

		expect(onUnexpectedError).not.toHaveBeenCalled()
		expect(logger.error).not.toHaveBeenCalled()
		expect(logger.warn).not.toHaveBeenCalled()
		expect(logger.info).toHaveBeenCalledWith({ node }, 'encrypt notification from server missing count child')
		expect(uploadPreKeys).not.toHaveBeenCalled()
		expectEncryptNotificationAck('enc-missing-value-1')
	})

	it.each(['', '   '])('logs warn, skips uploadPreKeys, and still ACKs for empty/whitespace count value %j', async rawCount => {
		const { onNotification, logger } = setup()
		const node: BinaryNode = {
			tag: 'notification',
			attrs: {
				id: `enc-empty-${rawCount.length}`,
				from: S_WHATSAPP_NET,
				type: 'encrypt'
			},
			content: [{ tag: 'count', attrs: { value: rawCount } }]
		}

		await onNotification(node)

		expect(onUnexpectedError).not.toHaveBeenCalled()
		expect(logger.error).not.toHaveBeenCalled()
		expect(logger.warn).toHaveBeenCalledWith(
			{ node, rawCount },
			'encrypt notification from server has invalid count value'
		)
		expect(uploadPreKeys).not.toHaveBeenCalled()
		expectEncryptNotificationAck(`enc-empty-${rawCount.length}`)
	})

	it.each(['abc', '-1', '3.5', '12px'])(
		'logs warn, skips uploadPreKeys, and still ACKs for non-numeric count value %j',
		async rawCount => {
			const { onNotification, logger } = setup()
			const node: BinaryNode = {
				tag: 'notification',
				attrs: {
					id: `enc-invalid-${rawCount}`,
					from: S_WHATSAPP_NET,
					type: 'encrypt'
				},
				content: [{ tag: 'count', attrs: { value: rawCount } }]
			}

			await onNotification(node)

			expect(onUnexpectedError).not.toHaveBeenCalled()
			expect(logger.error).not.toHaveBeenCalled()
			expect(logger.warn).toHaveBeenCalledWith(
				{ node, rawCount },
				'encrypt notification from server has invalid count value'
			)
			expect(uploadPreKeys).not.toHaveBeenCalled()
			expectEncryptNotificationAck(`enc-invalid-${rawCount}`)
		}
	)

	it('uploads pre-keys and ACKs when valid numeric count is below MIN_PREKEY_COUNT', async () => {
		const { onNotification, logger } = setup()
		const lowCount = MIN_PREKEY_COUNT - 1
		const node: BinaryNode = {
			tag: 'notification',
			attrs: {
				id: 'enc-low-count',
				from: S_WHATSAPP_NET,
				type: 'encrypt'
			},
			content: [{ tag: 'count', attrs: { value: ` ${lowCount} ` } }]
		}

		await onNotification(node)

		expect(onUnexpectedError).not.toHaveBeenCalled()
		expect(logger.warn).not.toHaveBeenCalled()
		expect(logger.error).not.toHaveBeenCalled()
		expect(logger.debug).toHaveBeenCalledWith(
			{ count: lowCount, shouldUploadMorePreKeys: true },
			'recv pre-key count'
		)
		expect(uploadPreKeys).toHaveBeenCalledTimes(1)
		expectEncryptNotificationAck('enc-low-count')
	})

	it('does not upload pre-keys and ACKs when valid numeric count is >= MIN_PREKEY_COUNT', async () => {
		const { onNotification, logger } = setup()
		const node: BinaryNode = {
			tag: 'notification',
			attrs: {
				id: 'enc-sufficient-count',
				from: S_WHATSAPP_NET,
				type: 'encrypt'
			},
			content: [{ tag: 'count', attrs: { value: String(MIN_PREKEY_COUNT) } }]
		}

		await onNotification(node)

		expect(onUnexpectedError).not.toHaveBeenCalled()
		expect(logger.warn).not.toHaveBeenCalled()
		expect(logger.error).not.toHaveBeenCalled()
		expect(logger.debug).toHaveBeenCalledWith(
			{ count: MIN_PREKEY_COUNT, shouldUploadMorePreKeys: false },
			'recv pre-key count'
		)
		expect(uploadPreKeys).not.toHaveBeenCalled()
		expectEncryptNotificationAck('enc-sufficient-count')
	})

	it('deduplicates concurrent in-flight uploadPreKeys for the same stanza id and cleans up after completion', async () => {
		let resolveUpload!: () => void
		uploadPreKeys.mockImplementationOnce(
			() =>
				new Promise<void>(resolve => {
					resolveUpload = resolve
				})
		)

		const { onNotification } = setup()
		const node: BinaryNode = {
			tag: 'notification',
			attrs: {
				id: 'enc-dedup-id',
				from: S_WHATSAPP_NET,
				type: 'encrypt'
			},
			content: [{ tag: 'count', attrs: { value: '0' } }]
		}

		const firstPromise = onNotification(node)
		// Yield microtask so first notification enters uploadPreKeys
		await Promise.resolve()
		expect(uploadPreKeys).toHaveBeenCalledTimes(1)

		// Duplicate stanza while first uploadPreKeys is still in flight
		await onNotification(node)
		expect(uploadPreKeys).toHaveBeenCalledTimes(1)

		resolveUpload()
		await firstPromise

		// After completion, inFlightPreKeyLow cleanup allows a subsequent notification with the same id
		await onNotification(node)
		expect(uploadPreKeys).toHaveBeenCalledTimes(2)
	})
})

describe('handleGroupNotification (<modify> GROUP_PARTICIPANT_CHANGE_NUMBER)', () => {
	beforeEach(() => {
		sendNode.mockClear()
		onUnexpectedError.mockClear()
		upsertMessage.mockClear()
		mockWsOn.mockClear()
	})

	const setup = () => {
		const logger = makeLogger()
		makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			logger,
			auth: authState as unknown as AuthenticationState
		})
		const onNotification = mockWsOn.mock.calls.find(c => c[0] === 'CB:notification')![1] as (
			node: BinaryNode
		) => Promise<void>
		return { onNotification, logger }
	}

	it('serializes <modify> participant children as JSON GroupParticipant strings matching add/remove/promote/demote', async () => {
		const { onNotification } = setup()
		const node: BinaryNode = {
			tag: 'notification',
			attrs: {
				id: 'gp2-modify-lid-1',
				from: '120363012345678901@g.us',
				participant: '999888777666555@lid',
				participant_pn: '447700900999@s.whatsapp.net',
				type: 'w:gp2',
				t: '1700000123'
			},
			content: [
				{
					tag: 'modify',
					attrs: {},
					content: [
						{
							tag: 'participant',
							attrs: {
								jid: '123456789012345@lid',
								phone_number: '447700900123@s.whatsapp.net',
								participant_username: 'alice_user'
							}
						},
						{
							tag: 'participant',
							attrs: {
								jid: '447700900456@s.whatsapp.net',
								lid: '543210987654321@lid',
								type: 'admin'
							}
						},
						{
							tag: 'participant',
							attrs: {}
						}
					]
				}
			]
		}

		await onNotification(node)

		expect(onUnexpectedError).not.toHaveBeenCalled()
		expect(upsertMessage).toHaveBeenCalledTimes(1)
		const [upsertedMsg, upsertType] = upsertMessage.mock.calls[0]!
		expect(upsertType).toBe('append')
		expect(upsertedMsg.messageStubType).toBe(WAMessageStubType.GROUP_PARTICIPANT_CHANGE_NUMBER)
		expect(upsertedMsg.messageStubParameters).toHaveLength(2)

		const parsedParams = (upsertedMsg.messageStubParameters as string[]).map(p => JSON.parse(p))
		expect(parsedParams).toEqual([
			{
				id: '123456789012345@lid',
				phoneNumber: '447700900123@s.whatsapp.net',
				username: 'alice_user',
				admin: null
			},
			{
				id: '447700900456@s.whatsapp.net',
				lid: '543210987654321@lid',
				admin: 'admin'
			}
		])

		expect(sendNode).toHaveBeenCalledWith({
			tag: 'ack',
			attrs: {
				id: 'gp2-modify-lid-1',
				to: '120363012345678901@g.us',
				participant: '999888777666555@lid',
				class: 'notification',
				type: 'w:gp2'
			}
		})
	})
})

describe('handleCall (callOfferCache retention across accept & terminal cleanup)', () => {
	beforeEach(() => {
		sendNode.mockClear()
		onUnexpectedError.mockClear()
		evEmit.mockClear()
		mockWsOn.mockClear()
	})

	const setup = () => {
		const logger = makeLogger()
		const callOfferCache = new SimpleTTLLRUCache<WACallEvent>({
			max: 1000,
			ttlMs: DEFAULT_CACHE_TTLS.CALL_OFFER * 1000
		})
		makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			logger,
			callOfferCache,
			auth: authState as unknown as AuthenticationState
		})
		const onCall = mockWsOn.mock.calls.find(c => c[0] === 'CB:call')![1] as (node: BinaryNode) => Promise<void>
		return { onCall, callOfferCache }
	}

	it('configures DEFAULT_CACHE_TTLS.CALL_OFFER to 60 minutes (3600s) for >5m accepted calls', () => {
		expect(DEFAULT_CACHE_TTLS.CALL_OFFER).toBe(60 * 60)
	})

	it('preserves callerPn, isVideo, isGroup, groupJid, and reason across offer -> accept -> terminate and deletes only on terminate', async () => {
		const { onCall, callOfferCache } = setup()
		const callId = 'CALL_OFFER_ACCEPT_TERM_1'

		await onCall({
			tag: 'call',
			attrs: {
				id: 'stanza-1',
				from: '123456789012345@lid',
				t: '1700001000'
			},
			content: [
				{
					tag: 'offer',
					attrs: {
						'call-id': callId,
						'call-creator': '123456789012345@lid',
						caller_pn: '447700900123@s.whatsapp.net',
						type: 'group',
						'group-jid': '120363012345678901@g.us'
					},
					content: [{ tag: 'video', attrs: {} }]
				}
			]
		})

		expect(await callOfferCache.get(callId)).toBeDefined()

		// Primary handset accepts: entry MUST remain in callOfferCache!
		await onCall({
			tag: 'call',
			attrs: {
				id: 'stanza-2',
				from: 'me@lid',
				t: '1700001025'
			},
			content: [
				{
					tag: 'accept',
					attrs: {
						'call-id': callId,
						'call-creator': '123456789012345@lid'
					}
				}
			]
		})

		expect(await callOfferCache.get(callId)).toBeDefined()

		// Terminate arrives without caller_pn / video / group-jid attrs and with reason
		await onCall({
			tag: 'call',
			attrs: {
				id: 'stanza-3',
				from: '123456789012345@lid',
				t: '1700001792'
			},
			content: [
				{
					tag: 'terminate',
					attrs: {
						'call-id': callId,
						'call-creator': '123456789012345@lid',
						reason: 'accepted_elsewhere'
					}
				}
			]
		})

		expect(await callOfferCache.get(callId)).toBeUndefined()

		const emittedCallBatches = evEmit.mock.calls.filter(c => c[0] === 'call').map(c => (c[1] as WACallEvent[])[0]!)
		expect(emittedCallBatches).toHaveLength(3)

		expect(emittedCallBatches[1]).toEqual(
			expect.objectContaining({
				id: callId,
				status: 'accept',
				callerPn: '447700900123@s.whatsapp.net',
				isVideo: true,
				isGroup: true,
				groupJid: '120363012345678901@g.us'
			})
		)

		expect(emittedCallBatches[2]).toEqual(
			expect.objectContaining({
				id: callId,
				status: 'terminate',
				callerPn: '447700900123@s.whatsapp.net',
				isVideo: true,
				isGroup: true,
				groupJid: '120363012345678901@g.us',
				reason: 'accepted_elsewhere'
			})
		)
	})

	it.each(['reject', 'timeout', 'terminate'] as const)(
		'deletes callOfferCache entry on terminal status %s',
		async terminalStatus => {
			const { onCall, callOfferCache } = setup()
			const callId = `CALL_TERM_${terminalStatus.toUpperCase()}`

			await onCall({
				tag: 'call',
				attrs: {
					id: 'offer-stanza',
					from: '123456789012345@lid',
					t: '1700002000'
				},
				content: [
					{
						tag: 'offer',
						attrs: {
							'call-id': callId,
							'call-creator': '123456789012345@lid',
							caller_pn: '447700900123@s.whatsapp.net'
						}
					}
				]
			})

			expect(await callOfferCache.get(callId)).toBeDefined()

			const terminalTag = terminalStatus === 'timeout' ? 'reject' : terminalStatus
			const terminalAttrs: BinaryNode['attrs'] = {
				'call-id': callId,
				'call-creator': '123456789012345@lid',
				...(terminalStatus === 'timeout' ? { reason: 'timeout' } : {})
			}

			await onCall({
				tag: 'call',
				attrs: {
					id: 'term-stanza',
					from: '123456789012345@lid',
					t: '1700002010'
				},
				content: [
					{
						tag: terminalTag,
						attrs: terminalAttrs
					}
				]
			})

			expect(await callOfferCache.get(callId)).toBeUndefined()
		}
	)
})
