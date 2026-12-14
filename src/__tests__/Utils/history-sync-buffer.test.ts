import { jest } from '@jest/globals'
import { proto } from '../../../WAProto/index.js'
import { DEFAULT_CONNECTION_CONFIG } from '../../Defaults'
import type {
	AuthenticationState,
	BaileysEventMap,
	ChatUpdate,
	Contact,
	MessageReceiptType,
	MessageUpsertType,
	WAMessage
} from '../../Types'
import { processSyncAction } from '../../Utils/chat-utils'
import {
	type BufferedEventDataWithFlushedHistory,
	makeEventBuffer,
	MAX_BUFFERED_HISTORY_MESSAGES,
	MAX_HISTORY_CACHE_SIZE
} from '../../Utils/event-buffer'
import type { ILogger } from '../../Utils/logger'
import { makeKeyedMutex } from '../../Utils/make-mutex'
import type { BinaryNode } from '../../WABinary'

const ME_ID = '15550001111:15@s.whatsapp.net'
const ME_PRIMARY_JID = '15550001111:0@s.whatsapp.net'
const ME_NORMALIZED_JID = '15550001111@s.whatsapp.net'
const ME_LID = '111111111111111@lid'
const PEER_CHAT_JID = '447700900123@s.whatsapp.net'

const makeLogger = (): ILogger =>
	({
		level: 'silent',
		child: jest.fn(function (this: ILogger) {
			return this
		}),
		trace: jest.fn(),
		debug: jest.fn(),
		info: jest.fn(),
		warn: jest.fn(),
		error: jest.fn(),
		fatal: jest.fn()
	}) as unknown as ILogger

const makeHistoryMessage = (index: number, chatJid = 'chat-0@s.whatsapp.net'): WAMessage => ({
	key: {
		remoteJid: chatJid,
		fromMe: false,
		id: `hist-msg-${index}`
	},
	messageTimestamp: 1700000000 + index,
	message: { conversation: `msg-${index}` }
})

const encodePaddedMessage = (msg: proto.IMessage): Buffer => {
	const encoded = proto.Message.encode(proto.Message.create(msg)).finish()
	return Buffer.concat([Buffer.from(encoded), Buffer.from([1])])
}

let activeMockEv = makeEventBuffer(makeLogger())
const sendNode = jest.fn<(node: BinaryNode) => Promise<undefined>>(async () => undefined)
const sendReceipt = jest.fn<
	(jid: string, participant: string | undefined, ids: string[], type: MessageReceiptType) => Promise<undefined>
>(async () => undefined)
const upsertMessageSpy = jest.fn(async (msg: WAMessage, type: MessageUpsertType) => {
	activeMockEv.emit('messages.upsert', { messages: [msg], type })
})
const mockWsOn = jest.fn()
const mockDecryptMessage =
	jest.fn<(opts: { jid: string; type: string; ciphertext: Uint8Array }) => Promise<Uint8Array>>()

const authState = {
	creds: { me: { id: ME_ID, lid: ME_LID } },
	keys: {
		get: jest.fn(async () => ({})),
		set: jest.fn(async () => undefined),
		transaction: jest.fn(async <T>(work: () => Promise<T>) => work())
	}
}

jest.unstable_mockModule('../../Socket/messages-send', () => ({
	makeMessagesSocket: jest.fn(() => {
		const bufferedUpsert = activeMockEv.createBufferedFunction(async (msg: WAMessage, type: MessageUpsertType) => {
			await upsertMessageSpy(msg, type)
		})
		return {
			authState,
			sendNode,
			sendReceipt,
			upsertMessage: bufferedUpsert,
			messageMutex: makeKeyedMutex(),
			notificationMutex: { mutex: <T>(fn: () => Promise<T>) => fn() },
			receiptMutex: { mutex: <T>(fn: () => Promise<T>) => fn() },
			onUnexpectedError: jest.fn(),
			ws: {
				isOpen: true,
				on: mockWsOn
			},
			ev: activeMockEv,
			registerSocketEndHandler: jest.fn(),
			signalRepository: {
				lidMapping: {
					getLIDForPN: jest.fn(async () => null),
					getPNForLID: jest.fn(async () => null),
					storeLIDPNMappings: jest.fn(async () => undefined)
				},
				decryptMessage: mockDecryptMessage,
				injectE2ESession: jest.fn(),
				migrateSession: jest.fn(async () => undefined)
			}
		}
	})
}))

const { makeMessagesRecvSocket } = await import('../../Socket/messages-recv')

describe('makeEventBuffer mid-buffer history-sync partial flush', () => {
	it('exports MAX_BUFFERED_HISTORY_MESSAGES = 5_000 and emits multiple <=5,000 chunks mid-buffer for 12,000 messages before final flush', () => {
		expect(MAX_BUFFERED_HISTORY_MESSAGES).toBe(5_000)

		const logger = makeLogger()
		const ev = makeEventBuffer(logger)
		const emittedChunks: BaileysEventMap['messaging-history.set'][] = []

		ev.on('messaging-history.set', payload => {
			emittedChunks.push(payload)
		})

		ev.buffer()

		// Buffer 12,000 messages across three 4,000-message batches while isBuffering remains true
		for (let batch = 0; batch < 3; batch++) {
			const start = batch * 4_000
			const messages = Array.from({ length: 4_000 }, (_, idx) => makeHistoryMessage(start + idx))
			ev.emit('messaging-history.set', {
				chats: [{ id: `chat-${batch}@s.whatsapp.net`, lastMessageRecvTimestamp: 1700000100 + batch }],
				contacts: [{ id: `contact-${batch}@s.whatsapp.net`, notify: `User ${batch}` }],
				messages,
				syncType: proto.HistorySync.HistorySyncType.RECENT,
				progress: (batch + 1) * 25,
				isLatest: batch === 0,
				chunkOrder: batch + 1,
				peerDataRequestSessionId: 'session-12k'
			})
		}

		// Without calling ev.flush(), 2 chunks of 5,000 MUST already be emitted mid-buffer
		expect(ev.isBuffering()).toBe(true)
		expect(emittedChunks).toHaveLength(2)
		expect(emittedChunks[0]!.messages).toHaveLength(5_000)
		expect(emittedChunks[1]!.messages).toHaveLength(5_000)
		expect(emittedChunks.every(chunk => chunk.messages.length <= MAX_BUFFERED_HISTORY_MESSAGES)).toBe(true)
		expect(emittedChunks[0]!.syncType).toBe(proto.HistorySync.HistorySyncType.RECENT)
		expect(emittedChunks[1]!.peerDataRequestSessionId).toBe('session-12k')

		// Final flush releases the trailing 2,000 messages
		ev.flush()
		expect(ev.isBuffering()).toBe(false)
		expect(emittedChunks).toHaveLength(3)
		expect(emittedChunks[2]!.messages).toHaveLength(2_000)

		const totalEmittedIds = new Set(emittedChunks.flatMap(chunk => chunk.messages.map(m => m.key.id)))
		expect(totalEmittedIds.size).toBe(12_000)
	})

	it('is re-entrancy safe: resets data.historySets before emitting partial flush and slices single >5,000 payloads cleanly', () => {
		const logger = makeLogger()
		const ev = makeEventBuffer(logger)
		const chunkLengths: number[] = []
		let didTriggerReentrantAppend = false

		ev.on('messaging-history.set', payload => {
			chunkLengths.push(payload.messages.length)
			if (!didTriggerReentrantAppend) {
				didTriggerReentrantAppend = true
				// Re-entrantly emit another message while still inside the partial-flush listener
				ev.emit('messaging-history.set', {
					chats: [],
					contacts: [],
					messages: [makeHistoryMessage(99_999)],
					syncType: proto.HistorySync.HistorySyncType.RECENT
				})
			}
		})

		ev.buffer()
		const twelveThousand = Array.from({ length: 12_000 }, (_, i) => makeHistoryMessage(i))
		ev.emit('messaging-history.set', {
			chats: [],
			contacts: [],
			messages: twelveThousand,
			syncType: proto.HistorySync.HistorySyncType.RECENT
		})

		// Mid-buffer: 2 chunks of <= 5,000 already emitted; remaining 2,001 buffered
		expect(chunkLengths).toEqual([5_000, 5_000])
		ev.flush()
		expect(chunkLengths).toEqual([5_000, 5_000, 2_001])
	})

	it('slices 12,000 history messages into [5_000, 5_000, 2_000] with historyCache dedup/eviction even when ev.isBuffering() === false', () => {
		const logger = makeLogger()
		const ev = makeEventBuffer(logger)
		const emittedChunks: BaileysEventMap['messaging-history.set'][] = []

		ev.on('messaging-history.set', payload => {
			emittedChunks.push(payload)
		})

		expect(ev.isBuffering()).toBe(false)

		const pastParticipants = [
			{
				groupJid: '120363012345678901@g.us',
				pastParticipants: [{ userJid: PEER_CHAT_JID, leaveReason: 1, leaveTs: 1700000100 }]
			}
		]

		ev.emit('messaging-history.set', {
			chats: [{ id: 'unbuffered-chat@s.whatsapp.net', lastMessageRecvTimestamp: 1700000200 }],
			contacts: [{ id: 'unbuffered-contact@s.whatsapp.net', notify: 'Unbuffered User' }],
			pastParticipants,
			messages: Array.from({ length: 12_000 }, (_, i) => makeHistoryMessage(i)),
			syncType: proto.HistorySync.HistorySyncType.INITIAL_BOOTSTRAP,
			progress: 40,
			isLatest: true,
			peerDataRequestSessionId: 'sess-unbuffered'
		})

		expect(ev.isBuffering()).toBe(false)
		expect(emittedChunks.map(c => c.messages.length)).toEqual([5_000, 5_000, 2_000])
		// First slice carries chats/contacts/pastParticipants; continuation slices carry empty collections + preserved metadata
		expect(emittedChunks[0]!.chats).toHaveLength(1)
		expect(emittedChunks[0]!.contacts).toHaveLength(1)
		expect(emittedChunks[0]!.pastParticipants).toEqual(pastParticipants)
		expect(emittedChunks[1]!.chats).toEqual([])
		expect(emittedChunks[1]!.contacts).toEqual([])
		expect(emittedChunks[1]!.pastParticipants).toBeUndefined()
		expect(emittedChunks[2]!.chats).toEqual([])
		expect(emittedChunks[2]!.contacts).toEqual([])
		expect(
			emittedChunks.every(
				c => c.isLatest === true && c.progress === 40 && c.peerDataRequestSessionId === 'sess-unbuffered'
			)
		).toBe(true)
		// historyCache hit 10,002 (> 10,000) before slice #2 and evicted earlier entries
		expect(logger.debug).toHaveBeenCalledWith({ cacheSize: 10_002 }, 'Clearing history cache')

		// Messages 10,000..11,999 remain in historyCache (deduped), while msg 0 was evicted and is accepted again
		ev.emit('messaging-history.set', {
			chats: [],
			contacts: [],
			messages: [makeHistoryMessage(10_500), makeHistoryMessage(0)],
			syncType: proto.HistorySync.HistorySyncType.INITIAL_BOOTSTRAP
		})
		expect(emittedChunks.map(c => c.messages.length)).toEqual([5_000, 5_000, 2_000, 1])
		expect(emittedChunks[3]!.messages[0]!.key.id).toBe('hist-msg-0')
	})

	it('still slices the remaining 12,000 messages into [5_000, 5_000, 2_000] when a listener calls ev.flush() during chunk 1 of a 17,000-message emit', () => {
		const logger = makeLogger()
		const ev = makeEventBuffer(logger)
		const emittedChunks: BaileysEventMap['messaging-history.set'][] = []

		ev.on('messaging-history.set', payload => {
			emittedChunks.push(payload)
			if (emittedChunks.length === 1) {
				// Simulate doAppStateSync / concurrent stanza calling ev.flush() mid-stream!
				ev.flush()
			}
		})

		ev.buffer()
		ev.emit('messaging-history.set', {
			chats: [{ id: 'mid-flush-chat@s.whatsapp.net', lastMessageRecvTimestamp: 1700000300 }],
			contacts: [{ id: 'mid-flush-contact@s.whatsapp.net', notify: 'Mid Flush' }],
			messages: Array.from({ length: 17_000 }, (_, i) => makeHistoryMessage(i)),
			syncType: proto.HistorySync.HistorySyncType.RECENT,
			progress: 75,
			isLatest: false,
			peerDataRequestSessionId: 'sess-17k'
		})

		expect(ev.isBuffering()).toBe(false)
		expect(emittedChunks.map(c => c.messages.length)).toEqual([5_000, 5_000, 5_000, 2_000])
		expect(emittedChunks[0]!.chats).toHaveLength(1)
		expect(emittedChunks[1]!.chats).toEqual([])
		expect(emittedChunks[2]!.chats).toEqual([])
		expect(emittedChunks[3]!.chats).toEqual([])
		expect(emittedChunks.every(c => c.progress === 75 && c.peerDataRequestSessionId === 'sess-17k')).toBe(true)

		const uniqueIds = new Set(emittedChunks.flatMap(c => c.messages.map(m => m.key.id)))
		expect(uniqueIds.size).toBe(17_000)
	})

	it('resolves chats.update conditional closures for already-flushed history chats with 0 leaks and clears flushedHistoryChatTimestamps on flush', () => {
		const logger = makeLogger()
		const ev = makeEventBuffer(logger)
		const mockMe: Contact = { id: ME_NORMALIZED_JID, name: 'Test Me' }

		const emittedChatUpdates: ChatUpdate[][] = []
		ev.on('chats.update', updates => {
			emittedChatUpdates.push(updates)
		})

		const validChatId = 'flushed-valid@s.whatsapp.net'
		const staleChatId = 'flushed-stale@s.whatsapp.net'
		const customConditionalChatId = 'flushed-custom@s.whatsapp.net'

		ev.buffer()

		// Trigger partial flush (5,000 messages) containing 3 chats with lastMessageRecvTimestamp = 1700000500
		const firstChunkMessages = Array.from({ length: 5_000 }, (_, i) => makeHistoryMessage(i, validChatId))
		ev.emit('messaging-history.set', {
			chats: [
				{ id: validChatId, lastMessageRecvTimestamp: 1700000500 },
				{ id: staleChatId, lastMessageRecvTimestamp: 1700000500 },
				{ id: customConditionalChatId, lastMessageRecvTimestamp: 1700000500 }
			],
			contacts: [],
			messages: firstChunkMessages,
			syncType: proto.HistorySync.HistorySyncType.RECENT
		})

		// Still buffering! Emit initial-sync app-state archive actions via real processSyncAction (getChatUpdateConditional)
		// 1) Valid patch (lastMessageTimestamp 1700000600 >= 1700000500) -> MUST resolve true
		processSyncAction(
			{
				syncAction: {
					value: {
						archiveChatAction: {
							archived: true,
							messageRange: { lastMessageTimestamp: 1700000600 }
						}
					}
				},
				index: ['archive', validChatId]
			},
			ev,
			mockMe,
			{ accountSettings: { unarchiveChats: true } },
			logger
		)

		// 2) Stale patch (lastMessageTimestamp 1700000100 < 1700000500) -> MUST resolve false and be dropped (NOT leaked as undefined!)
		processSyncAction(
			{
				syncAction: {
					value: {
						archiveChatAction: {
							archived: true,
							messageRange: { lastMessageTimestamp: 1700000100 }
						}
					}
				},
				index: ['archive', staleChatId]
			},
			ev,
			mockMe,
			{ accountSettings: { unarchiveChats: true } },
			logger
		)

		// 3) Custom conditional reading data.historySets.chats[id] directly -> fallback MUST also resolve true
		let observedFlushedMapSizeDuringBuffer = -1
		ev.emit('chats.update', [
			{
				id: customConditionalChatId,
				pinned: 1700000600,
				conditional: data => {
					observedFlushedMapSizeDuringBuffer =
						(data as BufferedEventDataWithFlushedHistory).flushedHistoryChatTimestamps?.size ?? 0
					const chat = data.historySets.chats[customConditionalChatId] || data.chatUpserts[customConditionalChatId]
					return chat ? (chat.lastMessageRecvTimestamp ?? 0) <= 1700000600 : undefined
				}
			}
		])

		expect(observedFlushedMapSizeDuringBuffer).toBe(3)
		expect(emittedChatUpdates).toHaveLength(0)

		// End buffering: validChatId and customConditionalChatId updates emit, staleChatId is discarded, 0 conditional leaks left!
		ev.flush()

		expect(emittedChatUpdates).toHaveLength(1)
		expect(emittedChatUpdates[0]).toEqual([
			expect.objectContaining({ id: validChatId, archived: true }),
			expect.objectContaining({ id: customConditionalChatId, pinned: 1700000600 })
		])
		expect(emittedChatUpdates[0]!.every(u => u.conditional === undefined)).toBe(true)
		expect(logger.trace).toHaveBeenLastCalledWith({ conditionalChatUpdatesLeft: 0 }, 'released buffered events')

		// Verify flushedHistoryChatTimestamps was cleared when buffering ended:
		// In a brand-new buffer session, validChatId has not been seen yet, so conditional evaluates to undefined
		let observedFlushedMapSizeNewBuffer = -1
		ev.buffer()
		ev.emit('chats.update', [
			{
				id: validChatId,
				muteEndTime: 1700009999,
				conditional: data => {
					observedFlushedMapSizeNewBuffer =
						(data as BufferedEventDataWithFlushedHistory).flushedHistoryChatTimestamps?.size ?? 0
					const chat =
						data.historySets.chats[validChatId] ||
						data.chatUpserts[validChatId] ||
						((data as BufferedEventDataWithFlushedHistory).flushedHistoryChatTimestamps?.has(validChatId)
							? { id: validChatId }
							: undefined)
					return chat ? true : undefined
				}
			}
		])
		expect(observedFlushedMapSizeNewBuffer).toBe(0)
		ev.flush()
		// Because validChatId was NOT in the new buffer session, the conditional remained unresolved (1 left) instead of matching stale session data
		expect(logger.trace).toHaveBeenLastCalledWith({ conditionalChatUpdatesLeft: 1 }, 'released buffered events')
	})

	it('evicts historyCache during mid-buffer partial flush when historyCache.size > MAX_HISTORY_CACHE_SIZE', () => {
		expect(MAX_HISTORY_CACHE_SIZE).toBe(10_000)

		const logger = makeLogger()
		const ev = makeEventBuffer(logger)
		const emittedCounts: number[] = []

		ev.on('messaging-history.set', payload => {
			emittedCounts.push(payload.messages.length)
		})

		ev.buffer()

		// Partial flush #1: 5,000 messages + 1 chat = 5,001 cache entries (<= 10,000 -> NOT cleared yet)
		ev.emit('messaging-history.set', {
			chats: [{ id: 'cache-chat@s.whatsapp.net' }],
			contacts: [],
			messages: Array.from({ length: 5_000 }, (_, i) => makeHistoryMessage(i)),
			syncType: proto.HistorySync.HistorySyncType.RECENT
		})
		expect(emittedCounts).toEqual([5_000])
		expect(logger.debug).not.toHaveBeenCalledWith(expect.anything(), 'Clearing history cache')

		// Re-emitting msg 0 before cache eviction is deduplicated
		ev.emit('messaging-history.set', {
			chats: [],
			contacts: [],
			messages: [makeHistoryMessage(0)],
			syncType: proto.HistorySync.HistorySyncType.RECENT
		})

		// Partial flush #2: +5,000 new messages pushes historyCache.size to 10,001 (> 10,000) -> evicted mid-buffer!
		ev.emit('messaging-history.set', {
			chats: [],
			contacts: [],
			messages: Array.from({ length: 5_000 }, (_, i) => makeHistoryMessage(5_000 + i)),
			syncType: proto.HistorySync.HistorySyncType.RECENT
		})

		expect(ev.isBuffering()).toBe(true)
		expect(emittedCounts).toEqual([5_000, 5_000])
		expect(logger.debug).toHaveBeenCalledWith({ cacheSize: 10_001 }, 'Clearing history cache')

		// Because historyCache was cleared on partial flush #2, msg 0 is accepted again rather than dedup-dropped
		ev.emit('messaging-history.set', {
			chats: [],
			contacts: [],
			messages: [makeHistoryMessage(0)],
			syncType: proto.HistorySync.HistorySyncType.RECENT
		})
		ev.flush()

		expect(emittedCounts).toEqual([5_000, 5_000, 1])
	})
})

describe('awaitHistorySyncBackpressure socket config hook', () => {
	const makePeerHistoryNode = (id: string, offline?: string): BinaryNode => ({
		tag: 'message',
		attrs: {
			id,
			from: ME_PRIMARY_JID,
			category: 'peer',
			type: 'text',
			t: '1700000000',
			...(offline ? { offline } : {})
		},
		content: [
			{
				tag: 'enc',
				attrs: { type: 'msg' },
				content: new Uint8Array([10])
			}
		]
	})

	const makeLiveTextNode = (id: string, from = PEER_CHAT_JID): BinaryNode => ({
		tag: 'message',
		attrs: {
			id,
			from,
			type: 'text',
			t: '1700000050'
		},
		content: [
			{
				tag: 'enc',
				attrs: { type: 'msg' },
				content: new Uint8Array([20])
			}
		]
	})

	beforeEach(() => {
		sendNode.mockClear()
		sendReceipt.mockClear()
		upsertMessageSpy.mockClear()
		mockWsOn.mockClear()
		mockDecryptMessage.mockReset()
	})

	it('awaits awaitHistorySyncBackpressure BEFORE upsertMessage with ev.isBuffering() === false and does NOT stall live messages while waiting', async () => {
		const logger = makeLogger()
		activeMockEv = makeEventBuffer(logger)

		const liveUpsertsReceivedDuringBackpressure: string[] = []
		activeMockEv.on('messages.upsert', ({ messages, type }) => {
			for (const m of messages) {
				if (m.key.id?.startsWith('LIVE_MSG')) {
					liveUpsertsReceivedDuringBackpressure.push(`${m.key.id}:${type}`)
				}
			}
		})

		let releaseBackpressure!: () => void
		let enteredBackpressure!: () => void
		const backpressureEnteredPromise = new Promise<void>(resolve => {
			enteredBackpressure = resolve
		})
		let isBufferingInsideHook: boolean | undefined

		const awaitHistorySyncBackpressure = jest.fn<(histMsg: proto.Message.IHistorySyncNotification) => Promise<void>>(
			async () => {
				isBufferingInsideHook = activeMockEv.isBuffering()
				enteredBackpressure()
				await new Promise<void>(resolve => {
					releaseBackpressure = resolve
				})
			}
		)

		mockDecryptMessage.mockImplementation(async ({ ciphertext }) => {
			if (ciphertext[0] === 10) {
				return encodePaddedMessage({
					protocolMessage: {
						type: proto.Message.ProtocolMessage.Type.HISTORY_SYNC_NOTIFICATION,
						historySyncNotification: {
							syncType: proto.HistorySync.HistorySyncType.RECENT,
							chunkOrder: 7
						}
					}
				})
			}

			return encodePaddedMessage({ conversation: 'urgent live compliance message' })
		})

		makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			logger,
			auth: authState as unknown as AuthenticationState,
			awaitHistorySyncBackpressure
		})

		const onMessage = mockWsOn.mock.calls.find(c => c[0] === 'CB:message')![1] as (node: BinaryNode) => Promise<void>

		// 1. Start online history-sync stanza; it pauses at awaitHistorySyncBackpressure
		const historyPromise = onMessage(makePeerHistoryNode('HIST_CHUNK_7'))
		await backpressureEnteredPromise

		expect(awaitHistorySyncBackpressure).toHaveBeenCalledTimes(1)
		expect(awaitHistorySyncBackpressure).toHaveBeenCalledWith(
			expect.objectContaining({
				syncType: proto.HistorySync.HistorySyncType.RECENT,
				chunkOrder: 7
			})
		)
		// CRITICAL: ev.isBuffering() MUST be false while waiting on backpressure, and upsertMessage has NOT run yet!
		expect(isBufferingInsideHook).toBe(false)
		expect(activeMockEv.isBuffering()).toBe(false)
		expect(upsertMessageSpy).not.toHaveBeenCalled()
		// Transport peer_msg receipt was sent, but hist_sync receipt is still deferred
		expect(sendReceipt).toHaveBeenCalledTimes(1)
		expect(sendReceipt).toHaveBeenCalledWith(ME_PRIMARY_JID, undefined, ['HIST_CHUNK_7'], 'peer_msg')

		// 2. While history sync is paused on backpressure, deliver TWO live messages (another chat + self JID)
		await onMessage(makeLiveTextNode('LIVE_MSG_OTHER_CHAT', PEER_CHAT_JID))
		await onMessage(makeLiveTextNode('LIVE_MSG_SELF_CHAT', ME_NORMALIZED_JID))

		// Both live messages MUST flush and emit immediately without waiting for releaseBackpressure!
		expect(liveUpsertsReceivedDuringBackpressure).toEqual(['LIVE_MSG_OTHER_CHAT:notify', 'LIVE_MSG_SELF_CHAT:notify'])
		expect(activeMockEv.isBuffering()).toBe(false)

		// 3. Release backpressure -> history chunk now runs upsertMessage and sends hist_sync receipt
		releaseBackpressure()
		await historyPromise

		expect(upsertMessageSpy).toHaveBeenCalledTimes(3)
		expect(sendReceipt).toHaveBeenCalledWith(ME_NORMALIZED_JID, undefined, ['HIST_CHUNK_7'], 'hist_sync')
	})

	it('paces offline history-sync stanzas sequentially via awaitHistorySyncBackpressure and skips hook when shouldSyncHistoryMessage is false or hook throws', async () => {
		const logger = makeLogger()
		activeMockEv = makeEventBuffer(logger)

		const hookCalls: number[] = []
		const awaitHistorySyncBackpressure = jest.fn(async (histMsg: proto.Message.IHistorySyncNotification) => {
			hookCalls.push(histMsg.chunkOrder ?? -1)
			if (histMsg.chunkOrder === 2) {
				throw new Error('transient backpressure abort')
			}
		})

		mockDecryptMessage.mockImplementation(async ({ ciphertext }) => {
			const marker = ciphertext[0]
			if (marker === 99) {
				return encodePaddedMessage({
					protocolMessage: {
						type: proto.Message.ProtocolMessage.Type.HISTORY_SYNC_NOTIFICATION,
						historySyncNotification: {
							syncType: proto.HistorySync.HistorySyncType.FULL,
							chunkOrder: 99
						}
					}
				})
			}

			return encodePaddedMessage({
				protocolMessage: {
					type: proto.Message.ProtocolMessage.Type.HISTORY_SYNC_NOTIFICATION,
					historySyncNotification: {
						syncType: proto.HistorySync.HistorySyncType.RECENT,
						chunkOrder: marker
					}
				}
			})
		})

		makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			logger,
			auth: authState as unknown as AuthenticationState,
			awaitHistorySyncBackpressure
		})

		const onMessage = mockWsOn.mock.calls.find(c => c[0] === 'CB:message')![1] as (node: BinaryNode) => Promise<void>

		// 1. FULL history sync (shouldSyncHistoryMessage returns false by default) -> hook skipped
		const fullNode = makePeerHistoryNode('HIST_FULL_SKIP')
		;(fullNode.content as BinaryNode[])[0]!.content = new Uint8Array([99])
		await onMessage(fullNode)
		expect(hookCalls).toEqual([])
		expect(upsertMessageSpy).toHaveBeenCalledTimes(1)

		// 2. Offline RECENT chunk with throwing hook -> logs warn and continues cleanly without crashing
		const throwingOfflineNode = makePeerHistoryNode('HIST_OFFLINE_ERR', '1')
		;(throwingOfflineNode.content as BinaryNode[])[0]!.content = new Uint8Array([2])
		await onMessage(throwingOfflineNode)
		// Wait for offlineNodeProcessor async loop to drain
		await new Promise(resolve => setImmediate(resolve))
		await new Promise(resolve => setImmediate(resolve))

		expect(hookCalls).toEqual([2])
		expect(logger.warn).toHaveBeenCalledWith(
			expect.objectContaining({
				err: expect.any(Error),
				key: expect.objectContaining({ id: 'HIST_OFFLINE_ERR' })
			}),
			'history sync backpressure hook failed; continuing'
		)
		expect(upsertMessageSpy).toHaveBeenCalledTimes(2)
		expect(sendReceipt).toHaveBeenCalledWith(ME_NORMALIZED_JID, undefined, ['HIST_OFFLINE_ERR'], 'hist_sync')
	})

	it('paces queued offlineNodeProcessor history chunks sequentially without holding ev.isBuffering() or stalling live messages', async () => {
		const logger = makeLogger()
		activeMockEv = makeEventBuffer(logger)

		const liveDelivered: string[] = []
		activeMockEv.on('messages.upsert', ({ messages, type }) => {
			for (const m of messages) {
				if (type === 'notify') {
					liveDelivered.push(m.key.id!)
				}
			}
		})

		const gates = new Map<number, () => void>()
		let chunk1Entered!: () => void
		const chunk1EnteredPromise = new Promise<void>(resolve => {
			chunk1Entered = resolve
		})
		const hookOrder: number[] = []

		const awaitHistorySyncBackpressure = jest.fn(async (histMsg: proto.Message.IHistorySyncNotification) => {
			const order = histMsg.chunkOrder ?? 0
			hookOrder.push(order)
			expect(activeMockEv.isBuffering()).toBe(false)
			if (order === 1) {
				chunk1Entered()
			}

			await new Promise<void>(resolve => {
				gates.set(order, resolve)
			})
		})

		mockDecryptMessage.mockImplementation(async ({ ciphertext }) => {
			const marker = ciphertext[0]!
			if (marker === 20) {
				return encodePaddedMessage({ conversation: 'live during offline drain' })
			}

			return encodePaddedMessage({
				protocolMessage: {
					type: proto.Message.ProtocolMessage.Type.HISTORY_SYNC_NOTIFICATION,
					historySyncNotification: {
						syncType: proto.HistorySync.HistorySyncType.RECENT,
						chunkOrder: marker
					}
				}
			})
		})

		makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			logger,
			auth: authState as unknown as AuthenticationState,
			awaitHistorySyncBackpressure
		})

		const onMessage = mockWsOn.mock.calls.find(c => c[0] === 'CB:message')![1] as (node: BinaryNode) => Promise<void>

		const off1 = makePeerHistoryNode('HIST_OFF_1', '1')
		;(off1.content as BinaryNode[])[0]!.content = new Uint8Array([1])
		const off2 = makePeerHistoryNode('HIST_OFF_2', '2')
		;(off2.content as BinaryNode[])[0]!.content = new Uint8Array([2])

		await onMessage(off1)
		await onMessage(off2)
		await chunk1EnteredPromise

		// Chunk 2 MUST NOT have started while Chunk 1 is paused on backpressure
		expect(hookOrder).toEqual([1])
		expect(upsertMessageSpy).not.toHaveBeenCalled()

		// Live message arrives while offlineNodeProcessor is paused on Chunk 1 -> delivers immediately!
		await onMessage(makeLiveTextNode('LIVE_DURING_OFFLINE', PEER_CHAT_JID))
		expect(liveDelivered).toEqual(['LIVE_DURING_OFFLINE'])
		expect(activeMockEv.isBuffering()).toBe(false)

		// Release Chunk 1 -> Chunk 2 enters backpressure next
		gates.get(1)!()
		await new Promise(resolve => setImmediate(resolve))
		await new Promise(resolve => setImmediate(resolve))
		expect(hookOrder).toEqual([1, 2])

		gates.get(2)!()
		await new Promise(resolve => setImmediate(resolve))
		await new Promise(resolve => setImmediate(resolve))
		expect(sendReceipt).toHaveBeenCalledWith(ME_NORMALIZED_JID, undefined, ['HIST_OFF_1'], 'hist_sync')
		expect(sendReceipt).toHaveBeenCalledWith(ME_NORMALIZED_JID, undefined, ['HIST_OFF_2'], 'hist_sync')
	})
})
