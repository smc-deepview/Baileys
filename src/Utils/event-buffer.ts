import EventEmitter from 'events'
import type { proto } from '../../WAProto/index.js'
import type {
	BaileysEvent,
	BaileysEventEmitter,
	BaileysEventMap,
	BufferedEventData,
	Chat,
	ChatUpdate,
	Contact,
	WAMessage,
	WAMessageKey
} from '../Types'
import { WAMessageStatus } from '../Types'
import { trimUndefined } from './generics'
import type { ILogger } from './logger'
import { updateMessageWithReaction, updateMessageWithReceipt } from './messages'
import { isRealMessage, shouldIncrementChatUnread } from './process-message'

const BUFFERABLE_EVENT = [
	'messaging-history.set',
	'chats.upsert',
	'chats.update',
	'chats.delete',
	'contacts.upsert',
	'contacts.update',
	'messages.upsert',
	'messages.update',
	'messages.delete',
	'messages.reaction',
	'message-receipt.update',
	'groups.update'
] as const

type BufferableEvent = (typeof BUFFERABLE_EVENT)[number]

/**
 * A map that contains a list of all events that have been triggered
 *
 * Note, this can contain different type of events
 * this can make processing events extremely efficient -- since everything
 * can be done in a single transaction
 */
type BaileysEventData = Partial<BaileysEventMap>

const BUFFERABLE_EVENT_SET = new Set<BaileysEvent>(BUFFERABLE_EVENT)

type BaileysBufferableEventEmitter = BaileysEventEmitter & {
	/** Use to process events in a batch */
	process(handler: (events: BaileysEventData) => void | Promise<void>): () => void
	/**
	 * starts buffering events, call flush() to release them
	 * */
	buffer(): void
	/** buffers all events till the promise completes */
	// eslint-disable-next-line @typescript-eslint/no-explicit-any
	createBufferedFunction<A extends any[], T>(work: (...args: A) => Promise<T>): (...args: A) => Promise<T>
	/**
	 * flushes all buffered events
	 * @returns returns true if the flush actually happened, otherwise false
	 */
	flush(): boolean
	/** flushes only when no active buffer() / createBufferedFunction scope remains (bufferCount === 0) */
	flushIfIdle(): boolean
	/** is there an ongoing buffer */
	isBuffering(): boolean
	/** destroy the event buffer, clearing all resources */
	destroy(): void
}

export const MAX_BUFFERED_HISTORY_MESSAGES = 5_000
export const MAX_HISTORY_CACHE_SIZE = 10_000

export type EventBufferOptions = {
	maxBufferedHistoryMessages?: number
	maxHistoryCacheSize?: number
}

export type BufferedEventDataWithFlushedHistory = BufferedEventData & {
	flushedHistoryChatTimestamps?: Map<string, number | undefined>
}

/**
 * The event buffer logically consolidates different events into a single event
 * making the data processing more efficient.
 */
export const makeEventBuffer = (logger: ILogger, options?: EventBufferOptions): BaileysBufferableEventEmitter => {
	const ev = new EventEmitter()
	const historyCache = new Set<string>()
	const flushedHistoryChatTimestamps = new Map<string, number | undefined>()

	let data = makeBufferData(flushedHistoryChatTimestamps)
	let historyMessageCount = 0
	let isBuffering = false
	let bufferTimeout: NodeJS.Timeout | null = null
	let flushPendingTimeout: NodeJS.Timeout | null = null // Add a specific timer for the debounced flush to prevent leak
	let bufferCount = 0
	const maxBufferedHistoryMessages =
		options?.maxBufferedHistoryMessages && options.maxBufferedHistoryMessages > 0
			? options.maxBufferedHistoryMessages
			: MAX_BUFFERED_HISTORY_MESSAGES
	const maxHistoryCacheSize =
		options?.maxHistoryCacheSize && options.maxHistoryCacheSize > 0
			? options.maxHistoryCacheSize
			: MAX_HISTORY_CACHE_SIZE
	const BUFFER_TIMEOUT_MS = 30000 // 30 seconds

	// take the generic event and fire it as a baileys event
	ev.on('event', (map: BaileysEventData) => {
		for (const event in map) {
			ev.emit(event, map[event as keyof BaileysEventMap])
		}
	})

	function buffer() {
		if (!isBuffering) {
			logger.debug('Event buffer activated')
			isBuffering = true
			bufferCount = 0

			if (bufferTimeout) {
				clearTimeout(bufferTimeout)
			}

			bufferTimeout = setTimeout(() => {
				if (isBuffering) {
					logger.warn('Buffer timeout reached, auto-flushing')
					flush()
				}
			}, BUFFER_TIMEOUT_MS)
		}

		// Always increment count when requested
		bufferCount++
	}

	function flushHistorySets() {
		if (data.historySets.empty) {
			return
		}

		if (isBuffering) {
			recordFlushedHistoryChats(data.historySets.chats, flushedHistoryChatTimestamps)
		}

		if (historyCache.size > maxHistoryCacheSize) {
			logger.debug({ cacheSize: historyCache.size }, 'Clearing history cache')
			historyCache.clear()
		}

		const payload = buildHistorySetEvent(data.historySets)
		data.historySets = makeEmptyHistorySets()
		historyMessageCount = 0

		ev.emit('event', { 'messaging-history.set': payload })
	}

	function emitUnbufferedHistorySlice(
		eventData: BaileysEventMap['messaging-history.set'],
		messages: WAMessage[],
		collections?: ReturnType<typeof prepareUnbufferedHistoryCollections>
	) {
		if (historyCache.size > maxHistoryCacheSize) {
			logger.debug({ cacheSize: historyCache.size }, 'Clearing history cache')
			historyCache.clear()
		}

		return ev.emit('event', {
			'messaging-history.set': {
				...eventData,
				chats: collections ? collections.chats : [],
				contacts: collections ? collections.contacts : [],
				pastParticipants: collections ? collections.pastParticipants : undefined,
				lidPnMappings: collections ? collections.lidPnMappings : undefined,
				messages
			}
		})
	}

	function emitUnbufferedHistorySet(
		eventData: BaileysEventMap['messaging-history.set'],
		includeCollections = true
	): boolean {
		const firstCollections = includeCollections
			? prepareUnbufferedHistoryCollections(eventData, historyCache)
			: undefined
		let pendingCollections = firstCollections
		let chunkMessages: WAMessage[] = []
		let didEmit = false
		const messages = eventData.messages

		for (let i = 0; i < messages.length; i++) {
			const message = messages[i]!
			const key = stringifyMessageKey(message.key)
			if (historyCache.has(key)) {
				continue
			}

			historyCache.add(key)
			chunkMessages.push(message)
			if (chunkMessages.length >= maxBufferedHistoryMessages) {
				const slice = chunkMessages
				chunkMessages = []
				didEmit = emitUnbufferedHistorySlice(eventData, slice, pendingCollections) || didEmit
				pendingCollections = undefined
				if (isBuffering && i + 1 < messages.length) {
					appendHistorySet(makeHistoryTailPayload(eventData, messages.slice(i + 1)))
					return true
				}
			}
		}

		if (
			chunkMessages.length > 0 ||
			(!didEmit && hasUnbufferedInitialContent(includeCollections, messages, firstCollections))
		) {
			didEmit = emitUnbufferedHistorySlice(eventData, chunkMessages, pendingCollections) || didEmit
		}

		return didEmit
	}

	function appendHistorySet(eventData: BaileysEventMap['messaging-history.set']) {
		applyHistorySetMetadata(data.historySets, eventData)
		appendHistoryChats(data, historyCache, eventData.chats, logger)
		appendHistoryContacts(data.historySets, historyCache, eventData.contacts)
		if (eventData.pastParticipants?.length) {
			data.historySets.pastParticipants = mergeHistoryPastParticipants(
				data.historySets.pastParticipants,
				eventData.pastParticipants
			)
		}

		const messages = eventData.messages
		for (let i = 0; i < messages.length; i++) {
			if (!isBuffering) {
				emitUnbufferedHistorySet(makeHistoryTailPayload(eventData, messages.slice(i)), false)
				return
			}

			const message = messages[i]!
			const key = stringifyMessageKey(message.key)
			if (!data.historySets.messages[key] && !historyCache.has(key)) {
				if (data.historySets.empty) {
					applyHistorySetMetadata(data.historySets, eventData)
				}

				data.historySets.messages[key] = message
				historyCache.add(key)
				historyMessageCount++

				if (historyMessageCount >= maxBufferedHistoryMessages) {
					flushHistorySets()
				}
			}
		}
	}

	function flush() {
		if (!isBuffering) {
			return false
		}

		logger.debug({ bufferCount }, 'Flushing event buffer')
		isBuffering = false
		bufferCount = 0

		// Clear timeout
		if (bufferTimeout) {
			clearTimeout(bufferTimeout)
			bufferTimeout = null
		}

		if (flushPendingTimeout) {
			clearTimeout(flushPendingTimeout)
			flushPendingTimeout = null
		}

		// Clear history cache if it exceeds the max size
		if (historyCache.size > maxHistoryCacheSize) {
			logger.debug({ cacheSize: historyCache.size }, 'Clearing history cache')
			historyCache.clear()
		}

		const newData = makeBufferData(flushedHistoryChatTimestamps)
		const chatUpdates = Object.values(data.chatUpdates)
		let conditionalChatUpdatesLeft = 0
		for (const update of chatUpdates) {
			if (update.conditional) {
				conditionalChatUpdatesLeft += 1
				newData.chatUpdates[update.id!] = update
				delete data.chatUpdates[update.id!]
			}
		}

		const consolidatedData = consolidateEvents(data)
		flushedHistoryChatTimestamps.clear()
		historyMessageCount = 0
		data = newData

		if (Object.keys(consolidatedData).length) {
			ev.emit('event', consolidatedData)
		}

		logger.trace({ conditionalChatUpdatesLeft }, 'released buffered events')

		return true
	}

	return {
		process(handler) {
			const listener = async (map: BaileysEventData) => {
				await handler(map)
			}

			ev.on('event', listener)
			return () => {
				ev.off('event', listener)
			}
		},
		emit<T extends BaileysEvent>(event: BaileysEvent, evData: BaileysEventMap[T]) {
			// Check if this is a messages.upsert with a different type than what's buffered
			// If so, flush the buffered messages first to avoid type overshadowing
			if (event === 'messages.upsert') {
				const { type } = evData as BaileysEventMap['messages.upsert']
				const existingUpserts = Object.values(data.messageUpserts)
				if (existingUpserts.length > 0) {
					const bufferedType = existingUpserts[0]!.type
					if (bufferedType !== type) {
						logger.debug({ bufferedType, newType: type }, 'messages.upsert type mismatch, emitting buffered messages')
						// Emit the buffered messages with their correct type
						ev.emit('event', {
							'messages.upsert': {
								messages: existingUpserts.map(m => m.message),
								type: bufferedType
							}
						})
						// Clear the message upserts from the buffer
						data.messageUpserts = {}
					}
				}
			}

			if (event === 'messaging-history.set') {
				const historyEvent = evData as BaileysEventMap['messaging-history.set']
				if (isBuffering) {
					appendHistorySet(historyEvent)
					return true
				}

				return emitUnbufferedHistorySet(historyEvent, true)
			}

			if (isBuffering && BUFFERABLE_EVENT_SET.has(event)) {
				append(data, historyCache, event as Exclude<BufferableEvent, 'messaging-history.set'>, evData, logger)
				return true
			}

			return ev.emit('event', { [event]: evData })
		},
		isBuffering() {
			return isBuffering
		},
		buffer,
		flush,
		flushIfIdle() {
			return isBuffering && bufferCount === 0 ? flush() : false
		},
		createBufferedFunction(work) {
			return async (...args) => {
				buffer()
				try {
					const result = await work(...args)
					// If this is the only buffer, flush after a small delay
					if (bufferCount === 1) {
						setTimeout(() => {
							if (isBuffering && bufferCount === 1) {
								flush()
							}
						}, 100) // Small delay to allow nested buffers
					}

					return result
				} catch (error) {
					throw error
				} finally {
					bufferCount = Math.max(0, bufferCount - 1)
					if (bufferCount === 0) {
						// Only schedule ONE timeout, not 10,000
						if (!flushPendingTimeout) {
							flushPendingTimeout = setTimeout(flush, 100)
						}
					}
				}
			}
		},
		on: (...args) => ev.on(...args),
		off: (...args) => ev.off(...args),
		removeAllListeners: (...args) => ev.removeAllListeners(...args),
		destroy() {
			// Clear buffer timeout
			if (bufferTimeout) {
				clearTimeout(bufferTimeout)
				bufferTimeout = null
			}

			if (flushPendingTimeout) {
				clearTimeout(flushPendingTimeout)
				flushPendingTimeout = null
			}

			// Clear history cache and flushed chat timestamps
			historyCache.clear()
			flushedHistoryChatTimestamps.clear()
			historyMessageCount = 0
			// Reset buffer data
			data = makeBufferData(flushedHistoryChatTimestamps)
			isBuffering = false
			bufferCount = 0
			// Remove all listeners
			ev.removeAllListeners()
			logger.debug('Event buffer destroyed')
		}
	}
}

const makeEmptyHistorySets = (): BufferedEventData['historySets'] => ({
	chats: {},
	messages: {},
	contacts: {},
	isLatest: false,
	empty: true
})

const makeBufferData = (
	flushedHistoryChatTimestamps?: Map<string, number | undefined>
): BufferedEventDataWithFlushedHistory => {
	return {
		historySets: makeEmptyHistorySets(),
		flushedHistoryChatTimestamps,
		chatUpserts: {},
		chatUpdates: {},
		chatDeletes: new Set(),
		contactUpserts: {},
		contactUpdates: {},
		messageUpserts: {},
		messageUpdates: {},
		messageReactions: {},
		messageDeletes: {},
		messageReceipts: {},
		groupUpdates: {}
	}
}

function recordFlushedHistoryChats(
	chats: { [jid: string]: Chat },
	flushedHistoryChatTimestamps: Map<string, number | undefined>
) {
	for (const [id, chat] of Object.entries(chats)) {
		if (!id) {
			continue
		}

		const ts = chat.lastMessageRecvTimestamp
		if (!flushedHistoryChatTimestamps.has(id) || ts !== undefined) {
			flushedHistoryChatTimestamps.set(id, ts)
		}
	}
}

function buildHistorySetEvent(historySets: BufferedEventData['historySets']): BaileysEventMap['messaging-history.set'] {
	return {
		chats: Object.values(historySets.chats),
		messages: Object.values(historySets.messages),
		contacts: Object.values(historySets.contacts),
		pastParticipants: historySets.pastParticipants,
		syncType: historySets.syncType,
		progress: historySets.progress,
		isLatest: historySets.isLatest,
		chunkOrder: historySets.chunkOrder,
		peerDataRequestSessionId: historySets.peerDataRequestSessionId
	}
}

function makeHistoryTailPayload(
	eventData: BaileysEventMap['messaging-history.set'],
	messages: WAMessage[]
): BaileysEventMap['messaging-history.set'] {
	return {
		...eventData,
		chats: [],
		contacts: [],
		pastParticipants: undefined,
		lidPnMappings: undefined,
		messages
	}
}

function prepareUnbufferedHistoryCollections(
	eventData: BaileysEventMap['messaging-history.set'],
	historyCache: Set<string>
) {
	const tempSets = makeEmptyHistorySets()
	for (const chat of eventData.chats) {
		const id = chat.id || ''
		const existingChat = tempSets.chats[id]
		if (existingChat) {
			existingChat.endOfHistoryTransferType = chat.endOfHistoryTransferType
		} else if (!historyCache.has(id)) {
			tempSets.chats[id] = chat
			historyCache.add(id)
		}
	}

	appendHistoryContacts(tempSets, historyCache, eventData.contacts)
	const pastParticipants = eventData.pastParticipants?.length
		? mergeHistoryPastParticipants(undefined, eventData.pastParticipants)
		: eventData.pastParticipants
	return {
		chats: Object.values(tempSets.chats),
		contacts: Object.values(tempSets.contacts),
		pastParticipants,
		lidPnMappings: eventData.lidPnMappings
	}
}

function hasUnbufferedInitialContent(
	includeCollections: boolean,
	messages: WAMessage[],
	collections?: ReturnType<typeof prepareUnbufferedHistoryCollections>
): boolean {
	if (!includeCollections) {
		return false
	}

	return (
		messages.length === 0 ||
		Boolean(
			collections?.chats.length ||
				collections?.contacts.length ||
				collections?.pastParticipants?.length ||
				collections?.lidPnMappings?.length
		)
	)
}

function applyHistorySetMetadata(
	historySets: BufferedEventData['historySets'],
	eventData: BaileysEventMap['messaging-history.set']
) {
	historySets.empty = false
	historySets.syncType = eventData.syncType ?? undefined
	historySets.progress = eventData.progress
	historySets.chunkOrder = eventData.chunkOrder
	historySets.peerDataRequestSessionId = eventData.peerDataRequestSessionId ?? undefined
	historySets.isLatest = Boolean(eventData.isLatest || historySets.isLatest)
}

function appendHistoryChats(
	data: BufferedEventDataWithFlushedHistory,
	historyCache: Set<string>,
	chats: Chat[],
	logger: ILogger
) {
	for (const chat of chats) {
		const id = chat.id || ''
		const existingChat = data.historySets.chats[id]
		if (existingChat) {
			existingChat.endOfHistoryTransferType = chat.endOfHistoryTransferType
		}

		if (!existingChat && !historyCache.has(id)) {
			data.historySets.chats[id] = chat
			historyCache.add(id)
			absorbChatUpdate(data, chat, logger)
		}
	}
}

function appendHistoryContacts(
	historySets: BufferedEventData['historySets'],
	historyCache: Set<string>,
	contacts: Contact[]
) {
	for (const contact of contacts) {
		const existingContact = historySets.contacts[contact.id]
		if (existingContact) {
			Object.assign(existingContact, trimUndefined(contact))
		} else {
			const historyContactId = `c:${contact.id}`
			const hasAnyName = contact.notify || contact.name || contact.verifiedName
			if (!historyCache.has(historyContactId) || hasAnyName) {
				historySets.contacts[contact.id] = contact
				historyCache.add(historyContactId)
			}
		}
	}
}

function mergeHistoryPastParticipants(
	existingEntries: proto.IPastParticipants[] | undefined,
	incomingEntries: proto.IPastParticipants[]
): proto.IPastParticipants[] {
	const merged = new Map<string, proto.IPastParticipants>()
	const sigOf = (p: proto.IPastParticipant) => `${p.userJid || ''}:${p.leaveTs || ''}:${p.leaveReason || ''}`
	const ingest = (entry: proto.IPastParticipants) => {
		const key = entry.groupJid ?? JSON.stringify(entry)
		const existing = merged.get(key)
		if (!existing) {
			merged.set(key, { ...entry, pastParticipants: [...(entry.pastParticipants || [])] })
			return
		}

		const seen = new Set((existing.pastParticipants || []).map(sigOf))
		for (const p of entry.pastParticipants || []) {
			const sig = sigOf(p)
			if (!seen.has(sig)) {
				existing.pastParticipants!.push(p)
				seen.add(sig)
			}
		}
	}

	for (const entry of existingEntries || []) ingest(entry)
	for (const entry of incomingEntries) ingest(entry)

	return [...merged.values()]
}

function evaluateChatUpdateConditional(update: ChatUpdate, data: BufferedEventDataWithFlushedHistory) {
	if (!update.conditional) {
		return true
	}

	const directResult = update.conditional(data)
	const chatId = update.id
	if (directResult !== undefined || !chatId || !data.flushedHistoryChatTimestamps?.has(chatId)) {
		return directResult
	}

	const flushedChat: Chat = {
		id: chatId,
		lastMessageRecvTimestamp: data.flushedHistoryChatTimestamps.get(chatId)
	}
	return update.conditional({
		...data,
		historySets: {
			...data.historySets,
			chats: {
				...data.historySets.chats,
				[chatId]: flushedChat
			}
		}
	})
}

function absorbChatUpdate(data: BufferedEventDataWithFlushedHistory, existing: Chat, logger: ILogger) {
	const chatId = existing.id || ''
	const update = data.chatUpdates[chatId]
	if (update) {
		const conditionMatches = evaluateChatUpdateConditional(update, data)
		if (conditionMatches) {
			delete update.conditional
			logger.debug({ chatId }, 'absorbed chat update in existing chat')
			Object.assign(existing, concatChats(update as Chat, existing))
			delete data.chatUpdates[chatId]
		} else if (conditionMatches === false) {
			logger.debug({ chatId }, 'chat update condition fail, removing')
			delete data.chatUpdates[chatId]
		}
	}
}

function append<E extends Exclude<BufferableEvent, 'messaging-history.set'>>(
	data: BufferedEventDataWithFlushedHistory,
	historyCache: Set<string>,
	event: E,
	// eslint-disable-next-line @typescript-eslint/no-explicit-any
	eventData: any,
	logger: ILogger
) {
	switch (event) {
		case 'chats.upsert':
			for (const chat of eventData as Chat[]) {
				const id = chat.id || ''
				let upsert = data.chatUpserts[id]
				if (id && !upsert) {
					upsert = data.historySets.chats[id]
					if (upsert) {
						logger.debug({ chatId: id }, 'absorbed chat upsert in chat set')
					}
				}

				if (upsert) {
					upsert = concatChats(upsert, chat)
				} else {
					upsert = chat
					data.chatUpserts[id] = upsert
				}

				absorbChatUpdate(data, upsert, logger)

				if (data.chatDeletes.has(id)) {
					data.chatDeletes.delete(id)
				}
			}

			break
		case 'chats.update':
			for (const update of eventData as ChatUpdate[]) {
				const chatId = update.id!
				const conditionMatches = evaluateChatUpdateConditional(update, data)
				if (conditionMatches) {
					delete update.conditional

					// if there is an existing upsert, merge the update into it
					const upsert = data.historySets.chats[chatId] || data.chatUpserts[chatId]
					if (upsert) {
						concatChats(upsert, update)
					} else {
						// merge the update into the existing update
						const chatUpdate = data.chatUpdates[chatId] || {}
						data.chatUpdates[chatId] = concatChats(chatUpdate, update)
					}
				} else if (conditionMatches === undefined) {
					// condition yet to be fulfilled
					data.chatUpdates[chatId] = update
				}
				// otherwise -- condition not met, update is invalid

				// if the chat has been updated
				// ignore any existing chat delete
				if (data.chatDeletes.has(chatId)) {
					data.chatDeletes.delete(chatId)
				}
			}

			break
		case 'chats.delete':
			for (const chatId of eventData as string[]) {
				if (!data.chatDeletes.has(chatId)) {
					data.chatDeletes.add(chatId)
				}

				// remove any prior updates & upserts
				if (data.chatUpdates[chatId]) {
					delete data.chatUpdates[chatId]
				}

				if (data.chatUpserts[chatId]) {
					delete data.chatUpserts[chatId]
				}

				if (data.historySets.chats[chatId]) {
					delete data.historySets.chats[chatId]
				}

				data.flushedHistoryChatTimestamps?.delete(chatId)
			}

			break
		case 'contacts.upsert':
			for (const contact of eventData as Contact[]) {
				let upsert = data.contactUpserts[contact.id]
				if (!upsert) {
					upsert = data.historySets.contacts[contact.id]
					if (upsert) {
						logger.debug({ contactId: contact.id }, 'absorbed contact upsert in contact set')
					}
				}

				if (upsert) {
					upsert = Object.assign(upsert, trimUndefined(contact))
				} else {
					upsert = contact
					data.contactUpserts[contact.id] = upsert
				}

				if (data.contactUpdates[contact.id]) {
					upsert = Object.assign(data.contactUpdates[contact.id]!, trimUndefined(contact)) as Contact
					delete data.contactUpdates[contact.id]
				}
			}

			break
		case 'contacts.update':
			const contactUpdates = eventData as BaileysEventMap['contacts.update']
			for (const update of contactUpdates) {
				const id = update.id!
				// merge into prior upsert
				const upsert = data.historySets.contacts[id] || data.contactUpserts[id]
				if (upsert) {
					Object.assign(upsert, update)
				} else {
					// merge into prior update
					const contactUpdate = data.contactUpdates[id] || {}
					data.contactUpdates[id] = Object.assign(contactUpdate, update)
				}
			}

			break
		case 'messages.upsert':
			const { messages, type } = eventData as BaileysEventMap['messages.upsert']
			for (const message of messages) {
				const key = stringifyMessageKey(message.key)
				let existing = data.messageUpserts[key]?.message
				if (!existing) {
					existing = data.historySets.messages[key]
					if (existing) {
						logger.debug({ messageId: key }, 'absorbed message upsert in message set')
					}
				}

				if (existing) {
					message.messageTimestamp = existing.messageTimestamp
				}

				if (data.messageUpdates[key]) {
					logger.debug('absorbed prior message update in message upsert')
					Object.assign(message, data.messageUpdates[key].update)
					delete data.messageUpdates[key]
				}

				if (data.historySets.messages[key]) {
					data.historySets.messages[key] = message
				} else {
					data.messageUpserts[key] = {
						message,
						type: type === 'notify' || data.messageUpserts[key]?.type === 'notify' ? 'notify' : type
					}
				}
			}

			break
		case 'messages.update':
			const msgUpdates = eventData as BaileysEventMap['messages.update']
			for (const { key, update } of msgUpdates) {
				const keyStr = stringifyMessageKey(key)
				const existing = data.historySets.messages[keyStr] || data.messageUpserts[keyStr]?.message
				if (existing) {
					Object.assign(existing, update)
					// if the message was received & read by us
					// the chat counter must have been incremented
					// so we need to decrement it
					if (update.status === WAMessageStatus.READ && !key.fromMe) {
						decrementChatReadCounterIfMsgDidUnread(existing)
					}
				} else {
					const msgUpdate = data.messageUpdates[keyStr] || { key, update: {} }
					Object.assign(msgUpdate.update, update)
					data.messageUpdates[keyStr] = msgUpdate
				}
			}

			break
		case 'messages.delete':
			const deleteData = eventData as BaileysEventMap['messages.delete']
			if ('keys' in deleteData) {
				const { keys } = deleteData
				for (const key of keys) {
					const keyStr = stringifyMessageKey(key)
					if (!data.messageDeletes[keyStr]) {
						data.messageDeletes[keyStr] = key
					}

					if (data.messageUpserts[keyStr]) {
						delete data.messageUpserts[keyStr]
					}

					if (data.messageUpdates[keyStr]) {
						delete data.messageUpdates[keyStr]
					}
				}
			} else {
				// TODO: add support
			}

			break
		case 'messages.reaction':
			const reactions = eventData as BaileysEventMap['messages.reaction']
			for (const { key, reaction } of reactions) {
				const keyStr = stringifyMessageKey(key)
				const existing = data.messageUpserts[keyStr]
				if (existing) {
					updateMessageWithReaction(existing.message, reaction)
				} else {
					data.messageReactions[keyStr] = data.messageReactions[keyStr] || { key, reactions: [] }
					updateMessageWithReaction(data.messageReactions[keyStr], reaction)
				}
			}

			break
		case 'message-receipt.update':
			const receipts = eventData as BaileysEventMap['message-receipt.update']
			for (const { key, receipt } of receipts) {
				const keyStr = stringifyMessageKey(key)
				const existing = data.messageUpserts[keyStr]
				if (existing) {
					updateMessageWithReceipt(existing.message, receipt)
				} else {
					data.messageReceipts[keyStr] = data.messageReceipts[keyStr] || { key, userReceipt: [] }
					updateMessageWithReceipt(data.messageReceipts[keyStr], receipt)
				}
			}

			break
		case 'groups.update':
			const groupUpdates = eventData as BaileysEventMap['groups.update']
			for (const update of groupUpdates) {
				const id = update.id!
				const groupUpdate = data.groupUpdates[id] || {}
				if (!data.groupUpdates[id]) {
					data.groupUpdates[id] = Object.assign(groupUpdate, update)
				}
			}

			break
		default:
			throw new Error(`"${event}" cannot be buffered`)
	}

	function decrementChatReadCounterIfMsgDidUnread(message: WAMessage) {
		// decrement chat unread counter
		// if the message has already been marked read by us
		const chatId = message.key.remoteJid!
		const chat = data.chatUpdates[chatId] || data.chatUpserts[chatId]
		if (
			isRealMessage(message) &&
			shouldIncrementChatUnread(message) &&
			typeof chat?.unreadCount === 'number' &&
			chat.unreadCount > 0
		) {
			logger.debug({ chatId: chat.id }, 'decrementing chat counter')
			chat.unreadCount -= 1
			if (chat.unreadCount === 0) {
				delete chat.unreadCount
			}
		}
	}
}

function consolidateEvents(data: BufferedEventData) {
	const map: BaileysEventData = {}

	if (!data.historySets.empty) {
		map['messaging-history.set'] = buildHistorySetEvent(data.historySets)
	}

	const chatUpsertList = Object.values(data.chatUpserts)
	if (chatUpsertList.length) {
		map['chats.upsert'] = chatUpsertList
	}

	const chatUpdateList = Object.values(data.chatUpdates)
	if (chatUpdateList.length) {
		map['chats.update'] = chatUpdateList
	}

	const chatDeleteList = Array.from(data.chatDeletes)
	if (chatDeleteList.length) {
		map['chats.delete'] = chatDeleteList
	}

	const messageUpsertList = Object.values(data.messageUpserts)
	if (messageUpsertList.length) {
		const type = messageUpsertList[0]!.type
		map['messages.upsert'] = {
			messages: messageUpsertList.map(m => m.message),
			type
		}
	}

	const messageUpdateList = Object.values(data.messageUpdates)
	if (messageUpdateList.length) {
		map['messages.update'] = messageUpdateList
	}

	const messageDeleteList = Object.values(data.messageDeletes)
	if (messageDeleteList.length) {
		map['messages.delete'] = { keys: messageDeleteList }
	}

	const messageReactionList = Object.values(data.messageReactions).flatMap(({ key, reactions }) =>
		reactions.flatMap(reaction => ({ key, reaction }))
	)
	if (messageReactionList.length) {
		map['messages.reaction'] = messageReactionList
	}

	const messageReceiptList = Object.values(data.messageReceipts).flatMap(({ key, userReceipt }) =>
		userReceipt.flatMap(receipt => ({ key, receipt }))
	)
	if (messageReceiptList.length) {
		map['message-receipt.update'] = messageReceiptList
	}

	const contactUpsertList = Object.values(data.contactUpserts)
	if (contactUpsertList.length) {
		map['contacts.upsert'] = contactUpsertList
	}

	const contactUpdateList = Object.values(data.contactUpdates)
	if (contactUpdateList.length) {
		map['contacts.update'] = contactUpdateList
	}

	const groupUpdateList = Object.values(data.groupUpdates)
	if (groupUpdateList.length) {
		map['groups.update'] = groupUpdateList
	}

	return map
}

function concatChats<C extends Partial<Chat>>(a: C, b: Partial<Chat>) {
	if (
		b.unreadCount === null && // neutralize unread counter
		a.unreadCount! < 0
	) {
		a.unreadCount = undefined
		b.unreadCount = undefined
	}

	if (typeof a.unreadCount === 'number' && typeof b.unreadCount === 'number') {
		b = { ...b }
		if (b.unreadCount! >= 0) {
			b.unreadCount = Math.max(b.unreadCount!, 0) + Math.max(a.unreadCount, 0)
		}
	}

	return Object.assign(a, b)
}

const stringifyMessageKey = (key: WAMessageKey) => `${key.remoteJid},${key.id},${key.fromMe ? '1' : '0'}`
