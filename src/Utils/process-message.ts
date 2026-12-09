import { Boom } from '@hapi/boom'
import { proto } from '../../WAProto/index.js'
import type {
	AuthenticationCreds,
	BaileysEventEmitter,
	CacheStore,
	Chat,
	GroupMetadata,
	GroupParticipant,
	LIDMapping,
	ParticipantAction,
	RequestJoinAction,
	RequestJoinMethod,
	SignalKeyStoreWithTransaction,
	SignalRepositoryWithLIDStore,
	SocketConfig,
	WAMessage,
	WAMessageKey
} from '../Types'
import { WAMessageStubType } from '../Types'
import { getContentType, normalizeMessageContent } from '../Utils/messages'
import {
	areJidsSameUser,
	isHostedLidUser,
	isHostedPnUser,
	isJidBroadcast,
	isJidStatusBroadcast,
	isLidUser,
	isPnUser,
	jidDecode,
	jidEncode,
	jidNormalizedUser
} from '../WABinary'
import { aesDecryptGCM, hmacSign } from './crypto'
import { buildEditAuthorCandidates, decryptMessageEdit } from './secret-edit'
import { getKeyAuthor, toNumber } from './generics'
import { downloadAndProcessHistorySyncNotification } from './history'
import type { ILogger } from './logger'
import { buildMergedTcTokenIndexWrite } from './tc-token-utils'

type ProcessMessageContext = {
	shouldProcessHistoryMsg: boolean
	placeholderResendCache?: CacheStore
	creds: AuthenticationCreds
	keyStore: SignalKeyStoreWithTransaction
	ev: BaileysEventEmitter
	logger?: ILogger
	options: RequestInit
	signalRepository: SignalRepositoryWithLIDStore
	getMessage: SocketConfig['getMessage']
	/**
	 * Optional getter for the per-socket `media_conn` CDN host. When
	 * provided, history-sync downloads route through it; otherwise they
	 * fall back to `DEF_MEDIA_HOST` and may 400 in regions WhatsApp
	 * shards to a non-default CDN.
	 */
	getMediaHost?: () => string
}

const REAL_MSG_STUB_TYPES = new Set([
	WAMessageStubType.CALL_MISSED_GROUP_VIDEO,
	WAMessageStubType.CALL_MISSED_GROUP_VOICE,
	WAMessageStubType.CALL_MISSED_VIDEO,
	WAMessageStubType.CALL_MISSED_VOICE
])

const REAL_MSG_REQ_ME_STUB_TYPES = new Set([WAMessageStubType.GROUP_PARTICIPANT_ADD])

export const parseStubParticipant = (raw: string): GroupParticipant | undefined => {
	if (raw && typeof raw === 'object' && !Array.isArray(raw)) {
		const obj = raw as Record<string, unknown>
		const fallbackId =
			typeof obj.id === 'string' && obj.id.trim()
				? obj.id
				: typeof obj.phoneNumber === 'string' && obj.phoneNumber.trim()
					? obj.phoneNumber
					: typeof obj.lid === 'string' && obj.lid.trim()
						? obj.lid
						: undefined
		return fallbackId ? ({ ...obj, id: fallbackId } as GroupParticipant) : undefined
	}

	if (typeof raw !== 'string') {
		return undefined
	}

	const trimmed = raw.trim()
	if (!trimmed) {
		return undefined
	}

	if (trimmed.startsWith('{')) {
		try {
			const parsed = JSON.parse(trimmed)
			if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
				const obj = parsed as Record<string, unknown>
				const fallbackId =
					typeof obj.id === 'string' && obj.id.trim()
						? obj.id
						: typeof obj.phoneNumber === 'string' && obj.phoneNumber.trim()
							? obj.phoneNumber
							: typeof obj.lid === 'string' && obj.lid.trim()
								? obj.lid
								: undefined
				if (fallbackId) {
					return { ...obj, id: fallbackId } as GroupParticipant
				}
			}
		} catch {
			return undefined
		}

		return undefined
	}

	if (trimmed.startsWith('"')) {
		try {
			const parsed = JSON.parse(trimmed)
			return typeof parsed === 'string' ? parseStubParticipant(parsed) : undefined
		} catch {
			return undefined
		}
	}

	if (/\s/.test(trimmed)) {
		return undefined
	}

	const decoded = jidDecode(trimmed)
	if (!decoded?.user || !decoded.server || decoded.server.includes('@')) {
		return undefined
	}

	return { id: trimmed }
}

const parseStubParticipants = (params: unknown[] | null | undefined): GroupParticipant[] => {
	if (!Array.isArray(params)) {
		return []
	}

	const result: GroupParticipant[] = []
	for (const entry of params) {
		const parsed = parseStubParticipant(entry as string)
		if (parsed) {
			result.push(parsed)
		}
	}

	return result
}

export type StubJoinRequestParticipant = {
	lid: string
	pn?: string
}

export const parseStubJoinRequestParticipant = (raw: unknown): StubJoinRequestParticipant | undefined => {
	if (raw && typeof raw === 'object' && !Array.isArray(raw)) {
		const obj = raw as Record<string, unknown>
		const rawLid = typeof obj.lid === 'string' && obj.lid.trim() ? obj.lid.trim() : undefined
		const rawPn =
			typeof obj.pn === 'string' && obj.pn.trim()
				? obj.pn.trim()
				: typeof obj.phoneNumber === 'string' && obj.phoneNumber.trim()
					? obj.phoneNumber.trim()
					: undefined
		const rawId = typeof obj.id === 'string' && obj.id.trim() ? obj.id.trim() : undefined

		const lid = rawLid || (rawId && (isLidUser(rawId) || isHostedLidUser(rawId)) ? rawId : undefined)
		const pn = rawPn || (rawId && (isPnUser(rawId) || isHostedPnUser(rawId)) ? rawId : undefined)
		const primary = lid || pn
		if (!primary) {
			return undefined
		}

		return pn ? { lid: primary, pn } : { lid: primary }
	}

	if (typeof raw !== 'string') {
		return undefined
	}

	const trimmed = raw.trim()
	if (!trimmed) {
		return undefined
	}

	if (trimmed.startsWith('{')) {
		try {
			const parsed = JSON.parse(trimmed)
			return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
				? parseStubJoinRequestParticipant(parsed)
				: undefined
		} catch {
			return undefined
		}
	}

	if (trimmed.startsWith('"')) {
		try {
			const parsed = JSON.parse(trimmed)
			return typeof parsed === 'string' ? parseStubJoinRequestParticipant(parsed) : undefined
		} catch {
			return undefined
		}
	}

	if (/\s/.test(trimmed)) {
		return undefined
	}

	const decoded = jidDecode(trimmed)
	if (!decoded?.user || !decoded.server || decoded.server.includes('@')) {
		return undefined
	}

	if (isLidUser(trimmed) || isHostedLidUser(trimmed)) {
		return { lid: trimmed }
	}

	if (isPnUser(trimmed) || isHostedPnUser(trimmed)) {
		return { lid: trimmed, pn: trimmed }
	}

	return undefined
}

async function storeTcTokensFromHistorySync(
	chats: Chat[],
	signalRepository: SignalRepositoryWithLIDStore,
	keyStore: SignalKeyStoreWithTransaction,
	logger?: ILogger,
	lidPnMappings?: LIDMapping[]
) {
	try {
		const pnToLid = new Map<string, string>()
		const recordMapping = (pn: string | null | undefined, lid: string | null | undefined) => {
			const pnNorm = jidNormalizedUser(pn ?? undefined)
			const lidNorm = jidNormalizedUser(lid ?? undefined)
			if ((isPnUser(pnNorm) || isHostedPnUser(pnNorm)) && (isLidUser(lidNorm) || isHostedLidUser(lidNorm))) {
				pnToLid.set(pnNorm, lidNorm)
			} else if ((isLidUser(pnNorm) || isHostedLidUser(pnNorm)) && (isPnUser(lidNorm) || isHostedPnUser(lidNorm))) {
				pnToLid.set(lidNorm, pnNorm)
			}
		}

		const lookupMappedLid = (pnJid: string): string | undefined =>
			pnToLid.get(pnJid) ??
			(isHostedPnUser(pnJid) ? pnToLid.get(`${jidDecode(pnJid)?.user}@s.whatsapp.net`) : undefined)

		for (const mapping of lidPnMappings || []) {
			recordMapping(mapping.pn, mapping.lid)
		}

		const pendingChats: {
			jid: string
			resolvedJid?: string
			token: Buffer
			ts: number
			senderTs?: number
		}[] = []
		const unresolvedPns = new Set<string>()

		for (const chat of chats) {
			const ts = chat.tcTokenTimestamp ? toNumber(chat.tcTokenTimestamp) : 0
			if (!chat.tcToken?.length || ts <= 0 || !chat.id) {
				continue
			}

			const jid = jidNormalizedUser(chat.id)
			if (!jid) {
				continue
			}

			let resolvedJid: string | undefined
			if (isLidUser(jid) || isHostedLidUser(jid)) {
				resolvedJid = jid
			} else if (isPnUser(jid) || isHostedPnUser(jid)) {
				const inlineLid = [chat.lidJid, chat.accountLid]
					.map(v => (v ? jidNormalizedUser(v) : ''))
					.find(v => isLidUser(v) || isHostedLidUser(v))
				if (inlineLid) {
					pnToLid.set(jid, inlineLid)
					unresolvedPns.delete(jid)
					resolvedJid = inlineLid
				} else {
					const mapped = lookupMappedLid(jid)
					if (mapped) {
						resolvedJid = mapped
					} else {
						unresolvedPns.add(jid)
					}
				}
			} else {
				resolvedJid = jid
			}

			pendingChats.push({
				jid,
				resolvedJid,
				token: Buffer.from(chat.tcToken),
				ts,
				senderTs: chat.tcTokenSenderTimestamp ? toNumber(chat.tcTokenSenderTimestamp) : undefined
			})
		}

		if (!pendingChats.length) {
			return
		}

		const failedPns = new Set<string>()
		if (unresolvedPns.size > 0) {
			const unresolvedList = [...unresolvedPns]
			const lidMapping = signalRepository.lidMapping
			if (typeof lidMapping?.getLIDsForPNs === 'function') {
				try {
					const mappings = await lidMapping.getLIDsForPNs(unresolvedList)
					for (const mapping of mappings || []) {
						recordMapping(mapping.pn, mapping.lid)
					}
				} catch (err) {
					logger?.warn({ err, count: unresolvedList.length }, 'failed to resolve tctoken jids from history sync')
					for (const pn of unresolvedList) {
						failedPns.add(pn)
					}
				}
			} else if (typeof lidMapping?.getLIDForPN === 'function') {
				for (let i = 0; i < unresolvedList.length; i++) {
					const pn = unresolvedList[i]!
					try {
						const lid = await lidMapping.getLIDForPN(pn)
						if (lid) {
							recordMapping(pn, lid)
						}
					} catch (err) {
						logger?.warn(
							{ err, chatId: pn, skippedRemaining: unresolvedList.length - i },
							'failed to resolve tctoken jid from history sync'
						)
						for (let j = i; j < unresolvedList.length; j++) {
							failedPns.add(unresolvedList[j]!)
						}

						break
					}
				}
			}
		}

		const candidates: { storageJid: string; token: Buffer; ts: number; senderTs?: number }[] = []
		for (const item of pendingChats) {
			if (item.resolvedJid) {
				candidates.push({
					storageJid: item.resolvedJid,
					token: item.token,
					ts: item.ts,
					senderTs: item.senderTs
				})
				continue
			}

			if (failedPns.has(item.jid)) {
				continue
			}

			const mapped = lookupMappedLid(item.jid)
			candidates.push({
				storageJid: mapped ?? item.jid,
				token: item.token,
				ts: item.ts,
				senderTs: item.senderTs
			})
		}

		if (!candidates.length) {
			return
		}

		const jids = candidates.map(c => c.storageJid)
		const existing = await keyStore.get('tctoken', jids)
		const entries: Record<string, { token: Buffer; timestamp?: string; senderTimestamp?: number }> = {}

		for (const c of candidates) {
			const existingEntry = entries[c.storageJid] ?? existing[c.storageJid]
			const existingTs = existingEntry?.timestamp ? Number(existingEntry.timestamp) : 0
			if (existingTs > 0 && existingTs >= c.ts) {
				continue
			}

			entries[c.storageJid] = {
				...existingEntry,
				token: c.token,
				timestamp: String(c.ts),
				...(c.senderTs !== undefined ? { senderTimestamp: c.senderTs } : {})
			}
		}

		if (Object.keys(entries).length) {
			logger?.debug({ count: Object.keys(entries).length }, 'storing tctokens from history sync')
			// Include updated __index so cross-session pruning picks these JIDs up.
			const indexWrite = await buildMergedTcTokenIndexWrite(keyStore, Object.keys(entries))
			await keyStore.set({ tctoken: { ...entries, ...indexWrite } })
		}
	} catch (err) {
		logger?.warn({ err }, 'failed to store tctokens from history sync')
	}
}

/** Cleans a received message to further processing */
export const cleanMessage = (message: WAMessage, meId: string, meLid: string) => {
	// ensure remoteJid and participant doesn't have device or agent in it
	if (isHostedPnUser(message.key.remoteJid!) || isHostedLidUser(message.key.remoteJid!)) {
		message.key.remoteJid = jidEncode(
			jidDecode(message.key?.remoteJid!)?.user!,
			isHostedPnUser(message.key.remoteJid!) ? 's.whatsapp.net' : 'lid'
		)
	} else {
		message.key.remoteJid = jidNormalizedUser(message.key.remoteJid!)
	}

	if (isHostedPnUser(message.key.participant!) || isHostedLidUser(message.key.participant!)) {
		message.key.participant = jidEncode(
			jidDecode(message.key.participant!)?.user!,
			isHostedPnUser(message.key.participant!) ? 's.whatsapp.net' : 'lid'
		)
	} else {
		message.key.participant = jidNormalizedUser(message.key.participant!)
	}

	if (message.key.remoteJidAlt) {
		message.key.remoteJidAlt = jidNormalizedUser(message.key.remoteJidAlt)
	}

	if (message.key.participantAlt) {
		message.key.participantAlt = jidNormalizedUser(message.key.participantAlt)
	}

	const content = normalizeMessageContent(message.message)
	// if the message has a reaction, ensure fromMe & remoteJid are from our perspective
	if (content?.reactionMessage) {
		normaliseKey(content.reactionMessage.key!)
	}

	if (content?.pollUpdateMessage) {
		normaliseKey(content.pollUpdateMessage.pollCreationMessageKey!)
	}

	function normaliseKey(msgKey: WAMessageKey) {
		// if the reaction is from another user
		// we've to correctly map the key to this user's perspective
		if (!message.key.fromMe) {
			// if the sender believed the message being reacted to is not from them
			// we've to correct the key to be from them, or some other participant
			msgKey.fromMe = !msgKey.fromMe
				? areJidsSameUser(msgKey.participant || msgKey.remoteJid!, meId) ||
					areJidsSameUser(msgKey.participant || msgKey.remoteJid!, meLid)
				: // if the message being reacted to, was from them
					// fromMe automatically becomes false
					false
			// set the remoteJid to being the same as the chat the message came from
			// TODO: investigate inconsistencies
			msgKey.remoteJid = message.key.remoteJid
			// set participant of the message
			msgKey.participant = msgKey.participant || message.key.participant
		}
	}
}

// TODO: target:audit AUDIT THIS FUNCTION AGAIN
export const isRealMessage = (message: WAMessage) => {
	const normalizedContent = normalizeMessageContent(message.message)
	const hasSomeContent = !!getContentType(normalizedContent)
	return (
		(!!normalizedContent ||
			REAL_MSG_STUB_TYPES.has(message.messageStubType!) ||
			REAL_MSG_REQ_ME_STUB_TYPES.has(message.messageStubType!)) &&
		hasSomeContent &&
		!normalizedContent?.protocolMessage &&
		!normalizedContent?.reactionMessage &&
		!normalizedContent?.pollUpdateMessage
	)
}

export const shouldIncrementChatUnread = (message: WAMessage) => !message.key.fromMe && !message.messageStubType

/**
 * Get the ID of the chat from the given key.
 * Typically -- that'll be the remoteJid, but for broadcasts, it'll be the participant
 */
export const getChatId = ({ remoteJid, participant, fromMe }: WAMessageKey): string => {
	if (!remoteJid) {
		throw new Boom('Cannot derive chat id: message key is missing remoteJid', {
			data: { remoteJid, participant, fromMe }
		})
	}

	if (isJidBroadcast(remoteJid) && !isJidStatusBroadcast(remoteJid) && !fromMe) {
		if (!participant) {
			throw new Boom('Cannot derive chat id: broadcast message key is missing participant', {
				data: { remoteJid, fromMe }
			})
		}

		return participant
	}

	return remoteJid
}

type PollContext = {
	/** normalised jid of the person that created the poll */
	pollCreatorJid: string
	/** ID of the poll creation message */
	pollMsgId: string
	/** poll creation message enc key */
	pollEncKey: Uint8Array
	/** jid of the person that voted */
	voterJid: string
}

type EventContext = {
	/** normalised jid of the person that created the event */
	eventCreatorJid: string
	/** ID of the event creation message */
	eventMsgId: string
	/** event creation message enc key */
	eventEncKey: Uint8Array
	/** jid of the person that responded */
	responderJid: string
}

/**
 * Decrypt a poll vote
 * @param vote encrypted vote
 * @param ctx additional info about the poll required for decryption
 * @returns list of SHA256 options
 */
export function decryptPollVote(
	{ encPayload, encIv }: proto.Message.IPollEncValue,
	{ pollCreatorJid, pollMsgId, pollEncKey, voterJid }: PollContext
) {
	const sign = Buffer.concat([
		toBinary(pollMsgId),
		toBinary(pollCreatorJid),
		toBinary(voterJid),
		toBinary('Poll Vote'),
		new Uint8Array([1])
	])

	const key0 = hmacSign(pollEncKey, new Uint8Array(32), 'sha256')
	const decKey = hmacSign(sign, key0, 'sha256')
	const aad = toBinary(`${pollMsgId}\u0000${voterJid}`)

	const decrypted = aesDecryptGCM(encPayload!, decKey, encIv!, aad)
	return proto.Message.PollVoteMessage.decode(decrypted)

	function toBinary(txt: string) {
		return Buffer.from(txt)
	}
}

/**
 * Decrypt an event response
 * @param response encrypted event response
 * @param ctx additional info about the event required for decryption
 * @returns event response message
 */
export function decryptEventResponse(
	{ encPayload, encIv }: proto.Message.IPollEncValue,
	{ eventCreatorJid, eventMsgId, eventEncKey, responderJid }: EventContext
) {
	const sign = Buffer.concat([
		toBinary(eventMsgId),
		toBinary(eventCreatorJid),
		toBinary(responderJid),
		toBinary('Event Response'),
		new Uint8Array([1])
	])

	const key0 = hmacSign(eventEncKey, new Uint8Array(32), 'sha256')
	const decKey = hmacSign(sign, key0, 'sha256')
	const aad = toBinary(`${eventMsgId}\u0000${responderJid}`)

	const decrypted = aesDecryptGCM(encPayload!, decKey, encIv!, aad)
	return proto.Message.EventResponseMessage.decode(decrypted)

	function toBinary(txt: string) {
		return Buffer.from(txt)
	}
}

const processMessage = async (
	message: WAMessage,
	{
		shouldProcessHistoryMsg,
		placeholderResendCache,
		ev,
		creds,
		signalRepository,
		keyStore,
		logger,
		options,
		getMessage,
		getMediaHost
	}: ProcessMessageContext
) => {
	const meId = creds.me!.id
	const { accountSettings } = creds

	const chat: Partial<Chat> = { id: jidNormalizedUser(getChatId(message.key)) }
	const isRealMsg = isRealMessage(message)

	if (isRealMsg) {
		chat.messages = [{ message }]
		chat.conversationTimestamp = toNumber(message.messageTimestamp)
		// only increment unread count if not CIPHERTEXT and from another person
		if (shouldIncrementChatUnread(message)) {
			chat.unreadCount = (chat.unreadCount || 0) + 1
		}
	}

	const content = normalizeMessageContent(message.message)

	// unarchive chat if it's a real message, or someone reacted to our message
	// and we've the unarchive chats setting on
	if ((isRealMsg || content?.reactionMessage?.key?.fromMe) && accountSettings?.unarchiveChats) {
		chat.archived = false
		chat.readOnly = false
	}

	const protocolMsg = content?.protocolMessage
	if (protocolMsg) {
		// Mirror whatsmeow's `handleProtocolMessage` guard, but applied only to
		// the protocol message types that originate from our own device — an
		// attacker could otherwise spoof any of these to manipulate local state.
		//
		// Self-only types (drop if `!fromMe`):
		//   - HISTORY_SYNC_NOTIFICATION                 (our phone driving history sync)
		//   - APP_STATE_SYNC_KEY_SHARE                  (key share between our devices)
		//   - LID_MIGRATION_MAPPING_SYNC                (server-initiated via our phone)
		//   - PEER_DATA_OPERATION_REQUEST_RESPONSE_MESSAGE (response from our phone to our PDO request)
		//
		// Cross-user types (must NOT be dropped — legitimately arrive from others):
		//   - REVOKE
		//   - MESSAGE_EDIT
		//   - EPHEMERAL_SETTING
		//   - GROUP_MEMBER_LABEL_CHANGE
		//
		// See https://github.com/tulir/whatsmeow/blob/8d3700152a/message.go#L842-L845
		// for the reference architecture — whatsmeow's `handleProtocolMessage`
		// only contains self-only types because edits are unwrapped from
		// `EditedMessage` BEFORE this dispatch and revokes aren't routed here.
		const SELF_ONLY_TYPES = new Set<proto.Message.ProtocolMessage.Type>([
			proto.Message.ProtocolMessage.Type.HISTORY_SYNC_NOTIFICATION,
			proto.Message.ProtocolMessage.Type.APP_STATE_SYNC_KEY_SHARE,
			proto.Message.ProtocolMessage.Type.LID_MIGRATION_MAPPING_SYNC,
			proto.Message.ProtocolMessage.Type.PEER_DATA_OPERATION_REQUEST_RESPONSE_MESSAGE
		])
		if (
			protocolMsg.type !== null &&
			protocolMsg.type !== undefined &&
			SELF_ONLY_TYPES.has(protocolMsg.type) &&
			!message.key.fromMe
		) {
			logger?.warn(
				{ msgId: message.key.id, type: protocolMsg.type, from: message.key.participant || message.key.remoteJid },
				'dropping spoofed self-only protocolMessage from non-self origin'
			)
			return
		}

		switch (protocolMsg.type) {
			case proto.Message.ProtocolMessage.Type.HISTORY_SYNC_NOTIFICATION:
				const histNotification = protocolMsg.historySyncNotification!
				const process = shouldProcessHistoryMsg
				const isLatest = !creds.processedHistoryMessages?.length

				logger?.info(
					{
						histNotification,
						process,
						id: message.key.id,
						isLatest
					},
					'got history notification'
				)

				if (process) {
					const data = await downloadAndProcessHistorySyncNotification(histNotification, options, logger, getMediaHost?.())

					if (data.lidPnMappings?.length) {
						logger?.debug({ count: data.lidPnMappings.length }, 'processing LID-PN mappings from history sync')
						await signalRepository.lidMapping
							.storeLIDPNMappings(data.lidPnMappings)
							.catch(err => logger?.warn({ err }, 'failed to store LID-PN mappings from history sync'))
					}

					await storeTcTokensFromHistorySync(data.chats, signalRepository, keyStore, logger, data.lidPnMappings)

					ev.emit('messaging-history.set', {
						...data,
						isLatest: histNotification.syncType !== proto.HistorySync.HistorySyncType.ON_DEMAND ? isLatest : undefined,
						chunkOrder: histNotification.chunkOrder,
						peerDataRequestSessionId: histNotification.peerDataRequestSessionId
					})

					if (histNotification.syncType !== proto.HistorySync.HistorySyncType.ON_DEMAND) {
						ev.emit('creds.update', {
							processedHistoryMessages: [
								...(creds.processedHistoryMessages || []),
								{ key: message.key, messageTimestamp: message.messageTimestamp }
							]
						})
					}
				}

				break
			case proto.Message.ProtocolMessage.Type.APP_STATE_SYNC_KEY_SHARE:
				const keys = protocolMsg.appStateSyncKeyShare!.keys
				if (keys?.length) {
					let newAppStateSyncKeyId = ''
					await keyStore.transaction(async () => {
						const newKeys: string[] = []
						for (const { keyData, keyId } of keys) {
							const strKeyId = Buffer.from(keyId!.keyId!).toString('base64')
							newKeys.push(strKeyId)

							await keyStore.set({ 'app-state-sync-key': { [strKeyId]: keyData! } })

							newAppStateSyncKeyId = strKeyId
						}

						logger?.info({ newAppStateSyncKeyId, newKeys }, 'injecting new app state sync keys')
					}, meId)

					ev.emit('creds.update', { myAppStateKeyId: newAppStateSyncKeyId })
				} else {
					logger?.info({ protocolMsg }, 'recv app state sync with 0 keys')
				}

				break
			case proto.Message.ProtocolMessage.Type.REVOKE:
				ev.emit('messages.update', [
					{
						key: {
							...message.key,
							id: protocolMsg.key!.id
						},
						update: { message: null, messageStubType: WAMessageStubType.REVOKE, key: message.key }
					}
				])
				break
			case proto.Message.ProtocolMessage.Type.EPHEMERAL_SETTING:
				Object.assign(chat, {
					ephemeralSettingTimestamp: toNumber(message.messageTimestamp),
					ephemeralExpiration: protocolMsg.ephemeralExpiration || null
				})
				break
			case proto.Message.ProtocolMessage.Type.PEER_DATA_OPERATION_REQUEST_RESPONSE_MESSAGE:
				const response = protocolMsg.peerDataOperationRequestResponseMessage!
				if (response) {
					// TODO: IMPLEMENT HISTORY SYNC ETC (sticker uploads etc.).
					const peerDataOperationResult = response.peerDataOperationResult || []
					for (const result of peerDataOperationResult) {
						const retryResponse = result?.placeholderMessageResendResponse
						//eslint-disable-next-line max-depth
						if (!retryResponse?.webMessageInfoBytes) {
							continue
						}

						//eslint-disable-next-line max-depth
						try {
							const webMessageInfo = proto.WebMessageInfo.decode(retryResponse.webMessageInfoBytes)
							const msgId = webMessageInfo.key?.id
							// Retrieve cached original message data (preserves LID details,
							// timestamps, etc. that the phone may omit in its PDO response)
							const cachedData = msgId ? await placeholderResendCache?.get<Partial<WAMessage> | true>(msgId) : undefined
							//eslint-disable-next-line max-depth
							if (msgId) {
								await placeholderResendCache?.del(msgId)
							}

							let finalMsg: WAMessage
							//eslint-disable-next-line max-depth
							if (cachedData && typeof cachedData === 'object') {
								// Apply decoded message content onto cached metadata (preserves LID etc.)
								cachedData.message = webMessageInfo.message
								//eslint-disable-next-line max-depth
								if (webMessageInfo.messageTimestamp) {
									cachedData.messageTimestamp = webMessageInfo.messageTimestamp
								}

								finalMsg = cachedData as WAMessage
							} else {
								finalMsg = webMessageInfo as WAMessage
							}

							logger?.debug({ msgId, requestId: response.stanzaId }, 'received placeholder resend')

							ev.emit('messages.upsert', {
								messages: [finalMsg],
								type: 'notify',
								requestId: response.stanzaId!
							})
						} catch (err) {
							logger?.warn({ err, stanzaId: response.stanzaId }, 'failed to decode placeholder resend response')
						}
					}
				}

				break
			case proto.Message.ProtocolMessage.Type.MESSAGE_EDIT:
				ev.emit('messages.update', [
					{
						// flip the sender / fromMe properties because they're in the perspective of the sender
						key: { ...message.key, id: protocolMsg.key?.id },
						update: {
							message: {
								editedMessage: {
									message: protocolMsg.editedMessage
								}
							},
							messageTimestamp: protocolMsg.timestampMs
								? Math.floor(toNumber(protocolMsg.timestampMs) / 1000)
								: message.messageTimestamp
						}
					}
				])
				break
			case proto.Message.ProtocolMessage.Type.GROUP_MEMBER_LABEL_CHANGE:
				const labelAssociationMsg = protocolMsg.memberLabel
				if (labelAssociationMsg?.label) {
					ev.emit('group.member-tag.update', {
						groupId: chat.id!,
						label: labelAssociationMsg.label,
						participant: message.key.participant!,
						participantAlt: message.key.participantAlt!,
						messageTimestamp: Number(message.messageTimestamp)
					})
				}

				break
			case proto.Message.ProtocolMessage.Type.LID_MIGRATION_MAPPING_SYNC:
				const encodedPayload = protocolMsg.lidMigrationMappingSyncMessage?.encodedMappingPayload!
				const { pnToLidMappings, chatDbMigrationTimestamp } =
					proto.LIDMigrationMappingSyncPayload.decode(encodedPayload)
				logger?.debug({ pnToLidMappings, chatDbMigrationTimestamp }, 'got lid mappings and chat db migration timestamp')
				const pairs = []
				for (const { pn, latestLid, assignedLid } of pnToLidMappings) {
					const lid = latestLid || assignedLid
					pairs.push({ lid: `${lid}@lid`, pn: `${pn}@s.whatsapp.net` })
				}

				await signalRepository.lidMapping.storeLIDPNMappings(pairs)
				if (pairs.length) {
					for (const { pn, lid } of pairs) {
						await signalRepository.migrateSession(pn, lid)
					}
				}
		}
	} else if (content?.reactionMessage) {
		const reaction: proto.IReaction = {
			...content.reactionMessage,
			key: message.key
		}
		ev.emit('messages.reaction', [
			{
				reaction,
				key: content.reactionMessage?.key!
			}
		])
	} else if (content?.encEventResponseMessage) {
		const encEventResponse = content.encEventResponseMessage
		const creationMsgKey = encEventResponse.eventCreationMessageKey!

		// we need to fetch the event creation message to get the event enc key
		const eventMsg = await getMessage(creationMsgKey)
		if (eventMsg) {
			try {
				const meIdNormalised = jidNormalizedUser(meId)

				// all jids need to be PN
				const eventCreatorKey = creationMsgKey.participant || creationMsgKey.remoteJid!
				const eventCreatorPn = isLidUser(eventCreatorKey)
					? await signalRepository.lidMapping.getPNForLID(eventCreatorKey)
					: eventCreatorKey
				const eventCreatorJid = getKeyAuthor(
					{ remoteJid: jidNormalizedUser(eventCreatorPn!), fromMe: meIdNormalised === eventCreatorPn },
					meIdNormalised
				)

				const responderJid = getKeyAuthor(message.key, meIdNormalised)
				const eventEncKey = eventMsg?.messageContextInfo?.messageSecret

				if (!eventEncKey) {
					logger?.warn({ creationMsgKey }, 'event response: missing messageSecret for decryption')
				} else {
					const responseMsg = decryptEventResponse(encEventResponse, {
						eventEncKey,
						eventCreatorJid,
						eventMsgId: creationMsgKey.id!,
						responderJid
					})

					const eventResponse = {
						eventResponseMessageKey: message.key,
						senderTimestampMs: responseMsg.timestampMs!,
						response: responseMsg
					}

					ev.emit('messages.update', [
						{
							key: creationMsgKey,
							update: {
								eventResponses: [eventResponse]
							}
						}
					])
				}
			} catch (err) {
				logger?.warn({ err, creationMsgKey }, 'failed to decrypt event response')
			}
		} else {
			logger?.warn({ creationMsgKey }, 'event creation message not found, cannot decrypt response')
		}
	} else if (
		content?.secretEncryptedMessage?.secretEncType ===
		proto.Message.SecretEncryptedMessage.SecretEncType.MESSAGE_EDIT
	) {
		// WhatsApp can deliver a message edit as an encrypted `secretEncryptedMessage`.
		// Decrypt with the ORIGINAL (target) message's messageSecret and re-emit it as
		// the legacy `messages.update` edit shape so existing edit handling applies.
		const sec = content.secretEncryptedMessage
		const targetKey = sec.targetMessageKey
		if (targetKey?.id) {
			const targetMsg = await getMessage(targetKey)
			if (!targetMsg) {
				logger?.warn({ targetKey }, 'secret message edit: target message not found, cannot decrypt')
			} else {
				try {
					const meIdNormalised = jidNormalizedUser(meId)
					const meLid = creds.me?.lid
						? jidNormalizedUser(creds.me.lid)
						: undefined
					// Self-edit: creator == editor == the edit sender. Whatsmeow signs
					// with the sender's ToNonAD jid AS-IS (LID stays LID). Offer the
					// available candidates; AES-GCM's auth tag selects the right one.
					const authorCandidates = buildEditAuthorCandidates(message.key, {
						meLid,
						meId: meIdNormalised
					})
					const editEncKey = targetMsg?.messageContextInfo?.messageSecret
					if (!editEncKey) {
						logger?.warn({ targetKey }, 'secret message edit: missing messageSecret for decryption')
					} else {
						const res = decryptMessageEdit(sec, {
							editEncKey,
							editMsgId: targetKey.id,
							authorCandidates
						})
						if (!res) {
							logger?.warn(
								{ targetKey, authorCandidates },
								'secret message edit: could not decrypt (no author candidate authenticated)'
							)
						} else {
							logger?.info(
								{ targetKey, author: res.author },
								'secret message edit: decrypted, emitting messages.update'
							)
							ev.emit('messages.update', [
								{
									key: { ...message.key, id: targetKey.id },
									update: {
										message: { editedMessage: { message: res.message } },
										messageTimestamp: message.messageTimestamp
									}
								}
							])
						}
					}
				} catch (err) {
					logger?.warn({ err, targetKey }, 'failed to decrypt secret message edit')
				}
			}
		}
	} else if (message.messageStubType) {
		const jid = message.key?.remoteJid!
		//let actor = whatsappID (message.participant)
		let participants: GroupParticipant[]
		const emitParticipantsUpdate = (action: ParticipantAction) =>
			ev.emit('group-participants.update', {
				id: jid,
				author: message.key.participant!,
				authorPn: message.key.participantAlt!,
				authorUsername: message.key.participantUsername!,
				participants,
				action
			})
		const emitGroupUpdate = (update: Partial<GroupMetadata>) => {
			ev.emit('groups.update', [
				{
					id: jid,
					...update,
					author: message.key.participant ?? undefined,
					authorPn: message.key.participantAlt,
					authorUsername: message.key.participantUsername
				}
			])
		}

		const emitGroupRequestJoin = (
			participant: StubJoinRequestParticipant,
			action: RequestJoinAction,
			method: RequestJoinMethod
		) => {
			ev.emit('group.join-request', {
				id: jid,
				author: message.key.participant!,
				authorPn: message.key.participantAlt!,
				authorUsername: message.key.participantUsername!,
				participant: participant.lid,
				participantPn: participant.pn,
				action,
				method: method!
			})
		}

		const participantsIncludesMe = () => participants.find(jid => areJidsSameUser(meId, jid.phoneNumber)) // ADD SUPPORT FOR LID

		switch (message.messageStubType) {
			case WAMessageStubType.GROUP_PARTICIPANT_CHANGE_NUMBER:
				participants = parseStubParticipants(message.messageStubParameters)
				emitParticipantsUpdate('modify')
				break
			case WAMessageStubType.GROUP_PARTICIPANT_LEAVE:
			case WAMessageStubType.GROUP_PARTICIPANT_REMOVE:
				participants = parseStubParticipants(message.messageStubParameters)
				emitParticipantsUpdate('remove')
				// mark the chat read only if you left the group
				if (participantsIncludesMe()) {
					chat.readOnly = true
				}

				break
			case WAMessageStubType.GROUP_PARTICIPANT_ADD:
			case WAMessageStubType.GROUP_PARTICIPANT_INVITE:
			case WAMessageStubType.GROUP_PARTICIPANT_ADD_REQUEST_JOIN:
				participants = parseStubParticipants(message.messageStubParameters)
				if (participantsIncludesMe()) {
					chat.readOnly = false
				}

				emitParticipantsUpdate('add')
				break
			case WAMessageStubType.GROUP_PARTICIPANT_DEMOTE:
				participants = parseStubParticipants(message.messageStubParameters)
				emitParticipantsUpdate('demote')
				break
			case WAMessageStubType.GROUP_PARTICIPANT_PROMOTE:
				participants = parseStubParticipants(message.messageStubParameters)
				emitParticipantsUpdate('promote')
				break
			case WAMessageStubType.GROUP_CHANGE_ANNOUNCE:
				const announceValue = message.messageStubParameters?.[0]
				emitGroupUpdate({ announce: announceValue === 'true' || announceValue === 'on' })
				break
			case WAMessageStubType.GROUP_CHANGE_RESTRICT:
				const restrictValue = message.messageStubParameters?.[0]
				emitGroupUpdate({ restrict: restrictValue === 'true' || restrictValue === 'on' })
				break
			case WAMessageStubType.GROUP_CHANGE_SUBJECT:
				const name = message.messageStubParameters?.[0]
				chat.name = name
				emitGroupUpdate({ subject: name })
				break
			case WAMessageStubType.GROUP_CHANGE_DESCRIPTION:
				const description = message.messageStubParameters?.[0]
				chat.description = description
				emitGroupUpdate({ desc: description })
				break
			case WAMessageStubType.GROUP_CHANGE_INVITE_LINK:
				const code = message.messageStubParameters?.[0]
				emitGroupUpdate({ inviteCode: code })
				break
			case WAMessageStubType.GROUP_MEMBER_ADD_MODE:
				const memberAddValue = message.messageStubParameters?.[0]
				emitGroupUpdate({ memberAddMode: memberAddValue === 'all_member_add' })
				break
			case WAMessageStubType.GROUP_MEMBERSHIP_JOIN_APPROVAL_MODE:
				const approvalMode = message.messageStubParameters?.[0]
				emitGroupUpdate({ joinApprovalMode: approvalMode === 'on' })
				break
			case WAMessageStubType.GROUP_MEMBERSHIP_JOIN_APPROVAL_REQUEST_NON_ADMIN_ADD: { // TODO: Add other events
				const participant = parseStubJoinRequestParticipant(message.messageStubParameters?.[0])
				if (participant) {
					const action = message.messageStubParameters?.[1] as RequestJoinAction
					const method = message.messageStubParameters?.[2] as RequestJoinMethod
					emitGroupRequestJoin(participant, action, method)
				}

				break
			}
		}
	} /*  else if(content?.pollUpdateMessage) {
		const creationMsgKey = content.pollUpdateMessage.pollCreationMessageKey!
		// we need to fetch the poll creation message to get the poll enc key
		// TODO: make standalone, remove getMessage reference
		// TODO: Remove entirely
		const pollMsg = await getMessage(creationMsgKey)
		if(pollMsg) {
			const meIdNormalised = jidNormalizedUser(meId)
			const pollCreatorJid = getKeyAuthor(creationMsgKey, meIdNormalised)
			const voterJid = getKeyAuthor(message.key, meIdNormalised)
			const pollEncKey = pollMsg.messageContextInfo?.messageSecret!

			try {
				const voteMsg = decryptPollVote(
					content.pollUpdateMessage.vote!,
					{
						pollEncKey,
						pollCreatorJid,
						pollMsgId: creationMsgKey.id!,
						voterJid,
					}
				)
				ev.emit('messages.update', [
					{
						key: creationMsgKey,
						update: {
							pollUpdates: [
								{
									pollUpdateMessageKey: message.key,
									vote: voteMsg,
									senderTimestampMs: (content.pollUpdateMessage.senderTimestampMs! as Long).toNumber(),
								}
							]
						}
					}
				])
			} catch(err) {
				logger?.warn(
					{ err, creationMsgKey },
					'failed to decrypt poll vote'
				)
			}
		} else {
			logger?.warn(
				{ creationMsgKey },
				'poll creation message not found, cannot decrypt update'
			)
		}
		} */

	if (Object.keys(chat).length > 1) {
		ev.emit('chats.update', [chat])
	}
}

export const resolveSenderReceiptParticipant = (author: string | undefined, altJid: string | undefined): string | undefined => {
	if (author && isLidUser(author) && jidDecode(author)?.device === undefined) {
		if (altJid) {
			const altDevice = jidDecode(altJid)?.device
			if (typeof altDevice === 'number') {
				return jidEncode(jidDecode(author)!.user, 'lid', altDevice)
			}
		}
	}
	return author
}

export default processMessage
