import { Boom } from '@hapi/boom'
import { proto } from '../../WAProto/index.js'
import type { WAMessage, WAMessageKey } from '../Types'
import type { SignalRepositoryWithLIDStore } from '../Types/Signal'
import {
	areJidsSameUser,
	type BinaryNode,
	isHostedLidUser,
	isHostedPnUser,
	isJidBroadcast,
	isJidGroup,
	isJidMetaAI,
	isJidNewsletter,
	isJidStatusBroadcast,
	isLidUser,
	isPnUser
	//	transferDevice
} from '../WABinary'
import { unpadRandomMax16 } from './generics'
import type { ILogger } from './logger'

export const getDecryptionJid = async (sender: string, repository: SignalRepositoryWithLIDStore): Promise<string> => {
	if (isLidUser(sender) || isHostedLidUser(sender)) {
		return sender
	}

	const mapped = await repository.lidMapping.getLIDForPN(sender)
	return mapped || sender
}

const storeMappingFromEnvelope = async (
	stanza: BinaryNode,
	sender: string,
	repository: SignalRepositoryWithLIDStore,
	decryptionJid: string,
	logger: ILogger
): Promise<void> => {
	// TODO: Handle hosted IDs
	const { senderAlt } = extractAddressingContext(stanza)

	if (senderAlt && isLidUser(senderAlt) && isPnUser(sender) && decryptionJid === sender) {
		try {
			await repository.lidMapping.storeLIDPNMappings([{ lid: senderAlt, pn: sender }])
			await repository.migrateSession(sender, senderAlt)
			logger.debug({ sender, senderAlt }, 'Stored LID mapping from envelope')
		} catch (error) {
			logger.warn({ sender, senderAlt, error }, 'Failed to store LID mapping')
		}
	}
}

export const NO_MESSAGE_FOUND_ERROR_TEXT = 'Message absent from node'
export const MISSING_KEYS_ERROR_TEXT = 'Key used already or never filled'
export const ACCOUNT_RESTRICTED_TEXT = 'Your account has been restricted'

// Retry configuration for failed decryption
export const DECRYPTION_RETRY_CONFIG = {
	maxRetries: 3,
	baseDelayMs: 100,
	sessionRecordErrors: ['No session record', 'SessionError: No session record']
}

/** NACK reason codes we send to the server (client → server) */
export const NACK_REASONS = {
	SenderReachoutTimelocked: 463,
	ParsingError: 487,
	UnrecognizedStanza: 488,
	UnrecognizedStanzaClass: 489,
	UnrecognizedStanzaType: 490,
	InvalidProtobuf: 491,
	InvalidHostedCompanionStanza: 493,
	MissingMessageSecret: 495,
	SignalErrorOldCounter: 496,
	MessageDeletedOnPeer: 499,
	UnhandledError: 500,
	UnsupportedAdminRevoke: 550,
	UnsupportedLIDGroup: 551,
	DBOperationFailed: 552
}

/**
 * Server-side error codes returned in ack stanzas (server → client) that we
 * currently have dedicated handlers for. Extend as more handlers are added.
 * Distinct from the client-side NackReason enum (WAWebCreateNackFromStanza).
 */
export const SERVER_ERROR_CODES = {
	/**
	 * 1:1 message missing privacy token (tctoken). Usually means the account is
	 * restricted: WhatsApp blocks starting new chats but preserves existing ones,
	 * since established chats already carry a tctoken.
	 */
	MessageAccountRestriction: '463',
	/** Stanza validation failure (SMAX_INVALID) — likely stale device session */
	SmaxInvalid: '479'
} as const

type MessageType =
	| 'chat'
	| 'peer_broadcast'
	| 'other_broadcast'
	| 'group'
	| 'direct_peer_status'
	| 'other_status'
	| 'newsletter'

export const extractAddressingContext = (stanza: BinaryNode) => {
	let senderAlt: string | undefined
	let recipientAlt: string | undefined

	const sender = stanza.attrs.participant || stanza.attrs.from
	const addressingMode = stanza.attrs.addressing_mode || (sender?.endsWith('lid') ? 'lid' : 'pn')

	if (addressingMode === 'lid') {
		// Message is LID-addressed: sender is LID, extract corresponding PN
		// without device data
		senderAlt = stanza.attrs.participant_pn || stanza.attrs.sender_pn || stanza.attrs.peer_recipient_pn
		recipientAlt = stanza.attrs.recipient_pn || stanza.attrs.peer_recipient_pn
		// with device data
		//if (sender && senderAlt) senderAlt = transferDevice(sender, senderAlt)
	} else {
		// Message is PN-addressed: sender is PN, extract corresponding LID
		// without device data
		senderAlt = stanza.attrs.participant_lid || stanza.attrs.sender_lid || stanza.attrs.peer_recipient_lid
		recipientAlt = stanza.attrs.recipient_lid || stanza.attrs.peer_recipient_lid

		//with device data
		//if (sender && senderAlt) senderAlt = transferDevice(sender, senderAlt)
	}

	return {
		addressingMode,
		senderAlt,
		recipientAlt
	}
}

const resolveBroadcastRoute = (
	from: string,
	participant: string | undefined,
	meId: string
): { msgType: MessageType; chatId: string; author: string; fromMe: boolean } => {
	if (!participant) {
		throw new Boom('No participant in group message')
	}

	const isParticipantMe = Boolean(areJidsSameUser(participant, meId))
	const msgType: MessageType = isJidStatusBroadcast(from)
		? isParticipantMe
			? 'direct_peer_status'
			: 'other_status'
		: isParticipantMe
			? 'peer_broadcast'
			: 'other_broadcast'
	return { msgType, chatId: from, author: participant, fromMe: isParticipantMe }
}

const resolveDecodedRoute = (
	stanza: BinaryNode,
	from: string,
	meId: string,
	meLid: string
): { msgType: MessageType; chatId: string; author: string; fromMe: boolean } => {
	const { participant, recipient } = stanza.attrs
	const isMeOrLid = (jid: string) => Boolean(areJidsSameUser(jid, meId) || areJidsSameUser(jid, meLid))

	if (isPnUser(from) || isLidUser(from) || isHostedLidUser(from) || isHostedPnUser(from)) {
		if (recipient && !isJidMetaAI(recipient)) {
			if (!isMeOrLid(from)) {
				throw new Boom('receipient present, but msg not from me', { data: stanza })
			}

			return { msgType: 'chat', chatId: recipient, author: from, fromMe: true }
		}

		return { msgType: 'chat', chatId: from, author: from, fromMe: isMeOrLid(from) }
	}

	if (isJidGroup(from)) {
		if (!participant) {
			throw new Boom('No participant in group message')
		}

		return { msgType: 'group', chatId: from, author: participant, fromMe: isMeOrLid(participant) }
	}

	if (isJidBroadcast(from)) {
		return resolveBroadcastRoute(from, participant, meId)
	}

	if (isJidNewsletter(from)) {
		return { msgType: 'newsletter', chatId: from, author: from, fromMe: isMeOrLid(from) }
	}

	throw new Boom('Unknown message type', { data: stanza })
}

/**
 * Decode the received node as a message.
 * @note this will only parse the message, not decrypt it
 */
export function decodeMessageNode(stanza: BinaryNode, meId: string, meLid: string) {
	const { id: msgId, from, participant, recipient } = stanza.attrs
	if (!msgId) {
		throw new Boom('Invalid message stanza: missing id attribute', { data: stanza })
	}

	if (!from) {
		throw new Boom('Invalid message stanza: missing from attribute', { data: stanza })
	}

	const addressingContext = extractAddressingContext(stanza)
	const { msgType, chatId, author, fromMe } = resolveDecodedRoute(stanza, from, meId, meLid)
	const isGroupChat = isJidGroup(chatId)
	const key: WAMessageKey = {
		remoteJid: chatId,
		remoteJidAlt: !isGroupChat
			? recipient && !isJidMetaAI(recipient)
				? addressingContext.recipientAlt
				: addressingContext.senderAlt
			: undefined,
		remoteJidUsername: !isGroupChat
			? stanza.attrs.peer_recipient_username || stanza.attrs.recipient_username
			: undefined,
		fromMe,
		id: msgId,
		participant,
		participantAlt: isGroupChat ? addressingContext.senderAlt : undefined,
		participantUsername: participant ? stanza.attrs.participant_username : undefined,
		addressingMode: addressingContext.addressingMode,
		...(msgType === 'newsletter' && stanza.attrs.server_id ? { server_id: stanza.attrs.server_id } : {})
	}
	const fullMessage: WAMessage = {
		key,
		category: stanza.attrs.category,
		messageTimestamp: +stanza.attrs.t!,
		pushName: stanza?.attrs?.notify,
		broadcast: isJidBroadcast(from),
		...(key.fromMe ? { status: proto.WebMessageInfo.Status.SERVER_ACK } : {})
	}

	return { fullMessage, author, sender: msgType === 'chat' ? author : chatId }
}

export const unwrapDeviceSentMessage = (decoded: proto.IMessage): proto.IMessage => {
	const outerCtx = decoded.messageContextInfo
	const innerMsg = decoded.deviceSentMessage?.message
	if (!innerMsg) {
		return decoded
	}

	const msg: proto.IMessage = innerMsg
	if (
		outerCtx?.messageSecret &&
		outerCtx.messageSecret.length > 0 &&
		(!msg.messageContextInfo?.messageSecret || msg.messageContextInfo.messageSecret.length === 0)
	) {
		msg.messageContextInfo = {
			...outerCtx,
			...(msg.messageContextInfo || {}),
			messageSecret: msg.messageContextInfo?.messageSecret?.length
				? msg.messageContextInfo.messageSecret
				: outerCtx.messageSecret
		}
	}

	return msg
}

const decryptE2EPayload = async (
	e2eType: string | undefined,
	content: Uint8Array,
	sender: string,
	author: string,
	decryptionJid: string,
	repository: SignalRepositoryWithLIDStore
): Promise<proto.IMessage> => {
	let msgBuffer: Uint8Array
	switch (e2eType) {
		case 'skmsg':
			msgBuffer = await repository.decryptGroupMessage({ group: sender, authorJid: author, msg: content })
			break
		case 'pkmsg':
		case 'msg':
			msgBuffer = await repository.decryptMessage({ jid: decryptionJid, type: e2eType, ciphertext: content })
			break
		case 'plaintext':
			msgBuffer = content
			break
		default:
			throw new Error(`Unknown e2e type: ${e2eType}`)
	}

	const decoded = proto.Message.decode(e2eType !== 'plaintext' ? unpadRandomMax16(msgBuffer) : msgBuffer)
	return unwrapDeviceSentMessage(decoded)
}

const decryptEncOrPlaintextNode = async (
	stanza: BinaryNode,
	child: BinaryNode,
	fullMessage: WAMessage,
	sender: string,
	author: string,
	repository: SignalRepositoryWithLIDStore,
	logger: ILogger
): Promise<void> => {
	const { tag, attrs } = child
	const content = child.content as Uint8Array
	const decryptionJid = await getDecryptionJid(author, repository)
	if (tag !== 'plaintext') {
		await storeMappingFromEnvelope(stanza, author, repository, decryptionJid, logger)
	}

	const e2eType = tag === 'plaintext' ? 'plaintext' : attrs.type
	try {
		const msg = await decryptE2EPayload(e2eType, content, sender, author, decryptionJid, repository)
		if (msg.senderKeyDistributionMessage) {
			try {
				await repository.processSenderKeyDistributionMessage({
					authorJid: author,
					item: msg.senderKeyDistributionMessage
				})
			} catch (err) {
				logger.error({ key: fullMessage.key, err }, 'failed to process sender key distribution message')
			}
		}

		if (fullMessage.message) {
			Object.assign(fullMessage.message, msg)
		} else {
			fullMessage.message = msg
		}
	} catch (err: unknown) {
		const errorContext = {
			key: fullMessage.key,
			err,
			messageType: e2eType,
			sender,
			author,
			isSessionRecordError: isSessionRecordError(err)
		}
		logger.error(errorContext, 'failed to decrypt message')
		fullMessage.messageStubType = proto.WebMessageInfo.StubType.CIPHERTEXT
		fullMessage.messageStubParameters = [(err as { message: { toString(): string } }).message.toString()]
	}
}

export const decryptMessageNode = (
	stanza: BinaryNode,
	meId: string,
	meLid: string,
	repository: SignalRepositoryWithLIDStore,
	logger: ILogger
) => {
	const { fullMessage, author, sender } = decodeMessageNode(stanza, meId, meLid)
	return {
		fullMessage,
		category: stanza.attrs.category,
		author,
		async decrypt() {
			let decryptables = 0
			if (Array.isArray(stanza.content)) {
				for (const child of stanza.content) {
					const { tag, attrs, content } = child
					if (tag === 'verified_name' && content instanceof Uint8Array) {
						const cert = proto.VerifiedNameCertificate.decode(content)
						const details = proto.VerifiedNameCertificate.Details.decode(cert.details!)
						fullMessage.verifiedBizName = details.verifiedName
					}

					if (tag === 'unavailable' && attrs.type === 'view_once') {
						fullMessage.key.isViewOnce = true // TODO: remove from here and add a STUB TYPE
					}

					if (attrs.count && tag === 'enc') {
						fullMessage.retryCount = Number(attrs.count)
					}

					if ((tag === 'enc' || tag === 'plaintext') && content instanceof Uint8Array) {
						decryptables += 1
						await decryptEncOrPlaintextNode(stanza, child, fullMessage, sender, author, repository, logger)
					}
				}
			}

			// if nothing was found to decrypt
			if (!decryptables && !fullMessage.key?.isViewOnce) {
				fullMessage.messageStubType = proto.WebMessageInfo.StubType.CIPHERTEXT
				fullMessage.messageStubParameters = [NO_MESSAGE_FOUND_ERROR_TEXT]
			}
		}
	}
}

/**
 * Utility function to check if an error is related to missing session record
 */
function isSessionRecordError(error: any): boolean {
	const errorMessage = error?.message || error?.toString() || ''
	return DECRYPTION_RETRY_CONFIG.sessionRecordErrors.some(errorPattern => errorMessage.includes(errorPattern))
}
