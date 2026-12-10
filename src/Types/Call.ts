import type { proto } from '../../WAProto/index.js'

export type WACallUpdateType =
	| 'offer'
	| 'ringing'
	| 'preaccept'
	| 'transport'
	| 'relaylatency'
	| 'timeout'
	| 'reject'
	| 'accept'
	| 'terminate'

export type WACallEvent = {
	chatId: string
	from: string
	callerPn?: string
	isGroup?: boolean
	groupJid?: string
	id: string
	date: Date
	isVideo?: boolean
	status: WACallUpdateType
	offline: boolean
	latencyMs?: number
	reason?: string
}

export type WACallLogEvent = {
	record: proto.ICallLogRecord
	index: string[]
	isInitialSync: boolean
	fromSnapshot: boolean
}
