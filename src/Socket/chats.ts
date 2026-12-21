import { Boom } from '@hapi/boom'
import { proto } from '../../WAProto/index.js'
import { DEFAULT_CACHE_TTLS, HISTORY_SYNC_PAUSED_TIMEOUT_MS, PROCESSABLE_HISTORY_TYPES } from '../Defaults'
import type {
	BotListInfo,
	CacheStore,
	ChatModification,
	ChatMutation,
	LTHashState,
	MessageUpsertType,
	PresenceData,
	SocketConfig,
	WABusinessHoursConfig,
	WABusinessProfile,
	WAMediaUpload,
	WAMessage,
	WAPatchCreate,
	WAPatchName,
	WAPresence,
	WAPrivacyCallValue,
	WAPrivacyGroupAddValue,
	WAPrivacyMessagesValue,
	WAPrivacyOnlineValue,
	WAPrivacyValue,
	WAReadReceiptsValue
} from '../Types'
import { ALL_WA_PATCH_NAMES } from '../Types'
import type { QuickReplyAction } from '../Types/Bussines.js'
import type { LabelActionBody } from '../Types/Label'
import { SyncState } from '../Types/State'
import {
	chatModificationToAppPatch,
	type ChatMutationMap,
	decodePatches,
	decodeSyncdSnapshot,
	encodeSyncdPatch,
	ensureLTHashStateVersion,
	extractSyncdPatches,
	generateProfilePicture,
	getHistoryMsg,
	isAppStateSyncIrrecoverable,
	isMissingKeyError,
	MAX_SYNC_ATTEMPTS,
	newLTHashState,
	processSyncAction,
	SimpleTTLLRUCache
} from '../Utils'
import { makeKeyedMutex, makeMutex } from '../Utils/make-mutex'
import processMessage from '../Utils/process-message'
import { buildTcTokenFromJid } from '../Utils/tc-token-utils'
import {
	type BinaryNode,
	getBinaryNodeChild,
	getBinaryNodeChildren,
	isHostedLidUser,
	isHostedPnUser,
	isLidUser,
	isPnUser,
	jidDecode,
	jidNormalizedUser,
	reduceBinaryNodeToDictionary,
	S_WHATSAPP_NET
} from '../WABinary'
import { USyncQuery, USyncUser } from '../WAUSync'
import { makeSocket } from './socket.js'

export const buildProfilePictureQueryContent = (
	type: 'preview' | 'image',
	tcTokenContent?: BinaryNode[]
): BinaryNode[] => {
	const picture: BinaryNode = { tag: 'picture', attrs: { type, query: 'url' } }
	if (tcTokenContent?.length) {
		picture.content = tcTokenContent
	}

	return [picture]
}

/** Cooldown (1h) before retrying a syncd collection parked on a missing app-state-sync-key. */
export const BLOCKED_COLLECTION_COOLDOWN_MS = 60 * 60 * 1000
/** Minimum interval (15m) between peer APP_STATE_SYNC_KEY_REQUEST messages for the same keyId. */
export const APP_STATE_KEY_REQUEST_COOLDOWN_MS = 15 * 60 * 1000
/** Bounded per-socket LRU capacity for rate-limiting missing app-state-sync-key peer requests. */
export const MAX_TRACKED_APP_STATE_KEY_REQUESTS = 256

export type BlockedAppStateCollection = {
	blockedUntil: number
	missingKeyIds: Set<string>
}

export type AppStateSyncKeyRequester = (keyIds: string[]) => Promise<string | undefined>

const MISSING_KEY_ID_REGEX = /key\s*\(?["']([A-Za-z0-9+/=_-]+)["']\)?/i

export const extractMissingAppStateKeyId = (error: unknown, trackedKeyId?: string): string | undefined => {
	if (trackedKeyId) {
		return trackedKeyId
	}

	if (typeof error === 'object' && error !== null) {
		const dataKeyId = (error as { data?: { keyId?: unknown } }).data?.keyId
		if (typeof dataKeyId === 'string' && dataKeyId.length > 0) {
			return dataKeyId
		}

		const message = (error as { message?: unknown }).message
		if (typeof message === 'string') {
			return MISSING_KEY_ID_REGEX.exec(message)?.[1]
		}
	}

	return undefined
}

export const makeChatsSocket = (config: SocketConfig) => {
	const {
		logger,
		markOnlineOnConnect,
		fireInitQueries,
		appStateMacVerification,
		shouldIgnoreJid,
		shouldSyncHistoryMessage,
		getMessage
	} = config
	const sock = makeSocket(config)
	const {
		ev,
		ws,
		authState,
		generateMessageTag,
		sendNode,
		query,
		signalRepository,
		onUnexpectedError,
		sendUnifiedSession,
		registerSocketEndHandler,
		getMediaHost
	} = sock

	const getLIDForPN = signalRepository.lidMapping.getLIDForPN.bind(signalRepository.lidMapping)

	let privacySettings: { [_: string]: string } | undefined

	/** Server-assigned AB props for protocol behavior. */
	const serverProps = {
		/** AB prop 10518: gate tctoken on 1:1 messages. Default true (safe: avoids 463). */
		privacyTokenOn1to1: true,
		/** AB prop 9666: gate tctoken on profile picture IQs. WA Web default: true. */
		profilePicPrivacyToken: true,
		/** AB prop 14303: issue tctokens to LID instead of PN. WA Web default: false. */
		lidTrustedTokenIssueToLid: false
	}

	let syncState: SyncState = SyncState.Connecting

	/** this mutex ensures that messages are processed in order */
	const messageMutex = makeKeyedMutex()

	/** this mutex ensures that receipts are processed in order */
	const receiptMutex = makeKeyedMutex()

	/** this mutex ensures that app state patches are processed in order */
	const appStatePatchMutex = makeKeyedMutex()

	/** this mutex ensures that notifications are processed in order */
	const notificationMutex = makeMutex()

	// Timeout for AwaitingInitialSync state
	let awaitingSyncTimeout: NodeJS.Timeout | undefined

	// In-memory history sync completion tracking (resets on reconnection)
	const historySyncStatus = {
		initialBootstrapComplete: false,
		recentSyncComplete: false
	}
	let historySyncPausedTimeout: NodeJS.Timeout | undefined

	// Collections blocked on missing app state sync keys (mirrors WA Web's "Blocked" state)
	// with a bounded cooldown to stop runaway server_sync full-snapshot loops.
	// Immediately unblocked when a matching key arrives via APP_STATE_SYNC_KEY_SHARE.
	const blockedCollections = new Map<WAPatchName, BlockedAppStateCollection>()
	const requestedAppStateSyncKeys = new SimpleTTLLRUCache<boolean>({
		max: MAX_TRACKED_APP_STATE_KEY_REQUESTS,
		ttlMs: APP_STATE_KEY_REQUEST_COOLDOWN_MS
	})
	let appStateSyncKeyRequester: AppStateSyncKeyRequester | undefined

	const registerAppStateSyncKeyRequester = (requester: AppStateSyncKeyRequester) => {
		appStateSyncKeyRequester = requester
	}

	const isAppStateCollectionBlocked = (name: WAPatchName): boolean => {
		const entry = blockedCollections.get(name)
		if (!entry) {
			return false
		}

		if (Date.now() >= entry.blockedUntil) {
			blockedCollections.delete(name)
			return false
		}

		return true
	}

	const requestAppStateSyncKeys = async (keyIds: readonly string[]): Promise<string | undefined> => {
		if (!appStateSyncKeyRequester || !authState.creds.me?.id) {
			return undefined
		}

		const freshKeyIds: string[] = []
		const seen = new Set<string>()
		for (const id of keyIds) {
			if (!id || seen.has(id) || requestedAppStateSyncKeys.has(id)) {
				continue
			}

			if (Buffer.from(id, 'base64').byteLength === 0) {
				continue
			}

			seen.add(id)
			freshKeyIds.push(id)
		}

		if (freshKeyIds.length === 0) {
			logger.debug({ keyIds }, 'app state sync key request suppressed by cooldown')
			return undefined
		}

		for (const id of freshKeyIds) {
			requestedAppStateSyncKeys.set(id, true)
		}

		return appStateSyncKeyRequester(freshKeyIds)
	}

	const placeholderResendCache: CacheStore =
		config.placeholderResendCache ||
		new SimpleTTLLRUCache({
			max: 5000, // Limit to 5k placeholder entries to prevent memory leak
			ttlMs: DEFAULT_CACHE_TTLS.MSG_RETRY * 1000 // 1 hour
		})

	/** helper function to fetch the given app state sync key */
	const getAppStateSyncKey = async (keyId: string) => {
		const { [keyId]: key } = await authState.keys.get('app-state-sync-key', [keyId])
		return key
	}

	const fetchPrivacySettings = async (force = false) => {
		if (!privacySettings || force) {
			const { content } = await query({
				tag: 'iq',
				attrs: {
					xmlns: 'privacy',
					to: S_WHATSAPP_NET,
					type: 'get'
				},
				content: [{ tag: 'privacy', attrs: {} }]
			})
			privacySettings = reduceBinaryNodeToDictionary(content?.[0] as BinaryNode, 'category')
		}

		return privacySettings
	}

	/** helper function to run a privacy IQ query */
	const privacyQuery = async (name: string, value: string) => {
		await query({
			tag: 'iq',
			attrs: {
				xmlns: 'privacy',
				to: S_WHATSAPP_NET,
				type: 'set'
			},
			content: [
				{
					tag: 'privacy',
					attrs: {},
					content: [
						{
							tag: 'category',
							attrs: { name, value }
						}
					]
				}
			]
		})
	}

	const updateMessagesPrivacy = async (value: WAPrivacyMessagesValue) => {
		await privacyQuery('messages', value)
	}

	const updateCallPrivacy = async (value: WAPrivacyCallValue) => {
		await privacyQuery('calladd', value)
	}

	const updateLastSeenPrivacy = async (value: WAPrivacyValue) => {
		await privacyQuery('last', value)
	}

	const updateOnlinePrivacy = async (value: WAPrivacyOnlineValue) => {
		await privacyQuery('online', value)
	}

	const updateProfilePicturePrivacy = async (value: WAPrivacyValue) => {
		await privacyQuery('profile', value)
	}

	const updateStatusPrivacy = async (value: WAPrivacyValue) => {
		await privacyQuery('status', value)
	}

	const updateReadReceiptsPrivacy = async (value: WAReadReceiptsValue) => {
		await privacyQuery('readreceipts', value)
	}

	const updateGroupsAddPrivacy = async (value: WAPrivacyGroupAddValue) => {
		await privacyQuery('groupadd', value)
	}

	const updateDefaultDisappearingMode = async (duration: number) => {
		await query({
			tag: 'iq',
			attrs: {
				xmlns: 'disappearing_mode',
				to: S_WHATSAPP_NET,
				type: 'set'
			},
			content: [
				{
					tag: 'disappearing_mode',
					attrs: {
						duration: duration.toString()
					}
				}
			]
		})
	}

	const getBotListV2 = async () => {
		const resp = await query({
			tag: 'iq',
			attrs: {
				xmlns: 'bot',
				to: S_WHATSAPP_NET,
				type: 'get'
			},
			content: [
				{
					tag: 'bot',
					attrs: {
						v: '2'
					}
				}
			]
		})

		const botNode = getBinaryNodeChild(resp, 'bot')

		const botList: BotListInfo[] = []
		for (const section of getBinaryNodeChildren(botNode, 'section')) {
			if (section.attrs.type === 'all') {
				for (const bot of getBinaryNodeChildren(section, 'bot')) {
					botList.push({
						jid: bot.attrs.jid!,
						personaId: bot.attrs['persona_id']!
					})
				}
			}
		}

		return botList
	}

	const fetchStatus = async (...jids: string[]) => {
		const usyncQuery = new USyncQuery().withStatusProtocol()

		for (const jid of jids) {
			usyncQuery.withUser(new USyncUser().withId(jid))
		}

		const result = await sock.executeUSyncQuery(usyncQuery)
		if (result) {
			return result.list
		}
	}

	const fetchDisappearingDuration = async (...jids: string[]) => {
		const usyncQuery = new USyncQuery().withDisappearingModeProtocol()

		for (const jid of jids) {
			usyncQuery.withUser(new USyncUser().withId(jid))
		}

		const result = await sock.executeUSyncQuery(usyncQuery)
		if (result) {
			return result.list
		}
	}

	/** update the profile picture for yourself or a group */
	const updateProfilePicture = async (
		jid: string,
		content: WAMediaUpload,
		dimensions?: { width: number; height: number }
	) => {
		let targetJid
		if (!jid) {
			throw new Boom(
				'Illegal no-jid profile update. Please specify either your ID or the ID of the chat you wish to update'
			)
		}

		if (jidNormalizedUser(jid) !== jidNormalizedUser(authState.creds.me!.id)) {
			targetJid = jidNormalizedUser(jid) // in case it is someone other than us
		} else {
			targetJid = undefined
		}

		const { img } = await generateProfilePicture(content, dimensions)
		await query({
			tag: 'iq',
			attrs: {
				to: S_WHATSAPP_NET,
				type: 'set',
				xmlns: 'w:profile:picture',
				...(targetJid ? { target: targetJid } : {})
			},
			content: [
				{
					tag: 'picture',
					attrs: { type: 'image' },
					content: img
				}
			]
		})
	}

	/** remove the profile picture for yourself or a group */
	const removeProfilePicture = async (jid: string) => {
		let targetJid
		if (!jid) {
			throw new Boom(
				'Illegal no-jid profile update. Please specify either your ID or the ID of the chat you wish to update'
			)
		}

		if (jidNormalizedUser(jid) !== jidNormalizedUser(authState.creds.me!.id)) {
			targetJid = jidNormalizedUser(jid) // in case it is someone other than us
		} else {
			targetJid = undefined
		}

		await query({
			tag: 'iq',
			attrs: {
				to: S_WHATSAPP_NET,
				type: 'set',
				xmlns: 'w:profile:picture',
				...(targetJid ? { target: targetJid } : {})
			}
		})
	}

	/** update the profile status for yourself */
	const updateProfileStatus = async (status: string) => {
		await query({
			tag: 'iq',
			attrs: {
				to: S_WHATSAPP_NET,
				type: 'set',
				xmlns: 'status'
			},
			content: [
				{
					tag: 'status',
					attrs: {},
					content: Buffer.from(status, 'utf-8')
				}
			]
		})
	}

	const updateProfileName = async (name: string) => {
		await chatModify({ pushNameSetting: name }, '')
	}

	const fetchBlocklist = async () => {
		const result = await query({
			tag: 'iq',
			attrs: {
				xmlns: 'blocklist',
				to: S_WHATSAPP_NET,
				type: 'get'
			}
		})

		const listNode = getBinaryNodeChild(result, 'list')
		return getBinaryNodeChildren(listNode, 'item').map(n => n.attrs.jid)
	}

	const updateBlockStatus = async (jid: string, action: 'block' | 'unblock') => {
		const normalizedJid = jidNormalizedUser(jid)
		let lid: string
		let pn_jid: string | undefined

		if (isLidUser(normalizedJid) || isHostedLidUser(normalizedJid)) {
			lid = normalizedJid

			if (action === 'block') {
				const pn = await signalRepository.lidMapping.getPNForLID(normalizedJid)
				if (!pn) {
					throw new Boom(`Unable to resolve PN JID for LID: ${jid}`, { statusCode: 400 })
				}

				pn_jid = jidNormalizedUser(pn)
			}
		} else if (isPnUser(normalizedJid) || isHostedPnUser(normalizedJid)) {
			const mapped = await signalRepository.lidMapping.getLIDForPN(normalizedJid)
			if (!mapped) {
				throw new Boom(`Unable to resolve LID for PN JID: ${jid}`, { statusCode: 400 })
			}

			lid = mapped

			if (action === 'block') {
				pn_jid = jidNormalizedUser(normalizedJid)
			}
		} else {
			throw new Boom(`Invalid jid: ${jid}`, { statusCode: 400 })
		}

		const itemAttrs: {
			action: 'block' | 'unblock'
			jid: string
			pn_jid?: string
		} = {
			action,
			jid: lid
		}

		if (action === 'block') {
			if (!pn_jid) {
				throw new Boom(`pn_jid required for block: ${jid}`, { statusCode: 400 })
			}

			itemAttrs.pn_jid = pn_jid
		}

		await query({
			tag: 'iq',
			attrs: {
				xmlns: 'blocklist',
				to: S_WHATSAPP_NET,
				type: 'set'
			},
			content: [
				{
					tag: 'item',
					attrs: itemAttrs
				}
			]
		})
	}

	const getBusinessProfile = async (jid: string): Promise<WABusinessProfile | void> => {
		const results = await query({
			tag: 'iq',
			attrs: {
				to: 's.whatsapp.net',
				xmlns: 'w:biz',
				type: 'get'
			},
			content: [
				{
					tag: 'business_profile',
					attrs: { v: '244' },
					content: [
						{
							tag: 'profile',
							attrs: { jid }
						}
					]
				}
			]
		})

		const profileNode = getBinaryNodeChild(results, 'business_profile')
		const profiles = getBinaryNodeChild(profileNode, 'profile')
		if (profiles) {
			const address = getBinaryNodeChild(profiles, 'address')
			const description = getBinaryNodeChild(profiles, 'description')
			const website = getBinaryNodeChild(profiles, 'website')
			const email = getBinaryNodeChild(profiles, 'email')
			const category = getBinaryNodeChild(getBinaryNodeChild(profiles, 'categories'), 'category')
			const businessHours = getBinaryNodeChild(profiles, 'business_hours')
			const businessHoursConfig = businessHours
				? getBinaryNodeChildren(businessHours, 'business_hours_config')
				: undefined
			const websiteStr = website?.content?.toString()
			return {
				wid: profiles.attrs?.jid,
				address: address?.content?.toString(),
				description: description?.content?.toString() || '',
				website: websiteStr ? [websiteStr] : [],
				email: email?.content?.toString(),
				category: category?.content?.toString(),
				business_hours: {
					timezone: businessHours?.attrs?.timezone,
					business_config: businessHoursConfig?.map(({ attrs }) => attrs as unknown as WABusinessHoursConfig)
				}
			}
		}
	}

	const cleanDirtyBits = async (type: 'account_sync' | 'groups', fromTimestamp?: number | string) => {
		logger.info({ fromTimestamp }, 'clean dirty bits ' + type)
		await sendNode({
			tag: 'iq',
			attrs: {
				to: S_WHATSAPP_NET,
				type: 'set',
				xmlns: 'urn:xmpp:whatsapp:dirty',
				id: generateMessageTag()
			},
			content: [
				{
					tag: 'clean',
					attrs: {
						type,
						...(fromTimestamp ? { timestamp: fromTimestamp.toString() } : null)
					}
				}
			]
		})
	}

	const newAppStateChunkHandler = (isInitialSync: boolean, fromSnapshot = false) => {
		return {
			onMutation(mutation: ChatMutation) {
				processSyncAction(
					mutation,
					ev,
					authState.creds.me!,
					isInitialSync ? { accountSettings: authState.creds.accountSettings } : undefined,
					logger,
					fromSnapshot || Boolean(mutation.fromSnapshot)
				)
			}
		}
	}

	type DecodedSyncdCollection = Awaited<ReturnType<typeof extractSyncdPatches>>[WAPatchName]

	type CollectionSyncFailureContext = {
		name: WAPatchName
		error: unknown
		version: number
		trackedMissingKeyId: string | undefined
		attemptsMap: { [T in WAPatchName]?: number }
		missingKeysByCollection: Map<WAPatchName, Set<string>>
		forceSnapshotCollections: Set<WAPatchName>
		collectionsToHandle: Set<WAPatchName>
	}

	const filterSyncableCollections = (collections: readonly WAPatchName[], isInitialSync: boolean): WAPatchName[] => {
		if (isInitialSync) {
			for (const name of collections) {
				blockedCollections.delete(name)
			}

			return [...collections]
		}

		const active: WAPatchName[] = []
		for (const name of collections) {
			if (isAppStateCollectionBlocked(name)) {
				const entry = blockedCollections.get(name)
				logger.debug(
					{
						name,
						blockedUntil: entry?.blockedUntil,
						missingKeyIds: entry ? [...entry.missingKeyIds] : []
					},
					'skipping resync for blocked app state collection within cooldown'
				)
				continue
			}

			active.push(name)
		}

		return active
	}

	const prepareCollectionSyncNodes = async (
		collectionsToHandle: Set<WAPatchName>,
		forceSnapshotCollections: Set<WAPatchName>,
		initialVersionMap: { [T in WAPatchName]?: number },
		states: { [T in WAPatchName]: LTHashState }
	): Promise<BinaryNode[]> => {
		const nodes: BinaryNode[] = []
		for (const name of collectionsToHandle) {
			const result = await authState.keys.get('app-state-sync-version', [name])
			let state = result[name]
			if (state) {
				state = ensureLTHashStateVersion(state)
				if (typeof initialVersionMap[name] === 'undefined') {
					initialVersionMap[name] = state.version
				}
			} else {
				state = newLTHashState()
			}

			states[name] = state
			const shouldForceSnapshot = forceSnapshotCollections.delete(name)
			logger.info(`resyncing ${name} from v${state.version}${shouldForceSnapshot ? ' (forcing snapshot)' : ''}`)
			nodes.push({
				tag: 'collection',
				attrs: {
					name,
					version: state.version.toString(),
					// return snapshot if syncing from scratch or forcing after a failed attempt
					return_snapshot: (shouldForceSnapshot || !state.version).toString()
				}
			})
		}

		return nodes
	}

	const applyDecodedCollection = async (
		name: WAPatchName,
		decodedCollection: DecodedSyncdCollection,
		states: { [T in WAPatchName]: LTHashState },
		initialVersionMap: { [T in WAPatchName]?: number },
		getCachedKey: (keyId: string) => Promise<proto.Message.IAppStateSyncKeyData | null | undefined>,
		assignMutations: (source: ChatMutationMap, fromSnapshot: boolean) => void,
		collectionsToHandle: Set<WAPatchName>
	) => {
		const { patches, hasMorePatches, snapshot } = decodedCollection
		if (snapshot) {
			const { state: newState, mutationMap } = await decodeSyncdSnapshot(
				name,
				snapshot,
				getCachedKey,
				initialVersionMap[name],
				appStateMacVerification.snapshot,
				logger
			)
			states[name] = newState
			assignMutations(mutationMap, true)
			logger.info(`restored state of ${name} from snapshot to v${newState.version} with mutations`)
			await authState.keys.set({ 'app-state-sync-version': { [name]: newState } })
		}

		if (patches.length) {
			const { state: newState, mutationMap } = await decodePatches(
				name,
				patches,
				states[name],
				getCachedKey,
				config.options,
				initialVersionMap[name],
				logger,
				appStateMacVerification.patch,
				getMediaHost()
			)
			await authState.keys.set({ 'app-state-sync-version': { [name]: newState } })
			logger.info(`synced ${name} to v${newState.version}`)
			initialVersionMap[name] = newState.version
			assignMutations(mutationMap, false)
		}

		if (hasMorePatches) {
			logger.info(`${name} has more patches...`)
		} else {
			collectionsToHandle.delete(name)
		}
	}

	const parkBlockedCollection = (name: WAPatchName, missingKeyIds: Set<string>) => {
		blockedCollections.set(name, {
			blockedUntil: Date.now() + BLOCKED_COLLECTION_COOLDOWN_MS,
			missingKeyIds: new Set(missingKeyIds)
		})
		if (missingKeyIds.size > 0) {
			requestAppStateSyncKeys([...missingKeyIds]).catch(err => {
				logger.warn({ err, name, keyIds: [...missingKeyIds] }, 'failed to request missing app state sync keys')
			})
		}
	}

	const handleCollectionSyncFailure = (ctx: CollectionSyncFailureContext) => {
		const { name, error, version, trackedMissingKeyId, attemptsMap, missingKeysByCollection } = ctx
		const attempt = (attemptsMap[name] || 0) + 1
		attemptsMap[name] = attempt
		const errObj = error as { output?: { statusCode?: number }; name?: string; stack?: string } | undefined
		const missingKeyId = isMissingKeyError(error) ? extractMissingAppStateKeyId(error, trackedMissingKeyId) : undefined
		if (missingKeyId) {
			const set = missingKeysByCollection.get(name) ?? new Set<string>()
			set.add(missingKeyId)
			missingKeysByCollection.set(name, set)
		}

		const logData = {
			name,
			attempt,
			version,
			missingKeyId,
			statusCode: errObj?.output?.statusCode,
			errorType: errObj?.name,
			error: errObj?.stack
		}
		if (isMissingKeyError(error) && attempt >= MAX_SYNC_ATTEMPTS) {
			const missingKeyIds = missingKeysByCollection.get(name) ?? new Set<string>()
			logger.warn(
				{ ...logData, missingKeyIds: [...missingKeyIds], cooldownMs: BLOCKED_COLLECTION_COOLDOWN_MS },
				`${name} blocked on missing key from v${version}, parking after ${attempt} attempts`
			)
			parkBlockedCollection(name, missingKeyIds)
			ctx.collectionsToHandle.delete(name)
			return
		}

		if (isMissingKeyError(error)) {
			logger.info(logData, `${name} blocked on missing key from v${version}, retrying with snapshot`)
			ctx.forceSnapshotCollections.add(name)
			return
		}

		if (isAppStateSyncIrrecoverable(error, attempt)) {
			logger.warn(logData, `failed to sync ${name} from v${version}, giving up`)
			ctx.collectionsToHandle.delete(name)
			return
		}

		logger.info(logData, `failed to sync ${name} from v${version}, forcing snapshot retry`)
		ctx.forceSnapshotCollections.add(name)
	}

	type SyncDecodedBatchContext = {
		decoded: Awaited<ReturnType<typeof extractSyncdPatches>>
		states: { [T in WAPatchName]: LTHashState }
		initialVersionMap: { [T in WAPatchName]?: number }
		getCachedKey: (keyId: string) => Promise<proto.Message.IAppStateSyncKeyData | null | undefined>
		consumeLastMissingKeyId: () => string | undefined
		assignMutations: (source: ChatMutationMap, fromSnapshot: boolean) => void
		attemptsMap: { [T in WAPatchName]?: number }
		missingKeysByCollection: Map<WAPatchName, Set<string>>
		forceSnapshotCollections: Set<WAPatchName>
		collectionsToHandle: Set<WAPatchName>
	}

	const syncDecodedCollectionsBatch = async (batch: SyncDecodedBatchContext) => {
		for (const key in batch.decoded) {
			const name = key as WAPatchName
			batch.consumeLastMissingKeyId()
			try {
				await applyDecodedCollection(
					name,
					batch.decoded[name],
					batch.states,
					batch.initialVersionMap,
					batch.getCachedKey,
					batch.assignMutations,
					batch.collectionsToHandle
				)
			} catch (error) {
				handleCollectionSyncFailure({
					name,
					error,
					version: batch.states[name]?.version ?? 0,
					trackedMissingKeyId: batch.consumeLastMissingKeyId(),
					attemptsMap: batch.attemptsMap,
					missingKeysByCollection: batch.missingKeysByCollection,
					forceSnapshotCollections: batch.forceSnapshotCollections,
					collectionsToHandle: batch.collectionsToHandle
				})
			}
		}
	}

	const runAppStateSyncTransaction = async (
		collections: readonly WAPatchName[],
		getCachedKey: (keyId: string) => Promise<proto.Message.IAppStateSyncKeyData | null | undefined>,
		consumeLastMissingKeyId: () => string | undefined,
		assignMutations: (source: ChatMutationMap, fromSnapshot: boolean) => void
	) => {
		const initialVersionMap: { [T in WAPatchName]?: number } = {}
		await authState.keys.transaction(async () => {
			const collectionsToHandle = new Set<WAPatchName>(collections)
			const attemptsMap: { [T in WAPatchName]?: number } = {}
			const forceSnapshotCollections = new Set<WAPatchName>()
			const missingKeysByCollection = new Map<WAPatchName, Set<string>>()
			while (collectionsToHandle.size) {
				const states = {} as { [T in WAPatchName]: LTHashState }
				const nodes = await prepareCollectionSyncNodes(
					collectionsToHandle,
					forceSnapshotCollections,
					initialVersionMap,
					states
				)
				const result = await query({
					tag: 'iq',
					attrs: { to: S_WHATSAPP_NET, xmlns: 'w:sync:app:state', type: 'set' },
					content: [{ tag: 'sync', attrs: {}, content: nodes }]
				})
				const decoded = await extractSyncdPatches(result, config?.options, getMediaHost())
				await syncDecodedCollectionsBatch({
					decoded,
					states,
					initialVersionMap,
					getCachedKey,
					consumeLastMissingKeyId,
					assignMutations,
					attemptsMap,
					missingKeysByCollection,
					forceSnapshotCollections,
					collectionsToHandle
				})
			}
		}, authState?.creds?.me?.id || 'resync-app-state')
	}

	const resyncAppStateBuffered = ev.createBufferedFunction(
		async (collections: readonly WAPatchName[], isInitialSync: boolean) => {
			const appStateSyncKeyCache = new Map<string, proto.Message.IAppStateSyncKeyData | null>()
			let lastMissingKeyId: string | undefined
			const getCachedAppStateSyncKey = async (keyId: string) => {
				if (!appStateSyncKeyCache.has(keyId)) {
					const fetched = await getAppStateSyncKey(keyId)
					appStateSyncKeyCache.set(keyId, fetched ?? null)
				}

				const key = appStateSyncKeyCache.get(keyId) ?? undefined
				if (!key) {
					lastMissingKeyId = keyId
				}

				return key
			}

			const consumeLastMissingKeyId = () => {
				const id = lastMissingKeyId
				lastMissingKeyId = undefined
				return id
			}

			const globalMutationMap: ChatMutationMap = {}
			const assignMutations = (source: ChatMutationMap, fromSnapshot: boolean) => {
				for (const mutationKey in source) {
					globalMutationMap[mutationKey] = { ...source[mutationKey]!, fromSnapshot }
				}
			}

			await runAppStateSyncTransaction(collections, getCachedAppStateSyncKey, consumeLastMissingKeyId, assignMutations)

			const { onMutation } = newAppStateChunkHandler(isInitialSync)
			for (const key in globalMutationMap) {
				onMutation(globalMutationMap[key]!)
			}
		}
	)

	const resyncAppState = async (collections: readonly WAPatchName[], isInitialSync: boolean) => {
		const activeCollections = filterSyncableCollections(collections, isInitialSync)
		if (activeCollections.length === 0) {
			return
		}

		await resyncAppStateBuffered(activeCollections, isInitialSync)
	}

	/**
	 * fetch the profile picture of a user/group
	 * type = "preview" for a low res picture
	 * type = "image for the high res picture"
	 */
	const profilePictureUrl = async (jid: string, type: 'preview' | 'image' = 'preview', timeoutMs?: number) => {
		// WA Web only includes tctoken for user JIDs (not groups/newsletters)
		// and never for own profile pic (Chat model for self has no tcToken).
		// Including tctoken for own JID causes the server to never respond.
		const normalizedJid = jidNormalizedUser(jid)
		const isUserJid = isPnUser(normalizedJid) || isLidUser(normalizedJid)
		const me = authState.creds.me
		const isSelf =
			me && (normalizedJid === jidNormalizedUser(me.id) || (me.lid && normalizedJid === jidNormalizedUser(me.lid)))
		let tcTokenContent: BinaryNode[] | undefined

		if (serverProps.profilePicPrivacyToken && isUserJid && !isSelf) {
			tcTokenContent = await buildTcTokenFromJid({
				authState,
				jid: normalizedJid,
				getLIDForPN
			})
		}

		jid = jidNormalizedUser(jid)
		const result = await query(
			{
				tag: 'iq',
				attrs: {
					target: jid,
					to: S_WHATSAPP_NET,
					type: 'get',
					xmlns: 'w:profile:picture'
				},
				content: buildProfilePictureQueryContent(type, tcTokenContent)
			},
			timeoutMs
		)
		const child = getBinaryNodeChild(result, 'picture')
		return child?.attrs?.url
	}

	const createCallLink = async (type: 'audio' | 'video', event?: { startTime: number }, timeoutMs?: number) => {
		const result = await query(
			{
				tag: 'call',
				attrs: {
					id: generateMessageTag(),
					to: '@call'
				},
				content: [
					{
						tag: 'link_create',
						attrs: { media: type },
						content: event ? [{ tag: 'event', attrs: { start_time: String(event.startTime) } }] : undefined
					}
				]
			},
			timeoutMs
		)
		const child = getBinaryNodeChild(result, 'link_create')
		return child?.attrs?.token
	}

	const sendPresenceUpdate = async (type: WAPresence, toJid?: string) => {
		const me = authState.creds.me!
		const isAvailableType = type === 'available'
		if (isAvailableType || type === 'unavailable') {
			if (!me.name) {
				logger.warn('no name present, ignoring presence update request...')
				return
			}

			ev.emit('connection.update', { isOnline: isAvailableType })

			if (isAvailableType) {
				void sendUnifiedSession()
			}

			await sendNode({
				tag: 'presence',
				attrs: {
					name: me.name.replace(/@/g, ''),
					type
				}
			})
		} else {
			const { server } = jidDecode(toJid)!
			const isLid = server === 'lid'

			await sendNode({
				tag: 'chatstate',
				attrs: {
					from: isLid ? me.lid! : me.id,
					to: toJid!
				},
				content: [
					{
						tag: type === 'recording' ? 'composing' : type,
						attrs: type === 'recording' ? { media: 'audio' } : {}
					}
				]
			})
		}
	}

	/**
	 * @param toJid the jid to subscribe to
	 * @param tcToken token for subscription, use if present
	 */
	const presenceSubscribe = async (toJid: string) => {
		// Only include tctoken for user JIDs — groups/newsletters don't use tctokens
		const normalizedToJid = jidNormalizedUser(toJid)
		const isUserJid = isPnUser(normalizedToJid) || isLidUser(normalizedToJid)
		const tcTokenContent = isUserJid
			? await buildTcTokenFromJid({ authState, jid: normalizedToJid, getLIDForPN })
			: undefined

		return sendNode({
			tag: 'presence',
			attrs: {
				to: toJid,
				id: generateMessageTag(),
				type: 'subscribe'
			},
			content: tcTokenContent
		})
	}

	const handlePresenceUpdate = ({ tag, attrs, content }: BinaryNode) => {
		let presence: PresenceData | undefined
		const jid = attrs.from
		const participant = attrs.participant || attrs.from

		if (shouldIgnoreJid(jid!) && jid !== S_WHATSAPP_NET) {
			return
		}

		if (tag === 'presence') {
			presence = {
				lastKnownPresence: attrs.type === 'unavailable' ? 'unavailable' : 'available',
				lastSeen: attrs.last && attrs.last !== 'deny' ? +attrs.last : undefined,
				groupOnlineCount: attrs.count ? +attrs.count : undefined
			}
		} else if (Array.isArray(content)) {
			const [firstChild] = content
			let type = firstChild!.tag as WAPresence
			if (type === 'paused') {
				type = 'available'
			}

			if (firstChild!.attrs?.media === 'audio') {
				type = 'recording'
			}

			presence = { lastKnownPresence: type }
		} else {
			logger.error({ tag, attrs, content }, 'recv invalid presence node')
		}

		if (presence) {
			ev.emit('presence.update', { id: jid!, presences: { [participant!]: presence } })
		}
	}

	const appPatch = async (patchCreate: WAPatchCreate) => {
		const name = patchCreate.type
		const myAppStateKeyId = authState.creds.myAppStateKeyId
		if (!myAppStateKeyId) {
			throw new Boom('App state key not present!', { statusCode: 400 })
		}

		let initial: LTHashState
		let encodeResult: { patch: proto.ISyncdPatch; state: LTHashState }

		await appStatePatchMutex.mutex(name, async () => {
			await authState.keys.transaction(async () => {
				logger.debug({ patch: patchCreate }, 'applying app patch')

				await resyncAppState([name], false)

				const { [name]: currentSyncVersion } = await authState.keys.get('app-state-sync-version', [name])
				initial = currentSyncVersion ? ensureLTHashStateVersion(currentSyncVersion) : newLTHashState()

				encodeResult = await encodeSyncdPatch(patchCreate, myAppStateKeyId, initial, getAppStateSyncKey)
				const { patch, state } = encodeResult

				const node: BinaryNode = {
					tag: 'iq',
					attrs: {
						to: S_WHATSAPP_NET,
						type: 'set',
						xmlns: 'w:sync:app:state'
					},
					content: [
						{
							tag: 'sync',
							attrs: {},
							content: [
								{
									tag: 'collection',
									attrs: {
										name,
										version: (state.version - 1).toString(),
										return_snapshot: 'false'
									},
									content: [
										{
											tag: 'patch',
											attrs: {},
											content: proto.SyncdPatch.encode(patch).finish()
										}
									]
								}
							]
						}
					]
				}
				await query(node)

				await authState.keys.set({ 'app-state-sync-version': { [name]: state } })
			}, authState?.creds?.me?.id || 'app-patch')
		})

		if (config.emitOwnEvents) {
			const { onMutation } = newAppStateChunkHandler(false)
			const { mutationMap } = await decodePatches(
				name,
				[{ ...encodeResult!.patch, version: { version: encodeResult!.state.version } }],
				initial!,
				getAppStateSyncKey,
				config.options,
				undefined,
				logger,
				undefined,
				getMediaHost()
			)
			for (const key in mutationMap) {
				onMutation(mutationMap[key]!)
			}
		}
	}

	/** fetch AB props */
	const fetchProps = async () => {
		const resultNode = await query({
			tag: 'iq',
			attrs: {
				to: S_WHATSAPP_NET,
				xmlns: 'abt',
				type: 'get'
			},
			content: [
				{
					tag: 'props',
					attrs: {
						protocol: '1',
						...(authState?.creds?.lastPropHash ? { hash: authState.creds.lastPropHash } : {})
					}
				}
			]
		})

		const propsNode = getBinaryNodeChild(resultNode, 'props')

		let props: { [_: string]: string } = {}
		if (propsNode) {
			if (propsNode.attrs?.hash) {
				// on some clients, the hash is returning as undefined
				authState.creds.lastPropHash = propsNode?.attrs?.hash
				ev.emit('creds.update', authState.creds)
			}

			props = reduceBinaryNodeToDictionary(propsNode, 'prop')
		}

		// Extract protocol-relevant AB props (only the ones we need)
		const privacyTokenProp = props['10518'] ?? props['privacy_token_sending_on_all_1_on_1_messages']
		if (privacyTokenProp !== undefined) {
			serverProps.privacyTokenOn1to1 = privacyTokenProp === 'true' || privacyTokenProp === '1'
		}

		const profilePicProp = props['9666'] ?? props['profile_scraping_privacy_token_in_photo_iq']
		if (profilePicProp !== undefined) {
			serverProps.profilePicPrivacyToken = profilePicProp === 'true' || profilePicProp === '1'
		}

		const lidIssueProp = props['14303'] ?? props['lid_trusted_token_issue_to_lid']
		if (lidIssueProp !== undefined) {
			serverProps.lidTrustedTokenIssueToLid = lidIssueProp === 'true' || lidIssueProp === '1'
		}

		logger.debug({ serverProps }, 'fetched props')

		return props
	}

	/**
	 * modify a chat -- mark unread, read etc.
	 * lastMessages must be sorted in reverse chronologically
	 * requires the last messages till the last message received; required for archive & unread
	 */
	const chatModify = (mod: ChatModification, jid: string) => {
		const patch = chatModificationToAppPatch(mod, jid)
		return appPatch(patch)
	}

	/**
	 * Enable/Disable link preview privacy, not related to baileys link preview generation
	 */
	const updateDisableLinkPreviewsPrivacy = (isPreviewsDisabled: boolean) => {
		return chatModify(
			{
				disableLinkPreviews: { isPreviewsDisabled }
			},
			''
		)
	}

	/**
	 * Star or Unstar a message
	 */
	const star = (jid: string, messages: { id: string; fromMe?: boolean }[], star: boolean) => {
		return chatModify(
			{
				star: {
					messages,
					star
				}
			},
			jid
		)
	}

	/**
	 * Add or Edit Contact
	 */
	const addOrEditContact = (jid: string, contact: proto.SyncActionValue.IContactAction) => {
		return chatModify(
			{
				contact
			},
			jid
		)
	}

	/**
	 * Remove Contact
	 */
	const removeContact = (jid: string) => {
		return chatModify(
			{
				contact: null
			},
			jid
		)
	}

	/**
	 * Adds label
	 */
	const addLabel = (jid: string, labels: LabelActionBody) => {
		return chatModify(
			{
				addLabel: {
					...labels
				}
			},
			jid
		)
	}

	/**
	 * Adds label for the chats
	 */
	const addChatLabel = (jid: string, labelId: string) => {
		return chatModify(
			{
				addChatLabel: {
					labelId
				}
			},
			jid
		)
	}

	/**
	 * Removes label for the chat
	 */
	const removeChatLabel = (jid: string, labelId: string) => {
		return chatModify(
			{
				removeChatLabel: {
					labelId
				}
			},
			jid
		)
	}

	/**
	 * Adds label for the message
	 */
	const addMessageLabel = (jid: string, messageId: string, labelId: string) => {
		return chatModify(
			{
				addMessageLabel: {
					messageId,
					labelId
				}
			},
			jid
		)
	}

	/**
	 * Removes label for the message
	 */
	const removeMessageLabel = (jid: string, messageId: string, labelId: string) => {
		return chatModify(
			{
				removeMessageLabel: {
					messageId,
					labelId
				}
			},
			jid
		)
	}

	/**
	 * Add or Edit Quick Reply
	 */
	const addOrEditQuickReply = (quickReply: QuickReplyAction) => {
		return chatModify(
			{
				quickReply
			},
			''
		)
	}

	/**
	 * Remove Quick Reply
	 */
	const removeQuickReply = (timestamp: string) => {
		return chatModify(
			{
				quickReply: { timestamp, deleted: true }
			},
			''
		)
	}

	/**
	 * queries need to be fired on connection open
	 * help ensure parity with WA Web
	 * */
	const executeInitQueries = async () => {
		await Promise.all([fetchProps(), fetchBlocklist(), fetchPrivacySettings()])
	}

	const upsertMessage = ev.createBufferedFunction(async (msg: WAMessage, type: MessageUpsertType) => {
		ev.emit('messages.upsert', { messages: [msg], type })

		if (!!msg.pushName) {
			let jid = msg.key.fromMe ? authState.creds.me!.id : msg.key.participant || msg.key.remoteJid
			jid = jidNormalizedUser(jid!)

			if (!msg.key.fromMe) {
				ev.emit('contacts.update', [{ id: jid, notify: msg.pushName, verifiedName: msg.verifiedBizName! }])
			}

			// update our pushname too
			if (msg.key.fromMe && msg.pushName && authState.creds.me?.name !== msg.pushName) {
				ev.emit('creds.update', { me: { ...authState.creds.me!, name: msg.pushName } })
			}
		}

		const historyMsg = getHistoryMsg(msg.message!)
		const shouldProcessHistoryMsg = historyMsg
			? shouldSyncHistoryMessage(historyMsg) &&
				PROCESSABLE_HISTORY_TYPES.includes(historyMsg.syncType! as proto.HistorySync.HistorySyncType)
			: false

		if (historyMsg && shouldProcessHistoryMsg) {
			const syncType = historyMsg.syncType as proto.HistorySync.HistorySyncType

			// INITIAL_BOOTSTRAP — fire immediately, no progress check (same as WA Web K function)
			if (
				syncType === proto.HistorySync.HistorySyncType.INITIAL_BOOTSTRAP &&
				!historySyncStatus.initialBootstrapComplete
			) {
				historySyncStatus.initialBootstrapComplete = true
				ev.emit('messaging-history.status', {
					syncType,
					status: 'complete',
					explicit: true
				})
			}

			// RECENT with progress === 100 — explicit completion
			if (
				syncType === proto.HistorySync.HistorySyncType.RECENT &&
				historyMsg.progress === 100 &&
				!historySyncStatus.recentSyncComplete
			) {
				historySyncStatus.recentSyncComplete = true
				clearTimeout(historySyncPausedTimeout)
				historySyncPausedTimeout = undefined
				ev.emit('messaging-history.status', {
					syncType,
					status: 'complete',
					explicit: true
				})
			}

			// Reset 120s paused timeout on any RECENT chunk (like WA Web's handleChunkProgress)
			if (syncType === proto.HistorySync.HistorySyncType.RECENT && !historySyncStatus.recentSyncComplete) {
				clearTimeout(historySyncPausedTimeout)
				historySyncPausedTimeout = setTimeout(() => {
					if (!historySyncStatus.recentSyncComplete) {
						historySyncStatus.recentSyncComplete = true
						ev.emit('messaging-history.status', {
							syncType: proto.HistorySync.HistorySyncType.RECENT,
							status: 'paused',
							explicit: false
						})
					}

					historySyncPausedTimeout = undefined
				}, HISTORY_SYNC_PAUSED_TIMEOUT_MS)
			}
		}

		// State machine: decide on sync and flush
		if (historyMsg && syncState === SyncState.AwaitingInitialSync) {
			if (awaitingSyncTimeout) {
				clearTimeout(awaitingSyncTimeout)
				awaitingSyncTimeout = undefined
			}

			if (shouldProcessHistoryMsg) {
				syncState = SyncState.Syncing
				logger.info('Transitioned to Syncing state')
				// Let doAppStateSync handle the final flush after it's done
			} else {
				syncState = SyncState.Online
				logger.info('History sync skipped, transitioning to Online state and flushing buffer')
				ev.flush()
			}
		}

		const doAppStateSync = async () => {
			if (syncState === SyncState.Syncing) {
				// All collections will be synced, so clear any blocked ones
				blockedCollections.clear()
				logger.info('Doing app state sync')
				await resyncAppState(ALL_WA_PATCH_NAMES, true)

				// Sync is complete, go online and flush everything
				syncState = SyncState.Online
				logger.info('App state sync complete, transitioning to Online state and flushing buffer')
				ev.flush()

				const accountSyncCounter = (authState.creds.accountSyncCounter || 0) + 1
				ev.emit('creds.update', { accountSyncCounter })
			}
		}

		await Promise.all([
			(async () => {
				if (shouldProcessHistoryMsg) {
					await doAppStateSync()
				}
			})(),
			processMessage(msg, {
				signalRepository,
				shouldProcessHistoryMsg,
				placeholderResendCache,
				ev,
				creds: authState.creds,
				keyStore: authState.keys,
				logger,
				options: config.options,
				getMessage,
				// Stage 11: thread the per-socket media-CDN host into
				// history-sync downloads inside processMessage.
				getMediaHost
			})
		])

		// If the app state key arrives and we are waiting to sync, trigger the sync now.
		if (msg.message?.protocolMessage?.appStateSyncKeyShare && syncState === SyncState.Syncing) {
			logger.info('App state sync key arrived, triggering app state sync')
			await doAppStateSync()
		}
	})

	ws.on('CB:presence', handlePresenceUpdate)
	ws.on('CB:chatstate', handlePresenceUpdate)

	ws.on('CB:ib,,dirty', async (node: BinaryNode) => {
		const dirtyNode = getBinaryNodeChild(node, 'dirty')
		if (!dirtyNode) {
			return
		}

		const { attrs } = dirtyNode
		const type = attrs.type
		switch (type) {
			case 'account_sync':
				if (attrs.timestamp) {
					const timestamp = Number(attrs.timestamp)
					if (Number.isFinite(timestamp) && timestamp > 0) {
						await cleanDirtyBits('account_sync', timestamp)
						ev.emit('creds.update', { lastAccountSyncTimestamp: timestamp })
					}
				}

				break
			case 'groups':
				// handled in groups.ts
				break
			default:
				logger.info({ node }, 'received unknown sync')
				break
		}
	})

	ev.on('connection.update', ({ connection, receivedPendingNotifications }) => {
		if (connection === 'close') {
			blockedCollections.clear()
			requestedAppStateSyncKeys.clear()
			clearTimeout(historySyncPausedTimeout)
			historySyncPausedTimeout = undefined
		}

		if (connection === 'open') {
			if (fireInitQueries) {
				executeInitQueries().catch(error => onUnexpectedError(error, 'init queries'))
			}

			sendPresenceUpdate(markOnlineOnConnect ? 'available' : 'unavailable').catch(error =>
				onUnexpectedError(error, 'presence update requests')
			)
		}

		if (!receivedPendingNotifications || syncState !== SyncState.Connecting) {
			return
		}

		historySyncStatus.initialBootstrapComplete = false
		historySyncStatus.recentSyncComplete = false
		clearTimeout(historySyncPausedTimeout)
		historySyncPausedTimeout = undefined

		syncState = SyncState.AwaitingInitialSync
		logger.info('Connection is now AwaitingInitialSync, buffering events')
		ev.buffer()

		const willSyncHistory = shouldSyncHistoryMessage(
			proto.Message.HistorySyncNotification.create({
				syncType: proto.HistorySync.HistorySyncType.RECENT
			})
		)

		if (!willSyncHistory) {
			logger.info('History sync is disabled by config, not waiting for notification. Transitioning to Online.')
			syncState = SyncState.Online
			setTimeout(() => ev.flush(), 0)
			return
		}

		// On reconnection (accountSyncCounter > 0), the server does not push
		// history sync notifications — the device already has its data.
		// Skip the 20s wait and go online immediately.
		if (authState.creds.accountSyncCounter > 0) {
			logger.info('Reconnection with existing sync data, skipping history sync wait. Transitioning to Online.')
			syncState = SyncState.Online
			setTimeout(() => ev.flush(), 0)
			return
		}

		logger.info('First connection, awaiting history sync notification with a 20s timeout.')

		if (awaitingSyncTimeout) {
			clearTimeout(awaitingSyncTimeout)
		}

		awaitingSyncTimeout = setTimeout(() => {
			if (syncState === SyncState.AwaitingInitialSync) {
				logger.warn('Timeout in AwaitingInitialSync, forcing state to Online and flushing buffer')
				syncState = SyncState.Online
				ev.flush()

				// Increment so subsequent reconnections skip the 20s wait.
				// Late-arriving history is still processed via processMessage
				// regardless of the state machine phase.
				const accountSyncCounter = (authState.creds.accountSyncCounter || 0) + 1
				ev.emit('creds.update', { accountSyncCounter })
			}
		}, 20_000)
	})

	const triggerUnblockedCollectionsResync = (collections: WAPatchName[]) => {
		if (collections.length === 0) {
			return
		}

		logger.info({ collections }, 'app state sync key arrived, re-syncing blocked collections')
		resyncAppState(collections, false).catch(error => onUnexpectedError(error, 'blocked collections resync'))
	}

	const unblockCollectionsWithStoredKeys = async (candidates: Array<[WAPatchName, BlockedAppStateCollection]>) => {
		const unblocked: WAPatchName[] = []
		for (const [name, entry] of candidates) {
			const found = await authState.keys.get('app-state-sync-key', [...entry.missingKeyIds])
			const arrivedIds = Object.keys(found).filter(id => Boolean(found[id]))
			if (arrivedIds.length > 0 && blockedCollections.get(name) === entry) {
				for (const id of arrivedIds) {
					requestedAppStateSyncKeys.del(id)
				}

				blockedCollections.delete(name)
				unblocked.push(name)
			}
		}

		triggerUnblockedCollectionsResync(unblocked)
	}

	const unblockAppStateCollectionsForKeys = (keyIds: readonly string[], triggerResync = true): WAPatchName[] => {
		const validKeyIds = keyIds.filter(Boolean)
		for (const id of validKeyIds) {
			requestedAppStateSyncKeys.del(id)
		}

		if (validKeyIds.length === 0 || blockedCollections.size === 0) {
			return []
		}

		if (syncState === SyncState.Syncing) {
			blockedCollections.clear()
			return []
		}

		const unblocked: WAPatchName[] = []
		for (const [name, entry] of blockedCollections) {
			if (entry.missingKeyIds.size === 0 || validKeyIds.some(id => entry.missingKeyIds.has(id))) {
				blockedCollections.delete(name)
				unblocked.push(name)
			}
		}

		if (triggerResync) {
			triggerUnblockedCollectionsResync(unblocked)
		}

		return unblocked
	}

	// When an app state sync key arrives (myAppStateKeyId is set) and there are
	// collections blocked on a missing key, immediately unblock and re-sync any
	// collection whose missing key(s) arrived (including multi-key share batches).
	ev.on('creds.update', ({ myAppStateKeyId }) => {
		if (!myAppStateKeyId || blockedCollections.size === 0) {
			return
		}

		if (syncState === SyncState.Syncing) {
			requestedAppStateSyncKeys.del(myAppStateKeyId)
			blockedCollections.clear()
			return
		}

		unblockAppStateCollectionsForKeys([myAppStateKeyId], true)
		if (blockedCollections.size > 0) {
			const remaining = [...blockedCollections.entries()].filter(([, entry]) => entry.missingKeyIds.size > 0)
			if (remaining.length > 0) {
				unblockCollectionsWithStoredKeys(remaining).catch(error =>
					onUnexpectedError(error, 'blocked collections key lookup')
				)
			}
		}
	})

	ev.on('lid-mapping.update', async ({ lid, pn }) => {
		try {
			await signalRepository.lidMapping.storeLIDPNMappings([{ lid, pn }])
		} catch (error) {
			logger.warn({ lid, pn, error }, 'Failed to store LID-PN mapping')
		}
	})

	registerSocketEndHandler(() => {
		if (awaitingSyncTimeout) {
			clearTimeout(awaitingSyncTimeout)
			awaitingSyncTimeout = undefined
		}

		if (historySyncPausedTimeout) {
			clearTimeout(historySyncPausedTimeout)
			historySyncPausedTimeout = undefined
		}

		blockedCollections.clear()
		requestedAppStateSyncKeys.clear()

		if (!config.placeholderResendCache && placeholderResendCache.close) {
			placeholderResendCache.close()
		}

		syncState = SyncState.Connecting
		privacySettings = undefined
	})

	return {
		...sock,
		serverProps,
		createCallLink,
		getBotListV2,
		messageMutex,
		receiptMutex,
		appStatePatchMutex,
		notificationMutex,
		fetchPrivacySettings,
		upsertMessage,
		appPatch,
		sendPresenceUpdate,
		presenceSubscribe,
		profilePictureUrl,
		fetchBlocklist,
		fetchStatus,
		fetchDisappearingDuration,
		updateProfilePicture,
		removeProfilePicture,
		updateProfileStatus,
		updateProfileName,
		updateBlockStatus,
		updateDisableLinkPreviewsPrivacy,
		updateCallPrivacy,
		updateMessagesPrivacy,
		updateLastSeenPrivacy,
		updateOnlinePrivacy,
		updateProfilePicturePrivacy,
		updateStatusPrivacy,
		updateReadReceiptsPrivacy,
		updateGroupsAddPrivacy,
		updateDefaultDisappearingMode,
		getBusinessProfile,
		resyncAppState,
		isAppStateCollectionBlocked,
		registerAppStateSyncKeyRequester,
		requestAppStateSyncKeys,
		unblockAppStateCollectionsForKeys,
		chatModify,
		cleanDirtyBits,
		addOrEditContact,
		removeContact,
		placeholderResendCache,
		addLabel,
		addChatLabel,
		removeChatLabel,
		addMessageLabel,
		removeMessageLabel,
		star,
		addOrEditQuickReply,
		removeQuickReply
	}
}
