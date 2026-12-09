import { jest } from '@jest/globals'
import { PassThrough } from 'stream'
import { proto } from '../../../WAProto/index.js'
import type { MediaType } from '../../Defaults'
import type { DownloadableMessage, WAMessage } from '../../Types'
import type { MediaDownloadOptions } from '../../Utils/messages-media'

const mockDownloadContentFromMessage = jest.fn<
	(downloadable: DownloadableMessage, type: MediaType, opts?: MediaDownloadOptions) => Promise<PassThrough>
>(async () => {
	const stream = new PassThrough()
	// Minimal PKZIP magic bytes representing decrypted application/was container
	stream.end(Buffer.from([0x50, 0x4b, 0x03, 0x04, 0x14, 0x00, 0x00, 0x00]))
	return stream
})

jest.unstable_mockModule('../../Utils/messages-media', () => ({
	DEF_MEDIA_HOST: 'mmg.whatsapp.net',
	decodeMediaRetryNode: jest.fn(),
	decryptMediaRetryData: jest.fn(),
	downloadContentFromMessage: mockDownloadContentFromMessage,
	downloadEncryptedContent: jest.fn(),
	encodeBase64EncodedStringForUpload: jest.fn(),
	encryptMediaRetryRequest: jest.fn(),
	encryptedStream: jest.fn(),
	extensionForMediaMessage: jest.fn(),
	extractImageThumb: jest.fn(),
	generateProfilePicture: jest.fn(),
	generateThumbnail: jest.fn(),
	getAudioDuration: jest.fn(),
	getAudioWaveform: jest.fn(),
	getHttpStream: jest.fn(),
	getMediaKeys: jest.fn(),
	getRawMediaUploadData: jest.fn(),
	getStatusCodeForMediaRetry: jest.fn(),
	getStream: jest.fn(),
	getUrlFromDirectPath: jest.fn(),
	getWAUploadToServer: jest.fn(),
	hkdfInfoKey: jest.fn(),
	mediaMessageSHA256B64: jest.fn(),
	toBuffer: jest.fn(),
	toReadable: jest.fn(),
	uploadWithNodeHttp: jest.fn()
}))

const { downloadMediaMessage, extractMessageContent, getContentType, normalizeMessageContent } = await import(
	'../../Utils/messages'
)

const SAMPLE_LOTTIE_STICKER: proto.Message.IStickerMessage = {
	url: 'https://mmg.whatsapp.net/v/t62.15575-24/12345_67890.enc',
	directPath: '/v/t62.15575-24/12345_67890.enc',
	mediaKey: Buffer.alloc(32, 0xab),
	fileSha256: Buffer.alloc(32, 0xcd),
	fileEncSha256: Buffer.alloc(32, 0xef),
	mimetype: 'application/was',
	width: 512,
	height: 512,
	isAnimated: true,
	isLottie: true
}

const ALL_FUTURE_PROOF_WRAPPERS = [
	'ephemeralMessage',
	'viewOnceMessage',
	'documentWithCaptionMessage',
	'viewOnceMessageV2',
	'viewOnceMessageV2Extension',
	'editedMessage',
	'associatedChildMessage',
	'groupStatusMessage',
	'groupStatusMessageV2',
	'lottieStickerMessage',
	'groupMentionedMessage',
	'limitSharingMessage',
	'botInvokeMessage',
	'botForwardedMessage',
	'botTaskMessage',
	'pollCreationMessageV4',
	'eventCoverImage',
	'pollCreationOptionImageMessage',
	'statusMentionMessage',
	'groupStatusMentionMessage',
	'statusAddYours',
	'questionMessage',
	'questionReplyMessage'
] as const

describe('normalizeMessageContent & extractMessageContent (FutureProofMessage wrappers)', () => {
	beforeEach(() => {
		mockDownloadContentFromMessage.mockClear()
	})

	it('unwraps lottieStickerMessage -> stickerMessage without mutating the outer message', () => {
		const raw: proto.IMessage = {
			lottieStickerMessage: {
				message: {
					stickerMessage: SAMPLE_LOTTIE_STICKER
				}
			}
		}

		const normalized = normalizeMessageContent(raw)
		const extracted = extractMessageContent(raw)

		expect(normalized).toEqual({ stickerMessage: SAMPLE_LOTTIE_STICKER })
		expect(extracted).toEqual({ stickerMessage: SAMPLE_LOTTIE_STICKER })
		expect(getContentType(normalized)).toBe('stickerMessage')
		// Non-mutating invariant: original message keeps its lottieStickerMessage wrapper
		expect(raw.lottieStickerMessage?.message?.stickerMessage).toBe(SAMPLE_LOTTIE_STICKER)
		expect(raw.stickerMessage).toBeUndefined()
	})

	it('does NOT collapse empty { lottieStickerMessage: {} } wrapper to null or undefined (plain object & WAProto instance)', () => {
		const plainEmpty: proto.IMessage = { lottieStickerMessage: {} }
		const normalizedPlain = normalizeMessageContent(plainEmpty)
		expect(normalizedPlain).not.toBeNull()
		expect(normalizedPlain).toBe(plainEmpty)
		expect(extractMessageContent(plainEmpty)).toBe(plainEmpty)

		// WAProto.Message.FutureProofMessage.prototype.message defaults to null
		const protoEmpty = proto.Message.fromObject({ lottieStickerMessage: {} })
		expect(protoEmpty.lottieStickerMessage?.message).toBeNull()
		const normalizedProto = normalizeMessageContent(protoEmpty)
		expect(normalizedProto).not.toBeNull()
		expect(normalizedProto).toBe(protoEmpty)
		expect(extractMessageContent(protoEmpty)).toBe(protoEmpty)

		// Nested valid wrapper containing an inner empty wrapper stops at the inner wrapper instead of null
		const nestedEmpty = proto.Message.fromObject({
			ephemeralMessage: {
				message: {
					lottieStickerMessage: {}
				}
			}
		})
		const normalizedNested = normalizeMessageContent(nestedEmpty)
		expect(normalizedNested).not.toBeNull()
		expect(normalizedNested?.lottieStickerMessage).toBeDefined()
	})

	it('unwraps groupMentionedMessage and limitSharingMessage (single and multi-layer nested)', () => {
		const groupMentioned: proto.IMessage = {
			groupMentionedMessage: {
				message: {
					extendedTextMessage: { text: '@everyone standup in 5m' }
				}
			}
		}
		expect(normalizeMessageContent(groupMentioned)).toEqual({
			extendedTextMessage: { text: '@everyone standup in 5m' }
		})
		expect(extractMessageContent(groupMentioned)).toEqual({
			extendedTextMessage: { text: '@everyone standup in 5m' }
		})

		const limitSharingNestedLottie: proto.IMessage = {
			ephemeralMessage: {
				message: {
					limitSharingMessage: {
						message: {
							groupMentionedMessage: {
								message: {
									lottieStickerMessage: {
										message: {
											stickerMessage: SAMPLE_LOTTIE_STICKER
										}
									}
								}
							}
						}
					}
				}
			}
		}
		expect(normalizeMessageContent(limitSharingNestedLottie)).toEqual({
			stickerMessage: SAMPLE_LOTTIE_STICKER
		})
		expect(extractMessageContent(limitSharingNestedLottie)).toEqual({
			stickerMessage: SAMPLE_LOTTIE_STICKER
		})
	})

	it.each(ALL_FUTURE_PROOF_WRAPPERS)('unwraps all 23 IFutureProofMessage fields: %s', wrapperKey => {
		const innerMsg: proto.IMessage = { conversation: `unwrapped-${wrapperKey}` }
		const wrapped = proto.Message.fromObject({
			[wrapperKey]: {
				message: innerMsg
			}
		})

		const normalized = normalizeMessageContent(wrapped)
		expect(normalized?.conversation).toBe(`unwrapped-${wrapperKey}`)
		expect(extractMessageContent(wrapped)?.conversation).toBe(`unwrapped-${wrapperKey}`)
	})
})

describe('downloadMediaMessage with FutureProofMessage media wrappers', () => {
	beforeEach(() => {
		mockDownloadContentFromMessage.mockClear()
	})

	it('unwraps lottieStickerMessage -> stickerMessage and calls downloadContentFromMessage with mediaType "sticker"', async () => {
		const msg: WAMessage = {
			key: {
				remoteJid: '447700900123@s.whatsapp.net',
				fromMe: true,
				id: '2A9BA9ECE95B16921A96'
			},
			messageTimestamp: 1796833446,
			message: proto.Message.fromObject({
				lottieStickerMessage: {
					message: {
						stickerMessage: SAMPLE_LOTTIE_STICKER
					}
				}
			})
		}

		const options: MediaDownloadOptions = { startByte: 0 }
		const buf = await downloadMediaMessage(msg, 'buffer', options)

		expect(mockDownloadContentFromMessage).toHaveBeenCalledTimes(1)
		const [downloadable, mediaType, passedOpts] = mockDownloadContentFromMessage.mock.calls[0]!
		expect(mediaType).toBe('sticker')
		expect(downloadable).toEqual(
			expect.objectContaining({
				url: SAMPLE_LOTTIE_STICKER.url,
				directPath: SAMPLE_LOTTIE_STICKER.directPath,
				mimetype: 'application/was'
			})
		)
		expect(passedOpts).toBe(options)
		expect(buf).toEqual(Buffer.from([0x50, 0x4b, 0x03, 0x04, 0x14, 0x00, 0x00, 0x00]))
	})

	it('unwraps limitSharingMessage and groupMentionedMessage around media in downloadMediaMessage', async () => {
		const sampleImage: proto.Message.IImageMessage = {
			url: 'https://mmg.whatsapp.net/v/t62.7118-24/img.enc',
			directPath: '/v/t62.7118-24/img.enc',
			mediaKey: Buffer.alloc(32, 0x11),
			mimetype: 'image/jpeg'
		}
		const msg: WAMessage = {
			key: {
				remoteJid: '120363012345678901@g.us',
				fromMe: false,
				id: 'GROUP_MENTION_IMG_1'
			},
			message: {
				limitSharingMessage: {
					message: {
						groupMentionedMessage: {
							message: {
								imageMessage: sampleImage
							}
						}
					}
				}
			}
		}

		const stream = await downloadMediaMessage(msg, 'stream', {})
		expect(stream).toBeDefined()
		expect(mockDownloadContentFromMessage).toHaveBeenCalledTimes(1)
		expect(mockDownloadContentFromMessage.mock.calls[0]![1]).toBe('image')
	})

	it('throws clean Boom not-a-media-message error (not null TypeError) on empty { lottieStickerMessage: {} }', async () => {
		const msg: WAMessage = {
			key: {
				remoteJid: '447700900123@s.whatsapp.net',
				fromMe: false,
				id: 'EMPTY_LOTTIE_1'
			},
			message: proto.Message.fromObject({
				lottieStickerMessage: {}
			})
		}

		await expect(downloadMediaMessage(msg, 'buffer', {})).rejects.toThrow(
			'"lottieStickerMessage" message is not a media message'
		)
		expect(mockDownloadContentFromMessage).not.toHaveBeenCalled()
	})
})
