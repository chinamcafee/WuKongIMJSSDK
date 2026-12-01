import BigNumber from "bignumber.js";
import { MessageContentType } from "./const";
import { Guid } from "./guid";
import WKSDK from "./index";
import { Channel, ChannelMessageSyncPage, MediaMessageContent, Message, MessageContent, SyncOptions, MessageSignalContent, ReceivedMessageDecodeError } from "./model";
import { Packet, EventPacket, RecvackPacket, RecvPacket, SendackPacket, SendPacket, Setting, StreamFlag } from "./proto";
import { Task, MessageTask, TaskStatus } from "./task";
import { Md5 } from "md5-typescript";
import { MESSAGE_SEQ_ZERO, maxMessageSeq } from "./messageSeq";
import { SecurityManager } from "./security";
import { WKEvent } from "./event_manager";
import type { MessageUpdateListener } from "./message_updates";

export type MessageListener = ((message: Message) => void);
export type MessageStatusListener = ((p: SendackPacket) => void);

export class ChatManager {
    cmdListeners: ((message: Message) => void)[] = new Array(); // 命令类消息监听
    listeners: MessageListener[] = new Array(); // 收取消息监听
    sendingQueues: Map<number, SendPacket> = new Map(); // 发送中的消息
    sendPacketQueue: Packet[] = [] // 发送队列
    sendTimer: any // 发送定时器
    sendStatusListeners: MessageStatusListener[] = new Array(); // 消息状态监听
    private receiveEpoch = 0;
    clientSeq: number = 0

    public static shared() {
        return WKSDK.shared().chatManager;
    }


    constructor(private sdk: WKSDK) {
        if (this.sdk.taskManager) {
            this.sdk.taskManager.addListener((task: Task) => {
                if (task.status === TaskStatus.success) {
                    if (task instanceof MessageTask) {
                        const messageTask = task as MessageTask
                        const sendPacket = this.sendingQueues.get(messageTask.message.clientSeq)
                        if (sendPacket) {
                            sendPacket.payload = messageTask.message.content.encode() // content需要重新编码
                            this.sdk.connectManager.sendPacket(sendPacket)
                        }
                    }
                }
            })
        }

    }

    destroy() {
        this.receiveEpoch++;
        if (this.sendTimer) {
            clearInterval(this.sendTimer)
            this.sendTimer = null
        }
        this.cmdListeners = []
        this.listeners = []
        this.sendingQueues.clear()
        this.sendPacketQueue = []
        this.sendStatusListeners = []
    }

    async onPacket(packet: Packet, isCurrentConnection: () => boolean = () => true) {
        if (packet instanceof RecvPacket) {
            const recvPacket = packet as RecvPacket
            const actMsgKey = this.sdk.securityManager.encryption(recvPacket.veritifyString)
            const actMsgKeyMD5 = Md5.init(actMsgKey)
            if (actMsgKeyMD5 !== recvPacket.msgKey) {
                console.warn("非法消息完整性校验失败，已忽略");
                return
            }
            const persist = this.sdk.config.persistReceivedMessage;
            if (!persist) throw new Error('Durable receive handler is not configured');
            const uid = this.sdk.config.uid, epoch = this.receiveEpoch;
            const assertCurrent = () => {
                if (!uid || this.sdk.config.uid !== uid || epoch !== this.receiveEpoch
                    || this.sdk.config.persistReceivedMessage !== persist || !isCurrentConnection()) {
                    throw new Error('Received message connection retired');
                }
                this.sdk.config.authorityGuard?.();
            };
            assertCurrent();
            // The socket may receive further frames while this receipt commits.
            // Snapshot ACK identity and cleartext independently of the wire packet.
            const ack = new RecvackPacket();
            ack.noPersist = recvPacket.noPersist; ack.syncOnce = recvPacket.syncOnce;
            ack.reddot = recvPacket.reddot; ack.messageID = recvPacket.messageID; ack.messageSeq = recvPacket.messageSeq;
            const clearPacket = Object.assign(new RecvPacket(), recvPacket, {
                payload: this.sdk.securityManager.decryption(recvPacket.payload),
            });
            let message = Message.captureRecvPacket(clearPacket);
            message.ownerUid = uid;
            try {
                await persist(message);
            } catch (error) {
                console.warn('[IMSDK] 实时消息持久化失败，消息不会分发', {
                    channelId: (message.channel as any)?.channelID ?? null,
                    channelType: (message.channel as any)?.channelType ?? null,
                    // Content is intentionally undecoded on this path, so the
                    // captured raw type is the only safe source here.
                    contentType: message.receivedContentType ?? null,
                    cmd: (message.content as any)?.cmd ?? null,
                    fromUid: (message as any).fromUID ?? null,
                    errorClass: error instanceof Error ? error.name : 'unknown',
                    errorMessage: error instanceof Error ? error.message : String(error),
                });
                throw error;
            }
            assertCurrent();
            // ACK means durable raw receipt, including quarantined malformed
            // content. It does not claim a successful business projection.
            this.sdk.connectManager.sendPacket(ack);
            try {
                message.decodeCapturedReceivedPayload(this.sdk.messageContentManager);
            } catch (error) {
                if (!(error instanceof ReceivedMessageDecodeError)) throw error;
                console.warn('[IMSDK] durable received content quarantined', { errorClass: error.name });
                return;
            }
            if (message.contentType === MessageContentType.cmd) {
                console.log('[IMSDK] 收到 CMD 消息', {
                    channelId: (message.channel as any)?.channelID ?? null,
                    channelType: (message.channel as any)?.channelType ?? null,
                    fromUid: (message as any).fromUID ?? null,
                    cmd: (message.content as any)?.cmd ?? null,
                });
                this.notifyCMDListeners(message);
                return;
            }
            message = this.sdk.messageUpdateManager?.observeMessage(message) ?? message;
            this.notifyMessageListeners(message);

        } else if (packet instanceof SendackPacket) {
            if (!isCurrentConnection()) return;
            const epoch = this.receiveEpoch, uid = this.sdk.config.uid;
            const persist = this.sdk.config.persistReceivedSendack;
            const assertCurrent = () => {
                this.sdk.config.authorityGuard?.();
                if (epoch !== this.receiveEpoch || uid !== this.sdk.config.uid
                    || this.sdk.config.persistReceivedSendack !== persist || !isCurrentConnection()) {
                    throw new Error('SENDACK connection or identity retired');
                }
            };
            assertCurrent();
            if (!persist) throw new Error('Durable SENDACK handler is required');
            const sendack = packet as SendackPacket;
            const sending = this.sendingQueues.get(sendack.clientSeq);
            const receipt = Object.freeze({ clientSeq: sendack.clientSeq,
                clientMsgNo: sending?.clientMsgNo || '', messageId: sendack.messageID.toString(),
                messageSeq: sendack.messageSeq, reasonCode: sendack.reasonCode });
            await persist(receipt);
            assertCurrent();
            const current = this.sendingQueues.get(receipt.clientSeq);
            if (current && current !== sending) throw new Error('SENDACK sending packet replaced');
            // Publish the captured fields, never the caller's mutable packet.
            const delivered = new SendackPacket();
            Object.assign(delivered, { clientSeq: receipt.clientSeq, clientMsgNo: receipt.clientMsgNo,
                messageID: new BigNumber(receipt.messageId), messageSeq: receipt.messageSeq, reasonCode: receipt.reasonCode });
            this.sendingQueues.delete(receipt.clientSeq);
            this.notifyMessageStatusListeners(delivered);
        } else if (packet instanceof EventPacket) {
            if (!isCurrentConnection()) return;
            // Message-update events carry edit/reaction deltas for the active
            // conversation; dispatch them to listeners of this SDK instance.
            this.sdk.eventManager?.notifyEventListeners(new WKEvent(packet as EventPacket));
        }

    }

    // 同步消息
    async syncMessages(channel: Channel, opts: SyncOptions): Promise<ChannelMessageSyncPage> {
        this.sdk.config.authorityGuard?.()
        if (this.sdk.messageUpdateManager?.enabled) {
            const messages = await this.sdk.messageUpdateManager.syncMessages(channel, opts)
            return this.toSyncPage(channel, messages)
        }
        if (!this.sdk.config.provider.syncMessagesCallback) {
            throw new Error("没有设置当前 SDK 实例的 provider.syncMessagesCallback")
        }
        const response = await this.sdk.config.provider.syncMessagesCallback!(channel, opts)
        if (Array.isArray(response)) {
            return this.toSyncPage(channel, response as Message[])
        }
        return response as ChannelMessageSyncPage
    }

    /** The update-sync path returns messages without page metadata. */
    private toSyncPage(channel: Channel, messages: Message[]): ChannelMessageSyncPage {
        let start = MESSAGE_SEQ_ZERO
        let end = MESSAGE_SEQ_ZERO
        for (const message of messages) {
            if (!message.channel || !message.channel.isEqual(channel)) continue
            start = maxMessageSeq([start, message.messageSeq])
            end = maxMessageSeq([end, message.messageSeq])
        }
        return { messages, more: false, startMessageSeq: start, endMessageSeq: end }
    }

    /** Replace an acknowledged message's payload without sending a new message. */
    updateMessage(message: Message, content: MessageContent): Promise<Message> {
        if (!this.sdk.messageUpdateManager) {
            return Promise.reject(new Error('Message updating is not initialised'))
        }
        return this.sdk.messageUpdateManager.updateMessage(message, content)
    }

    addMessageUpdateListener(listener: MessageUpdateListener) {
        this.sdk.messageUpdateManager?.addListener(listener)
    }

    removeMessageUpdateListener(listener: MessageUpdateListener) {
        this.sdk.messageUpdateManager?.removeListener(listener)
    }

    async syncMessageExtras(channel: Channel, extraVersion: number) {
        this.sdk.config.authorityGuard?.()
        if (!this.sdk.config.provider.syncMessageExtraCallback) {
            throw new Error("没有设置当前 SDK 实例的 provider.syncMessageExtraCallback")
        }
        return this.sdk.config.provider.syncMessageExtraCallback!(channel, extraVersion, 100)
    }



    /**
     *  发送消息
     * @param content  消息内容
     * @param channel 频道对象
     * @param setting  发送设置
     * @returns 完整消息对象
     */
    async send(content: MessageContent, channel: Channel, setting?: Setting): Promise<Message> {
        const opts = new SendOptions()
        opts.setting = setting || new Setting()
        return this.sendWithOptions(content, channel, opts)
    }

    async sendWithOptions(content: MessageContent, channel: Channel, opts: SendOptions) {
        this.sdk.config.authorityGuard?.()
        this.sdk.connectManager.assertSendingAllowed()
        const packet = this.getSendPacketWithOptions(content, channel, opts)

        this.sendingQueues.set(packet.clientSeq, packet);

        const message = Message.fromSendPacket(packet, content, this.sdk.messageContentManager)
        message.ownerUid = this.sdk.config.uid
        if (content instanceof MediaMessageContent) {
            if(!content.file) { // 没有文件，直接上传
                console.log("媒体消息已有远端资源，跳过上传")
                this.sendSendPacket(packet)
            }else {
                console.log("开始上传")
                const task = this.sdk.config.provider.messageUploadTask(message)
                if (task) {
                    console.log("上传任务添加成功")
                    this.sdk.taskManager.addTask(task)
                }else {
                    console.log("没有实现上传数据源")
                }
            }

        } else {
            this.sendSendPacket(packet)
        }
        this.notifyMessageListeners(message)

        return message
    }

    enterTerminalConnectKick() {
        if (this.sendTimer) {
            clearInterval(this.sendTimer)
            this.sendTimer = null
        }
        this.sendPacketQueue = []
        this.sendingQueues.clear()
    }

    sendSendPacket(p: SendPacket) {
        this.sendPacketQueue.push(p)
        if(!this.sendTimer) {
            this.sendTimer = setInterval(() => {
                const sendData = new Array<number>()
                let sendCount  = 0
                while (this.sendPacketQueue.length > 0) {
                    const packet = this.sendPacketQueue.shift()
                    if(packet) {
                        const packetData = Array.from(this.sdk.config.proto.encode(packet))
                        sendData.push(...packetData)
                    }
                    sendCount++
                    if(sendCount >= this.sdk.config.sendCountOfEach) {
                        break
                    }
                }
                if(sendData.length > 0) {
                    this.sdk.connectManager.send(new Uint8Array(sendData))
                }
            }, this.sdk.config.sendFrequency)
        }
    }
    getSendPacket(content: MessageContent, channel: Channel, setting: Setting = new Setting()): SendPacket {
        const packet = new SendPacket();
        packet.setting = setting
        packet.reddot = true;
        packet.clientMsgNo = `${Guid.create().toString().replace(/-/gi, "")}3`
        packet.clientSeq = this.getClientSeq()
        packet.fromUID = this.sdk.config.uid || '';
        packet.channelID = channel.channelID;
        packet.channelType = channel.channelType
        packet.payload = content.encode()
        return packet
    }
    getSendPacketWithOptions(content: MessageContent, channel: Channel, opts: SendOptions = new SendOptions()): SendPacket {
        const setting =  opts.setting || new Setting()
        const packet = new SendPacket();
        packet.reddot = opts.reddot;
        packet.noPersist = opts.noPersist;
        packet.setting = setting
        packet.reddot = true;
        if (opts.clientMsgNo !== undefined && (!opts.clientMsgNo.trim() || opts.clientMsgNo.includes('\0'))) {
            throw new Error('Invalid preallocated client message number')
        }
        packet.clientMsgNo = opts.clientMsgNo ?? this.createClientMessageNo()
        packet.clientSeq = this.getClientSeq()
        packet.fromUID = this.sdk.config.uid || '';
        packet.channelID = channel.channelID;
        packet.channelType = channel.channelType
        packet.payload = content.encode()
        return packet
    }
    /** Allocate before durable local intent; retry reuses this identity. */
    createClientMessageNo(): string {
        return `${Guid.create().toString().replace(/-/gi, "")}_${this.sdk.config.clientMsgDeviceId}_3`
    }
    getClientSeq() {
        return ++this.clientSeq;
    }

    // 通知命令消息监听者
    notifyCMDListeners(message: Message) {
        if (this.cmdListeners) {
            this.cmdListeners.forEach((listener: (message: Message) => void) => {
                if (listener) {
                    listener(message);
                }
            });
        }
    }

    // 添加命令类消息监听
    addCMDListener(listener: MessageListener) {
        this.cmdListeners.push(listener);
    }
    removeCMDListener(listener: MessageListener) {
        const len = this.cmdListeners.length;
        for (let i = 0; i < len; i++) {
            if (listener === this.cmdListeners[i]) {
                this.cmdListeners.splice(i, 1)
                return
            }
        }
    }
    // 添加消息监听
    addMessageListener(listener: MessageListener) {
        this.listeners.push(listener);
    }
    // 移除消息监听
    removeMessageListener(listener: MessageListener) {
        const len = this.listeners.length;
        for (let i = 0; i < len; i++) {
            if (listener === this.listeners[i]) {
                this.listeners.splice(i, 1)
                return
            }
        }
    }
    // 通知消息监听者
    notifyMessageListeners(message: Message) {
        if (this.listeners) {
            this.listeners.forEach((listener: MessageListener) => {
                if (listener) {
                    listener(message);
                }
            });
        }
    }


    // 通知消息状态改变监听者
    notifyMessageStatusListeners(sendackPacket: SendackPacket) {
        if (this.sendStatusListeners) {
            this.sendStatusListeners.forEach((listener: (ack: SendackPacket) => void) => {
                if (listener) {
                    listener(sendackPacket);
                }
            });
        }
    }
    // 消息状态改变监听
    addMessageStatusListener(listener: MessageStatusListener) {
        this.sendStatusListeners.push(listener);
    }
    removeMessageStatusListener(listener: MessageStatusListener) {
        const len = this.sendStatusListeners.length;
        for (let i = 0; i < len; i++) {
            if (listener === this.sendStatusListeners[i]) {
                this.sendStatusListeners.splice(i, 1)
                return
            }
        }
    }

    // 将发送消息队列里的消息flush出去
    flushSendingQueue() {
        if (this.sendingQueues.size <= 0) {
            return;
        }
        console.log(`flush 发送队列内的消息。数量${this.sendingQueues.size}`);
        let clientSeqArray = new Array<number>();
        this.sendingQueues.forEach((value, key) => {
            clientSeqArray.push(key);
        })
        clientSeqArray = clientSeqArray.sort();

        for (const clientSeq of clientSeqArray) {
            const sendPacket = this.sendingQueues.get(clientSeq);
            if (sendPacket) {
                console.log("重试发送队列消息", { clientSeq: sendPacket.clientSeq })
                this.sdk.connectManager.sendPacket(sendPacket);
            }
        }

    }

    deleteMessageFromSendingQueue(clientSeq: number) {
        this.sendingQueues.delete(clientSeq)
    }

}

export class SendOptions {
    clientMsgNo?: string // 持久化发送意图预分配；无本地意图的控制消息可由 SDK 分配
    setting: Setting = new Setting() // setting
    noPersist: boolean = false // 是否不存储
    reddot: boolean = true // 是否显示红点

}
