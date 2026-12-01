import WKSDK from "./index"
import { ConnackPacket, ConnectPacket, DisconnectPacket, IProto, Packet, PacketType, PingPacket, SendPacket } from "./proto";
import { generateKeyPair, sharedKey } from 'curve25519-js';
import { Md5 } from "md5-typescript";
import { SecurityManager } from "./security";

import * as buffer from "buffer"
import { WKWebsocket } from "./websocket";
import { ReconnectPolicy } from "./reconnect_policy";
import type { ReconnectState } from "./reconnect_policy";

// import * as SignalClient from '@signalapp/signal-client';

/**
 * DH seeds must come from a cryptographically strong source. React Native has
 * no global WebCrypto in every runtime, so the host injects
 * `config.randomBytes`; WebCrypto is used when present and the handshake fails
 * closed instead of silently degrading to Math.random.
 */
function defaultRandomBytes(length: number): Uint8Array {
    const source: any = typeof globalThis !== 'undefined' ? (globalThis as any).crypto : undefined;
    if (source && typeof source.getRandomValues === 'function') {
        const out = new Uint8Array(length);
        source.getRandomValues(out);
        return out;
    }
    throw new Error('No secure random source available: configure WKConfig.randomBytes');
}

export enum ConnectStatus {
    Disconnect, // 断开连接
    Connected, // 连接成功
    Connecting, // 连接中
    ConnectFail, // 连接错误
    ConnectKick, // 连接被踢，服务器要求客户端断开（一般是账号在其他地方登录，被踢）
}

export  class ConnectionInfo {
    nodeId:number = 0
}

export type DisconnectInfo = Readonly<{
    reasonCode: number;
    reason: string;
}>;

export type ConnectStatusListener = (
    status: ConnectStatus,
    reasonCode?: number,
    connectionInfo?: ConnectionInfo,
    disconnectInfo?: DisconnectInfo,
) => void;
export type ConnectDelayListener = (delay: number) => void;
export type ReconnectStateListener = (state: ReconnectState) => void;

export class ConnectManager {
    private static readonly MAX_FRAME_BYTES = 512 * 1024;
    private static readonly MAX_PACKETS_PER_FRAME = 256;
    ws?: WKWebsocket;
    status: ConnectStatus = ConnectStatus.Disconnect;  // 连接状态
    connectStatusListeners: ConnectStatusListener[] = new Array(); // 连接状态监听
    connectDelayListeners: ConnectDelayListener[] = new Array(); // 连接延时监听
    reconnectStateListeners: ReconnectStateListener[] = new Array(); // 自动重试进度监听
    private readonly reconnectPolicy = new ReconnectPolicy();

    // reConnect 重连标记
    lockReconnect = false;
    pongRespTimeoutInterval = 3000; // pong返回超时间隔 单位毫秒
    pongRespTimer: any;
    connectTimeoutInterval = 10000; // WebSocket + CONNACK 单次连接超时
    connectTimeoutTimer: any;
    needReconnect = true; // 是否需要重连
    private terminalConnectKickValue = false;
    private terminalDisconnectInfoValue?: DisconnectInfo;
    private connectionAttempt = 0;
    pingRetryCount = 0; // ping重试次数
    pingMaxRetryCount = 3; // 最大重试三次ping
    reConnectTimeout!: any;
    heartTimer!: any;
    dhPrivateKey!: Uint8Array // dh 私钥

    private receiveBuffer: Uint8Array = new Uint8Array(0) // 接受数据临时缓存
    private receiveOffset = 0
    
    sendPacketQueue: Packet[] = [] // 发送队列
    sendTimer: any // 发送定时器

    pingTime: number = 0 // ping时间戳
    constructor(private sdk: WKSDK) {

    }

    public static shared() {
        return WKSDK.shared().connectManager;
    }

    stopHeart() {
        if (this.heartTimer) {
            clearInterval(this.heartTimer);
            this.heartTimer = null;
        }
    }
    stopReconnectTimer() {
        if (this.reConnectTimeout) {
            clearTimeout(this.reConnectTimeout);
            this.reConnectTimeout = null;
        }
    }
    stopConnectTimeoutTimer() {
        if (this.connectTimeoutTimer) {
            clearTimeout(this.connectTimeoutTimer);
            this.connectTimeoutTimer = null;
        }
    }
    // 重置心跳
    restHeart() {
        const self = this;
        if (this.heartTimer) {
            clearInterval(this.heartTimer);
        }
        if (this.pongRespTimer) {
            clearTimeout(this.pongRespTimer);
        }
        this.heartTimer = setInterval(() => {
            self.sendPing(); // 发送心跳包
            if (self.pingRetryCount > self.pingMaxRetryCount) {
                this.notifyConnectDelayListeners(9999); // 连接超时
                console.log('ping没有响应，断开连接。');
                self.onlyDisconnect();
                if (this.status === ConnectStatus.Disconnect) {
                    self.reConnect()
                }
            } else if (self.pingRetryCount > 1) {
                console.log(`第${self.pingRetryCount}次，尝试ping。`);
            }
        }, this.sdk.config.heartbeatInterval);
    }

    connect() {
        this.assertConnectAllowed()
        this.assertStableDeviceID()
        if (this.status === ConnectStatus.Connected || this.status === ConnectStatus.Connecting) return;
        this.needReconnect = true
        this.notifyReconnectStateListeners(this.reconnectPolicy.reset())
        this.onlyConnect()
    }

    /** 网络变化或用户手动操作时，重新开启一轮有限重试。 */
    restartReconnectCycle() {
        this.assertConnectAllowed()
        this.assertStableDeviceID()
        this.connectionAttempt += 1;
        this.needReconnect = false;
        this.stopHeart();
        this.stopReconnectTimer();
        this.stopConnectTimeoutTimer();
        this.lockReconnect = false;

        const previousSocket = this.ws;
        this.ws = undefined;
        previousSocket?.close();
        this.status = ConnectStatus.Disconnect;

        this.needReconnect = true;
        this.notifyReconnectStateListeners(this.reconnectPolicy.reset());
        this.reConnect(0);
    }

    onlyConnect() {

        this.assertConnectAllowed()
        this.assertStableDeviceID()

        if (this.status === ConnectStatus.Connecting || this.status === ConnectStatus.Connected) {
            console.log('已在连接中，不再进行连接.');
            return;
        }
        // Address resolution belongs to this connection attempt. Repeated connect()
        // calls and late provider callbacks must not create competing transports.
        const attempt = ++this.connectionAttempt;
        this.status = ConnectStatus.Connecting;
        let resolved = false;
        this.stopConnectTimeoutTimer();
        this.connectTimeoutTimer = setTimeout(() => {
            if (resolved || attempt !== this.connectionAttempt) return;
            this.connectionAttempt += 1;
            this.connectTimeoutTimer = null;
            this.status = ConnectStatus.Disconnect;
            this.notifyConnectStatusListeners(0);
            if (this.needReconnect) this.reConnect();
        }, this.connectTimeoutInterval);
        const connectResolved = (addr: string) => {
            if (resolved || attempt !== this.connectionAttempt || !this.needReconnect) return;
            resolved = true;
            this.connectWithAddr(addr);
        };
        try {
            const connectAddrCallback = this.sdk.config.provider.connectAddrCallback;
            if (connectAddrCallback) connectAddrCallback(connectResolved);
            else connectResolved(this.sdk.config.addr);
        } catch (error) {
            if (attempt === this.connectionAttempt) {
                this.connectionAttempt += 1;
                this.stopConnectTimeoutTimer();
                this.status = ConnectStatus.Disconnect;
            }
            throw error;
        }

    }

    connectWithAddr(addr: string) {
        this.assertConnectAllowed()
        this.assertStableDeviceID()
        this.connectionAttempt += 1;
        this.stopHeart();
        this.stopReconnectTimer();
        this.lockReconnect = false;
        const previousSocket = this.ws;
        this.ws = undefined;
        previousSocket?.close();
        this.status = ConnectStatus.Connecting;
        let socket: WKWebsocket;
        try {
            socket = new WKWebsocket(addr,this.sdk.config.platform);
        } catch (error) {
            console.warn("创建 WebSocket 失败，进入自动重连", {
                errorClass: error instanceof Error ? error.name : "unknown",
            });
            this.status = ConnectStatus.Disconnect;
            this.notifyConnectStatusListeners(0);
            if (this.needReconnect) {
                this.reConnect();
            }
            return;
        }
        this.ws = socket;
        const self = this;
        this.stopConnectTimeoutTimer();
        this.connectTimeoutTimer = setTimeout(() => {
            if (self.ws !== socket || self.status !== ConnectStatus.Connecting) {
                return;
            }
            console.warn(`IM 单次连接超过 ${self.connectTimeoutInterval}ms，进入自动重连`);
            self.connectTimeoutTimer = null;
            self.ws = undefined;
            try {
                socket.close();
            } catch (error) {
                console.warn("关闭超时 WebSocket 失败", {
                    errorClass: error instanceof Error ? error.name : "unknown",
                });
            }
            self.status = ConnectStatus.Disconnect;
            self.notifyConnectStatusListeners(0);
            if (self.needReconnect) {
                self.reConnect();
            }
        }, this.connectTimeoutInterval);
        socket.onopen(() => {
            if (self.ws !== socket) return;
            console.log('onopen...');
            self.receiveBuffer = new Uint8Array(0) // 重置缓存
            self.receiveOffset = 0

            const seed = this.sdk.config.randomBytes ? this.sdk.config.randomBytes(32) : defaultRandomBytes(32)
            const keyPair = generateKeyPair(seed)
            const pubKey = buffer.Buffer.from(keyPair.public).toString("base64")
            self.dhPrivateKey = keyPair.private

            const connectPacket = new ConnectPacket();
            connectPacket.clientKey = pubKey;
            connectPacket.version = this.sdk.config.protoVersion;
            connectPacket.deviceFlag = this.sdk.config.deviceFlag;
            connectPacket.deviceID = this.sdk.config.deviceID;
            connectPacket.clientTimestamp = new Date().getTime();
            connectPacket.uid = this.sdk.config.uid || '';
            connectPacket.token = this.sdk.config.token || '';
            const data = self.getProto().encode(connectPacket);
            socket.send(data);
        })

        socket.onmessage((data: any) => {
            if (self.ws !== socket) return;
            self.unpacket(new Uint8Array(data), (packets) => {
                for (const packetData of packets) {
                    self.onPacket(packetData);
                }
            })
        });
        socket.onclose((event)=>{
            if (self.ws !== socket) return;
            self.stopConnectTimeoutTimer();
            console.warn('IM WebSocket 连接关闭', {
                code: typeof event?.code === 'number' ? event.code : undefined,
                reason: typeof event?.reason === 'string' ? event.reason : undefined,
            });
            if (this.status !== ConnectStatus.Disconnect) {
                this.status = ConnectStatus.Disconnect;
                this.notifyConnectStatusListeners(0);
            }

            if (self.needReconnect) {
                this.reConnect();
            }
        })
        socket.onerror((event)=>{
            if (self.ws !== socket) return;
            self.stopConnectTimeoutTimer();
            console.warn('IM WebSocket 连接出错', {
                message: typeof (event as any)?.message === 'string'
                    ? (event as any).message
                    : undefined,
                type: typeof event?.type === 'string' ? event.type : undefined,
            });
            if (this.status !== ConnectStatus.Disconnect) {
                this.status = ConnectStatus.Disconnect;
                this.notifyConnectStatusListeners(0);
            }
            if (self.needReconnect) {
                this.reConnect();
            }
        });
    }

    /* tslint:disable */
    stringToUint(str: string) {
        const string = unescape(encodeURIComponent(str));
        const charList = string.split('');
        const uintArray = new Array();
        for (let i = 0; i < charList.length; i++) {
            uintArray.push(charList[i].charCodeAt(0));
        }
        return uintArray;
    }

    connected() {
        return this.status == ConnectStatus.Connected
    }

    disconnect() {
        this.needReconnect = false
        console.log("断开不再重连")
        this.onlyDisconnect()
        this.notifyReconnectStateListeners(this.reconnectPolicy.reset())
    }

    destroy() {
        this.connectionAttempt += 1;
        this.needReconnect = false
        this.stopHeart();
        this.stopReconnectTimer();
        this.stopConnectTimeoutTimer();
        if (this.pongRespTimer) {
            clearTimeout(this.pongRespTimer);
            this.pongRespTimer = null;
        }
        if (this.ws) {
            this.ws.close();
            this.ws = undefined;
        }
        this.status = ConnectStatus.Disconnect;
        this.receiveBuffer = new Uint8Array(0)
        this.receiveOffset = 0
        this.sendPacketQueue = []
        this.connectStatusListeners = []
        this.connectDelayListeners = []
        this.reconnectStateListeners = []
        this.terminalConnectKickValue = false;
        this.terminalDisconnectInfoValue = undefined;
    }

    onlyDisconnect() {
        this.connectionAttempt += 1;
        this.stopHeart();
        this.stopReconnectTimer();
        this.stopConnectTimeoutTimer();
        const previousSocket = this.ws;
        this.ws = undefined;
        previousSocket?.close();
        if (!this.terminalConnectKickValue) {
            this.status = ConnectStatus.Disconnect;
        }

    }

    // 重连
    reConnect(delayMs = 3000) {
        if (this.terminalConnectKickValue || this.lockReconnect || !this.needReconnect) {
            return;
        }

        const reconnectState = this.reconnectPolicy.beginAttempt();
        this.notifyReconnectStateListeners(reconnectState);
        if (reconnectState.status === "exhausted") {
            console.log(`IM 自动重连已达到上限（${reconnectState.maxAttempts} 次）`);
            this.needReconnect = false;
            this.stopReconnectTimer();
            return;
        }

        console.log(`开始第 ${reconnectState.attempt}/${reconnectState.maxAttempts} 次重连`);
        this.lockReconnect = true;
        if (this.reConnectTimeout) {
            clearTimeout(this.reConnectTimeout);
        }
        const self = this;
        this.reConnectTimeout = setTimeout(() => {
            if (!self.needReconnect) {
                self.lockReconnect = false;
                return;
            }
            self.stopConnectTimeoutTimer();
            const previousSocket = self.ws;
            self.ws = undefined;
            previousSocket?.close();
            self.status = ConnectStatus.Disconnect;
            self.lockReconnect = false;
            self.onlyConnect();
        }, delayMs);
    }

    wssend(message: SendPacket) {
        this.assertSendingAllowed();
        this.ws?.send(this.getProto().encode(message));
    }

    unpacket(data: Uint8Array, callback: (data: Uint8Array[]) => void) {
        try {
            if (data.byteLength > ConnectManager.MAX_FRAME_BYTES) {
                throw new Error("WS_FRAME_TOO_LARGE")
            }
            const pending = this.receiveBuffer.length - this.receiveOffset
            if (pending + data.byteLength > ConnectManager.MAX_FRAME_BYTES) {
                throw new Error("WS_FRAME_TOO_LARGE")
            }
            if (pending === 0) {
                this.receiveBuffer = data
                this.receiveOffset = 0
            } else {
                const merged = new Uint8Array(pending + data.byteLength)
                merged.set(this.receiveBuffer.subarray(this.receiveOffset), 0)
                merged.set(data, pending)
                this.receiveBuffer = merged
                this.receiveOffset = 0
            }

            const packets: Uint8Array[] = []
            while (this.receiveOffset < this.receiveBuffer.length) {
                if (packets.length >= ConnectManager.MAX_PACKETS_PER_FRAME) {
                    throw new Error("WS_TOO_MANY_PACKETS")
                }
                const result = this.unpackOne(this.receiveBuffer, this.receiveOffset)
                if (result === null) break
                if (result.packet !== null) packets.push(result.packet)
                this.receiveOffset = result.nextOffset
            }
            if (this.receiveOffset > 0) {
                this.receiveBuffer = this.receiveOffset >= this.receiveBuffer.length
                    ? new Uint8Array(0)
                    : this.receiveBuffer.slice(this.receiveOffset)
                this.receiveOffset = 0
            }
            if (packets.length > 0) callback(packets)
        } catch (error) {
            console.log("解码数据异常", {
                errorClass: error instanceof Error ? error.name : "unknown",
                errorMessage: error instanceof Error ? error.message : undefined,
                receivedBytes: data.byteLength,
                firstHeaderByte: data.byteLength > 0 ? data[0] : undefined,
            })
            this.receiveBuffer = new Uint8Array(0)
            this.receiveOffset = 0
            this.reConnect()
        }
    }

    unpackOne(
        data: Uint8Array,
        offset: number,
    ): { packet: Uint8Array | null; nextOffset: number } | null {
        if (offset >= data.length) return null
        const header = data[offset]
        const packetType = header >> 4
        if (packetType == PacketType.PONG) {
            return { packet: data.subarray(offset, offset + 1), nextOffset: offset + 1 }
        }

        let pos = offset + 1
        let remLength = 0
        let multiplier = 1
        let lengthBytes = 0
        let hasLength = false
        do {
            if (pos >= data.length) return null
            const digit = data[pos++]
            remLength += ((digit & 127) * multiplier)
            multiplier *= 128
            lengthBytes += 1
            if (lengthBytes > 4) throw new Error("WS_FRAME_LENGTH_INVALID")
            hasLength = (digit & 0x80) != 0
        } while (hasLength)

        const packetLength = (pos - offset) + remLength
        if (packetLength > ConnectManager.MAX_FRAME_BYTES) {
            throw new Error("WS_FRAME_TOO_LARGE")
        }
        if (offset + packetLength > data.length) return null
        return {
            packet: data.subarray(offset, offset + packetLength),
            nextOffset: offset + packetLength,
        }
    }

    onPacket(data: Uint8Array) {
        const p = this.getProto().decode(data);
        if (p.packetType === PacketType.CONNACK) {
            const connackPacket = p as ConnackPacket;
            this.stopConnectTimeoutTimer();
            if (connackPacket.reasonCode === 1) {
                console.log("IM 连接成功");

                this.status = ConnectStatus.Connected;
                this.pingRetryCount = 0;
                this.needReconnect = true;
                this.lockReconnect = false;
                this.stopReconnectTimer();
                this.notifyReconnectStateListeners(this.reconnectPolicy.reset());
                // 连接成功
                this.restHeart(); // 开启心跳

                const serverPubKey = Uint8Array.from(buffer.Buffer.from(connackPacket.serverKey, "base64"))

                const secret = sharedKey(this.dhPrivateKey, serverPubKey)

                const secretBase64 = buffer.Buffer.from(secret).toString("base64")

                const aesKeyFull = Md5.init(secretBase64)
                this.sdk.securityManager.aesKey = aesKeyFull.substring(0, 16)
                if (connackPacket.salt && connackPacket.salt.length > 16) {
                    this.sdk.securityManager.aesIV = connackPacket.salt.substring(0, 16)
                } else {
                    this.sdk.securityManager.aesIV = connackPacket.salt;
                }
                this.sdk.chatManager.flushSendingQueue() // 将发送队列里的消息flush出去
            } else {
                console.log('连接失败！错误->', connackPacket.reasonCode);
                this.status = ConnectStatus.ConnectFail;
                this.needReconnect = false; // IM端返回连接失败就不再进行重连。
            }
            this.notifyConnectStatusListeners(connackPacket.reasonCode,connackPacket);
        } else if (p.packetType === PacketType.PONG) {
            this.pingRetryCount = 0;
            this.notifyConnectDelayListeners(Date.now()-this.pingTime)
        } else if (p.packetType === PacketType.DISCONNECT) {
            const disconnectPacket = (p as DisconnectPacket)
            const disconnectInfo: DisconnectInfo = Object.freeze({
                reasonCode: disconnectPacket.reasonCode,
                reason: disconnectPacket.reason || "",
            });
            console.log('服务器要求断开连接', { reasonCode: disconnectInfo.reasonCode });
            if (disconnectPacket.reasonCode === 12) {
                this.enterTerminalConnectKick(disconnectInfo);
            } else {
                this.stopHeart();
                this.stopConnectTimeoutTimer();
                this.status = ConnectStatus.Disconnect;
                this.notifyConnectStatusListeners(
                    disconnectPacket.reasonCode,
                    undefined,
                    disconnectInfo,
                );
                const previousSocket = this.ws;
                this.ws = undefined;
                previousSocket?.close();
                if (this.needReconnect) this.reConnect();
            }

        }

        const sourceSocket = this.ws;
        void this.sdk.chatManager.onPacket(p, () => this.ws === sourceSocket && sourceSocket !== undefined)
            .catch(error => console.warn('[IMSDK] receive processing failed', {
                errorClass: error instanceof Error ? error.name : 'unknown',
            }))

    }

    sendPing() {
        if (this.terminalConnectKickValue) return;
        this.pingRetryCount++;
        this.pingTime = Date.now();
        this.sendPacket(new PingPacket())
    }

    sendPacket(p: Packet) {
        this.assertSendingAllowed();
        this.send(this.getProto().encode(p))
    }

    send(data: Uint8Array) {
        this.assertSendingAllowed();
        this.ws?.send(data)
    }

    get hasTerminalConnectKick(): boolean {
        return this.terminalConnectKickValue;
    }

    get terminalDisconnectInfo(): DisconnectInfo | undefined {
        return this.terminalDisconnectInfoValue;
    }

    /** 仅允许上层在已验证的新业务会话/显式恢复流程中调用。 */
    resetTerminalConnectKick(): void {
        this.terminalConnectKickValue = false;
        this.terminalDisconnectInfoValue = undefined;
        this.status = ConnectStatus.Disconnect;
        this.lockReconnect = false;
        this.notifyReconnectStateListeners(this.reconnectPolicy.reset());
    }

    assertSendingAllowed(): void {
        if (this.terminalConnectKickValue) {
            throw new Error("IM_TERMINAL_CONNECT_KICK");
        }
    }

    private assertConnectAllowed(): void {
        this.sdk.config.assertReceiveReady?.();
        if (this.terminalConnectKickValue) {
            throw new Error("IM_TERMINAL_CONNECT_KICK");
        }
    }

    private assertStableDeviceID(): void {
        if (!/^wk1_[a-f0-9]{40}$/.test(this.sdk.config.deviceID || "")) {
            throw new Error("IM_STABLE_DEVICE_ID_INVALID");
        }
    }

    private enterTerminalConnectKick(disconnectInfo: DisconnectInfo): void {
        this.terminalConnectKickValue = true;
        this.terminalDisconnectInfoValue = disconnectInfo;
        this.needReconnect = false;
        this.lockReconnect = false;
        this.stopHeart();
        this.stopReconnectTimer();
        this.stopConnectTimeoutTimer();
        if (this.pongRespTimer) {
            clearTimeout(this.pongRespTimer);
            this.pongRespTimer = null;
        }
        this.sdk.chatManager.enterTerminalConnectKick();
        this.status = ConnectStatus.ConnectKick;
        this.notifyConnectStatusListeners(
            disconnectInfo.reasonCode,
            undefined,
            disconnectInfo,
        );
        const previousSocket = this.ws;
        this.ws = undefined;
        previousSocket?.close();
    }

    getProto(): IProto {
        return this.sdk.config.proto
    }

    // 添加连接状态监听
    addConnectStatusListener(listener: ConnectStatusListener) {
        this.connectStatusListeners.push(listener);
    }
    removeConnectStatusListener(listener: ConnectStatusListener) {
        const len = this.connectStatusListeners.length;
        for (let i = 0; i < len; i++) {
            if (listener === this.connectStatusListeners[i]) {
                this.connectStatusListeners.splice(i, 1)
                return
            }
        }
    }
    
    // 添加连接延时监听
    addConnectDelayListener(listener: ConnectDelayListener) {
        this.connectDelayListeners.push(listener);
    }
    removeConnectDelayListener(listener: ConnectDelayListener) {
        const len = this.connectDelayListeners.length;
        for (let i = 0; i < len; i++) {
            if (listener === this.connectDelayListeners[i]) {
                this.connectDelayListeners.splice(i, 1)
                return
            }
        }
    }

    getReconnectState(): ReconnectState {
        return this.reconnectPolicy.snapshot();
    }

    addReconnectStateListener(listener: ReconnectStateListener) {
        this.reconnectStateListeners.push(listener);
    }

    removeReconnectStateListener(listener: ReconnectStateListener) {
        const index = this.reconnectStateListeners.indexOf(listener);
        if (index >= 0) {
            this.reconnectStateListeners.splice(index, 1);
        }
    }

    notifyReconnectStateListeners(state: ReconnectState) {
        this.reconnectStateListeners.forEach((listener) => listener(state));
    }


    notifyConnectStatusListeners(
        reasonCode: number,
        connectackPacket?: ConnackPacket,
        disconnectInfo?: DisconnectInfo,
    ) {
        if (this.connectStatusListeners) {
            this.connectStatusListeners.forEach((listener: ConnectStatusListener) => {
                if (listener) {
                    let connectionInfo = new ConnectionInfo()
                    if(connectackPacket && connectackPacket.nodeId) {
                        connectionInfo.nodeId = connectackPacket.nodeId.toNumber()
                    }
                    listener(this.status, reasonCode, connectionInfo, disconnectInfo);
                }
            });
        }
    }

    notifyConnectDelayListeners(delay: number) {
        if(this.connectDelayListeners) {
            this.connectDelayListeners.forEach((listener: ConnectDelayListener) => {
                if(listener) {
                    listener(delay)
                }
            })
        }
    }


    close() {
        this.ws?.close();
    }
}
