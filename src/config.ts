import type { Message } from './model';
import type { IProto, ReceivedSendack } from './proto';
import { Provider } from './provider';
import { SDK_VERSION } from './version';

export class WKConfig {
  constructor() {
    this.provider = new Provider();
  }
  debug: boolean = false; // 是否开启debug模式
  addr!: string; // 连接地址
  uid?: string; // 用户uid
  token?: string; // 认证token
  deviceID!: string; // 当前安装派生的稳定设备ID；连接前必须显式配置
  readonly protoVersion = 6 as const; // WKProto v6 是唯一受支持的协议版本
  deviceFlag = 1; // 设备标识  0: app 1. web 2. pc
  proto!: IProto;
  heartbeatInterval: number = 60000; // 心跳频率 单位毫秒
  provider!: Provider;
  receiptFlushInterval: number = 2000; // 回执flush间隔 单位为毫秒ms
  sdkVersion = SDK_VERSION; // SDK版本号
  platform?: any; // 运行平台的全局对象，比如unapp的是 uni ， 微信的是 wx
  sendFrequency = 100; // 发送频率 单位为毫秒ms
  sendCountOfEach = 5; // 每次同时发送消息数量
  clientMsgDeviceId = 0; // 客户端消息设备id, 如果设置了每条消息的clientMsgNo里将带这个标记
  /** Mandatory for realtime receive. Resolves only after the raw envelope is
   * durable; it must not depend on custom content decoding or UI readiness. */
  persistReceivedMessage?: (message: Message) => Promise<void>;
  /** Resolves after a SENDACK and its SDK-local client identity are durable. */
  persistReceivedSendack?: (receipt: Readonly<ReceivedSendack>) => Promise<void>;
  assertReceiveReady?: () => void; // Runtime blocks opening/reopening sockets until the account archive is writable.
  authorityGuard?: () => void; // runtime 注入的 session/credential 同步权限围栏
  /** Optional host-provided CSPRNG (React Native injects expo-crypto here). */
  randomBytes?: (length: number) => Uint8Array;
  /** Optional clock override so hosts can share one time source with the UI. */
  now?: () => number;
}
