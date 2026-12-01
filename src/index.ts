import { MessageContentType } from './const';
import { ConnectManager } from './connect_manager';
import { ChatManager } from './chat_manager';
import { ChannelManager } from './channel_manager';
import { TaskManager } from './task';
import { ConversationManager } from './conversation_manager';
import { SecurityManager } from './security';

import {
  Channel,
  ChannelInfo,
  MediaMessageContent,
  Message,
  MessageContent,
  MessageContentManager,
  CMDContent,
  MessageSignalContent,
  MessageText,
  SystemContent,
  MessageImage,
  setDefaultContentManager,
} from './model';
import { ReminderManager } from './reminder_manager';
import { WKConfig } from './config';
import { ReceiptManager } from './receipt_manager';
import { WKEventManager } from './event_manager';
import { MessageUpdateManager } from './message_updates';
import Proto from './proto';

export default class WKSDK {
  config!: WKConfig;
  messageContentManager!: MessageContentManager;
  connectManager!: ConnectManager;
  chatManager!: ChatManager;
  channelManager!: ChannelManager;
  taskManager!: TaskManager;
  conversationManager!: ConversationManager;
  reminderManager!: ReminderManager;
  securityManager!: SecurityManager;
  receiptManager!: ReceiptManager;
  eventManager!: WKEventManager;
  messageUpdateManager!: MessageUpdateManager;
  private static instance: WKSDK;

  /**
   * Every Link-U runtime owns an isolated SDK graph: account A and an
   * ambassador account must never share sockets, keys or conversation state.
   * `shared()` stays as the compatibility entry for single-account callers.
   */
  public static create() {
    const sdk = new WKSDK();
    sdk.init();
    return sdk;
  }

  public static shared() {
    if (!this.instance) {
      this.instance = WKSDK.create();
    }
    return this.instance;
  }

  private init() {
    this.config = new WKConfig();
    this.taskManager = new TaskManager();
    this.messageContentManager = new MessageContentManager();
    setDefaultContentManager(this.messageContentManager);
    this.securityManager = new SecurityManager();
    this.config.proto = new Proto(this.securityManager);
    this.connectManager = new ConnectManager(this);
    this.channelManager = new ChannelManager(this);
    this.chatManager = new ChatManager(this);
    this.conversationManager = new ConversationManager(this);
    this.reminderManager = new ReminderManager(this);
    this.receiptManager = new ReceiptManager(this, this.config.receiptFlushInterval);
    this.eventManager = new WKEventManager();
    this.messageUpdateManager = new MessageUpdateManager(this);

    this.registerFactor((contentType: number): MessageContent | undefined => {
      if (this.isSystemMessage(contentType)) {
        return new SystemContent();
      }
      if (contentType === MessageContentType.cmd) {
        return new CMDContent();
      }
      return;
    });

    // 注册文本消息
    this.register(MessageContentType.text, () => new MessageText());
    // 注册图片消息
    this.register(MessageContentType.image, () => new MessageImage());
    this.register(MessageContentType.signalMessage, () => new MessageSignalContent());
  }
  // 注册消息正文
  register(contentType: number, handler: (contentType?: number) => MessageContent) {
    this.messageContentManager.register(contentType, handler);
  }
  registerFactor(factor: (contentType: number) => MessageContent | undefined) {
    this.messageContentManager.registerFactor(factor);
  }

  getMessageContent(contentType: number): MessageContent {
    return this.messageContentManager.getMessageContent(contentType);
  }

  // 是否是系统消息
  isSystemMessage(contentType: number) {
    return contentType >= 1000 && contentType <= 2000; // 大于等于1000 小于等于2000的为系统消息
  }

  // 连接IM
  connect() {
    this.connectManager.connect();
  }
  // 断开链接
  disconnect() {
    this.connectManager.disconnect();
  }

  destroy() {
    this.connectManager.destroy();
    this.chatManager.destroy();
    this.receiptManager.destroy();
  }

  newMessageText(text: string) {
    return new MessageText(text);
  }
  newChannel(channelID: string, channelType: number) {
    return new Channel(channelID, channelType);
  }
  newMessage() {
    return new Message();
  }

  newChannelInfo() {
    return new ChannelInfo();
  }

  newMediaMessageContent() {
    return new MediaMessageContent();
  }

  newMessageContent() {
    return new MessageContent();
  }
}

export { default as WKSDK } from './index';

export * from './model';
export * from './const';
export * from './conversation_manager';
export * from './connect_manager';
export * from './index';
export * from './proto';
export * from './chat_manager';
export * from './task';
export * from './channel_manager';
export * from './provider';
export * from './config';
export * from './messageSeq';
export * from './reconnect_policy';
export * from './event_manager';
export * from './message_updates';
export * from './message_editing_http';
export * from './version';

// Wire-level building blocks. They stay exported because transport-level
// integrations and the contract test-suite need to build and inspect WKProto
// frames directly; higher level code should keep using WKSDK instead.
export { default as Proto } from './proto';
export { default as Encoder } from './encoder';
export { default as Decoder } from './decoder';
export { SecurityManager } from './security';
