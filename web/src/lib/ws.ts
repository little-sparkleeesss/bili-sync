import { toast } from 'svelte-sonner';
import { get } from 'svelte/store';
import { authEnabled, getStoredToken, loadAuthStatus, wsCsrfToken } from './stores/auth';
import type { SysInfo, TaskStatus } from './types';

// 支持的事件类型
export enum EventType {
	Logs = 'logs',
	Tasks = 'tasks',
	SysInfo = 'sysInfo'
}

// 服务器事件响应格式
interface ServerEvent {
	logs?: string;
	tasks?: TaskStatus;
	sysInfo?: SysInfo;
}

// 客户端事件请求格式
interface ClientEvent {
	subscribe?: EventType;
	unsubscribe?: EventType;
}

// 回调函数类型定义
type LogsCallback = (data: string) => void;
type TasksCallback = (data: TaskStatus) => void;
type SysInfoCallback = (data: SysInfo) => void;

// 与后端 token.as_bytes() 比对, 使用 UTF-8 字节做 base64URL no padding 编码
function encodeToken(token: string): string {
	const bytes = new TextEncoder().encode(token);
	let binary = '';
	for (const byte of bytes) {
		binary += String.fromCharCode(byte);
	}
	return btoa(binary).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

export class WebSocketManager {
	private static instance: WebSocketManager;
	private socket: WebSocket | null = null;
	private connected = false;
	private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
	private reconnectAttempts = 0;
	private maxReconnectAttempts = 5;
	private baseReconnectDelay = 1000;

	private logsSubscribers: Set<LogsCallback> = new Set();
	private tasksSubscribers: Set<TasksCallback> = new Set();
	private sysInfoSubscribers: Set<SysInfoCallback> = new Set();

	private subscribedEvents: Set<EventType> = new Set();
	private connectionPromise: Promise<void> | null = null;
	private pendingReject: ((reason: Error) => void) | null = null;

	private constructor() {}

	public static getInstance(): WebSocketManager {
		if (!WebSocketManager.instance) {
			WebSocketManager.instance = new WebSocketManager();
		}
		return WebSocketManager.instance;
	}

	// 连接 WebSocket
	public connect(): Promise<void> {
		if (this.connected) return Promise.resolve();
		if (this.connectionPromise) return this.connectionPromise;

		const urlProtocol = window.location.protocol === 'https:' ? 'wss://' : 'ws://';
		let url = `${urlProtocol}${window.location.host}/api/ws`;
		const token = get(authEnabled) ? getStoredToken() || '' : '';
		// 内置鉴权开启但未保存 token 时不发起注定失败的握手, 避免无意义的 401 与重试报错
		if (get(authEnabled) && !token) {
			return Promise.resolve();
		}
		// 关闭内置鉴权时携带后端下发的 CSWSH 令牌, 避免浏览器 WS 握手缺少 Sec-Fetch-Site 时被反代改写 Host 误伤
		const csrfToken = get(wsCsrfToken);
		if (!get(authEnabled) && csrfToken) {
			url += `?csrf=${encodeURIComponent(csrfToken)}`;
		}

		let socket: WebSocket;
		try {
			// 关闭鉴权或无 token 时不传子协议, 避免空子协议导致构造函数抛错
			socket = token ? new WebSocket(url, encodeToken(token)) : new WebSocket(url);
		} catch (error) {
			console.error('Failed to create WebSocket:', error);
			toast.error('创建 WebSocket 连接失败，请检查网络或稍后重试');
			this.scheduleReconnect();
			return Promise.reject(error);
		}
		this.socket = socket;

		const connection = new Promise<void>((resolve, reject) => {
			this.pendingReject = reject;
			socket.onopen = () => {
				if (this.socket !== socket) return;
				this.pendingReject = null;
				this.connectionPromise = null;
				this.connected = true;
				this.reconnectAttempts = 0;
				this.clearReconnectTimer();
				this.resubscribeEvents();
				resolve();
			};

			socket.onmessage = this.handleMessage.bind(this);

			socket.onclose = () => {
				if (this.socket !== socket) return;
				this.pendingReject?.(new Error('WebSocket closed before open'));
				this.pendingReject = null;
				this.connectionPromise = null;
				this.connected = false;
				this.scheduleReconnect();
			};

			socket.onerror = (error) => {
				if (this.socket !== socket) return;
				this.pendingReject?.(new Error('WebSocket error'));
				this.pendingReject = null;
				this.connectionPromise = null;
				console.error('WebSocket error:', error);
				toast.error('WebSocket 连接发生错误，请检查网络或稍后重试');
			};
		});
		this.connectionPromise = connection;
		return connection;
	}

	private handleMessage(event: MessageEvent): void {
		try {
			const data = JSON.parse(event.data) as ServerEvent;

			if (data.logs !== undefined) {
				this.notifyLogsSubscribers(data.logs);
			} else if (data.tasks !== undefined) {
				this.notifyTasksSubscribers(data.tasks);
			} else if (data.sysInfo !== undefined) {
				this.notifySysInfoSubscribers(data.sysInfo);
			}
		} catch (error) {
			console.error('Failed to parse WebSocket message:', error, event.data);
			toast.error('解析 WebSocket 消息失败', {
				description: `消息内容：${event.data}\n错误信息：${error instanceof Error ? error.message : String(error)}`
			});
		}
	}

	private async sendMessage(message: ClientEvent): Promise<void> {
		if (!this.connected) {
			try {
				await this.connect();
			} catch {
				return;
			}
		}

		if (!this.connected || !this.socket) return;

		try {
			this.socket.send(JSON.stringify(message));
		} catch (error) {
			console.error('Failed to send message:', error);
			toast.error('发送 WebSocket 消息失败', {
				description: `消息内容：${JSON.stringify(message)}\n错误信息：${error instanceof Error ? error.message : String(error)}`
			});
		}
	}

	private async subscribe(eventType: EventType): Promise<void> {
		if (this.subscribedEvents.has(eventType)) return;

		// 先记录订阅, 连接成功 onopen 时统一补发
		this.subscribedEvents.add(eventType);
		if (this.connected) {
			await this.sendMessage({ subscribe: eventType });
			return;
		}
		// 新订阅主动发起连接时重置重试预算, 定时器驱动的重试仍累计
		this.reconnectAttempts = 0;
		try {
			await this.connect();
		} catch {
			// 连接失败时保留订阅记录, 后续重连成功后补发
		}
	}

	// 取消订阅事件
	private async unsubscribe(eventType: EventType): Promise<void> {
		if (!this.subscribedEvents.has(eventType)) return;

		this.subscribedEvents.delete(eventType);
		if (this.connected) {
			await this.sendMessage({ unsubscribe: eventType });
		} else if (this.subscribedEvents.size === 0) {
			this.clearReconnectTimer();
		}
	}

	private async resubscribeEvents(): Promise<void> {
		await Promise.all(
			Array.from(this.subscribedEvents).map(async (eventType) => {
				await this.sendMessage({ subscribe: eventType });
			})
		);
	}

	private clearReconnectTimer(): void {
		if (this.reconnectTimer !== null) {
			clearTimeout(this.reconnectTimer);
			this.reconnectTimer = null;
		}
	}

	private scheduleReconnect(): void {
		this.clearReconnectTimer();

		if (this.subscribedEvents.size === 0) return;

		if (this.reconnectAttempts >= this.maxReconnectAttempts) {
			console.log('Max reconnect attempts reached');
			return;
		}

		const delay = this.baseReconnectDelay * Math.pow(2, this.reconnectAttempts);
		console.log(`Scheduling reconnect in ${delay}ms`);

		this.reconnectTimer = setTimeout(() => {
			this.reconnectTimer = null;
			if (this.connected) return;
			this.reconnectAttempts++;
			void (async () => {
				// 关闭内置鉴权时, 后端重启会轮换 CSWSH 令牌, 重连前先刷新
				if (!get(authEnabled)) {
					try {
						await loadAuthStatus();
					} catch {
						// 刷新失败时仍尝试连接
					}
				}
				if (this.connected) return;
				await this.connect().catch(() => {});
			})();
		}, delay);
	}

	public subscribeToLogs(callback: LogsCallback): () => void {
		this.logsSubscribers.add(callback);

		if (this.logsSubscribers.size === 1) {
			this.subscribe(EventType.Logs);
		}

		return () => {
			this.logsSubscribers.delete(callback);
			if (this.logsSubscribers.size === 0) {
				this.unsubscribe(EventType.Logs);
			}
		};
	}

	// 订阅任务状态
	public subscribeToTasks(callback: TasksCallback): () => void {
		this.tasksSubscribers.add(callback);

		if (this.tasksSubscribers.size === 1) {
			this.subscribe(EventType.Tasks);
		}

		return () => {
			this.tasksSubscribers.delete(callback);
			if (this.tasksSubscribers.size === 0) {
				this.unsubscribe(EventType.Tasks);
			}
		};
	}

	public subscribeToSysInfo(callback: SysInfoCallback): () => void {
		this.sysInfoSubscribers.add(callback);

		if (this.sysInfoSubscribers.size === 1) {
			this.subscribe(EventType.SysInfo);
		}

		return () => {
			this.sysInfoSubscribers.delete(callback);
			if (this.sysInfoSubscribers.size === 0) {
				this.unsubscribe(EventType.SysInfo);
			}
		};
	}

	private notifyLogsSubscribers(data: string): void {
		this.logsSubscribers.forEach((callback) => {
			try {
				callback(data);
			} catch (error) {
				console.error('Error in logs subscriber callback:', error);
			}
		});
	}

	private notifyTasksSubscribers(data: TaskStatus): void {
		this.tasksSubscribers.forEach((callback) => {
			try {
				callback(data);
			} catch (error) {
				console.error('Error in tasks subscriber callback:', error);
			}
		});
	}

	private notifySysInfoSubscribers(data: SysInfo): void {
		this.sysInfoSubscribers.forEach((callback) => {
			try {
				callback(data);
			} catch (error) {
				console.error('Error in sysInfo subscriber callback:', error);
			}
		});
	}

	// 鉴权模式或 token 变化后重建连接, 保留现有订阅和回调
	public reconnect(): void {
		this.closeSocket();
		this.reconnectAttempts = 0;
		if (this.subscribedEvents.size > 0) {
			this.connect().catch(() => {});
		}
	}

	private closeSocket(): void {
		this.clearReconnectTimer();
		this.pendingReject?.(new Error('WebSocket connection closed'));
		this.pendingReject = null;

		if (this.socket) {
			const socket = this.socket;
			this.socket = null;
			socket.onopen = null;
			socket.onmessage = null;
			socket.onclose = null;
			socket.onerror = null;
			socket.close();
		}

		this.connected = false;
		this.connectionPromise = null;
	}

	public disconnect(): void {
		this.closeSocket();
		this.reconnectAttempts = 0;
	}
}

export const wsManager = WebSocketManager.getInstance();
