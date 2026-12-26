import type { ApiResponse, AuthStatusResponse } from '$lib/types';
import { writable } from 'svelte/store';

// 内置 Token 鉴权状态, 启动时通过公开的 /api/auth/status 接口获取
export const authEnabled = writable<boolean>(true);

// 关闭内置鉴权时后端下发的 WebSocket CSWSH 令牌
export const wsCsrfToken = writable<string | null>(null);

const AUTH_TOKEN_KEY = 'authToken';
const AUTH_STATUS_TIMEOUT_MS = 10_000;

// localStorage 被禁用或抛异常时回退到内存态
let memoryToken: string | null = null;

export function getStoredToken(): string | null {
	if (memoryToken !== null) return memoryToken;
	try {
		return typeof localStorage === 'undefined' ? null : localStorage.getItem(AUTH_TOKEN_KEY);
	} catch {
		return null;
	}
}

export function setStoredToken(token?: string) {
	memoryToken = token || null;
	try {
		if (typeof localStorage === 'undefined') return;
		if (token) {
			localStorage.setItem(AUTH_TOKEN_KEY, token);
		} else {
			localStorage.removeItem(AUTH_TOKEN_KEY);
		}
	} catch {
		// 忽略存储错误
	}
}

export async function loadAuthStatus(): Promise<void> {
	const controller = new AbortController();
	const timer = setTimeout(() => controller.abort(), AUTH_STATUS_TIMEOUT_MS);
	try {
		const response = await fetch('/api/auth/status', {
			cache: 'no-store',
			signal: controller.signal
		});
		if (!response.ok) {
			throw new Error(`HTTP ${response.status}`);
		}
		const contentType = response.headers.get('content-type') || '';
		if (!contentType.includes('application/json')) {
			throw new Error('鉴权状态响应格式异常, 反向代理认证可能已过期');
		}
		const body = (await response.json()) as ApiResponse<AuthStatusResponse>;
		const enabled = body.data?.auth_enabled;
		if (typeof enabled !== 'boolean') {
			throw new Error('无效的鉴权状态响应');
		}
		authEnabled.set(enabled);
		wsCsrfToken.set(enabled ? null : body.data?.csrf_token || null);
	} catch (error) {
		if (error instanceof DOMException && error.name === 'AbortError') {
			throw new Error('获取鉴权状态超时', { cause: error });
		}
		throw error;
	} finally {
		clearTimeout(timer);
	}
}
