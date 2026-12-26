import type { ApiResponse, AuthStatusResponse } from '$lib/types';
import { writable } from 'svelte/store';

// 内置 Token 鉴权状态, 启动时通过公开的 /api/auth/status 接口获取
export const authEnabled = writable<boolean>(true);

// 关闭内置鉴权时后端下发的 WebSocket CSWSH 令牌
export const wsCsrfToken = writable<string | null>(null);

const AUTH_TOKEN_KEY = 'authToken';

export function getStoredToken(): string | null {
	return localStorage.getItem(AUTH_TOKEN_KEY);
}

export function setStoredToken(token?: string) {
	if (token) {
		localStorage.setItem(AUTH_TOKEN_KEY, token);
	} else {
		localStorage.removeItem(AUTH_TOKEN_KEY);
	}
}

export async function loadAuthStatus(): Promise<void> {
	const response = await fetch('/api/auth/status', { cache: 'no-store' });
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
}
