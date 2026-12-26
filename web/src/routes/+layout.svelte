<script lang="ts">
	import { onMount } from 'svelte';
	import '../app.css';
	import AppSidebar from '$lib/components/app-sidebar.svelte';
	import BreadCrumb from '$lib/components/bread-crumb.svelte';
	import { Button } from '$lib/components/ui/button/index.js';
	import { Separator } from '$lib/components/ui/separator/index.js';
	import { breadcrumbStore } from '$lib/stores/breadcrumb';
	import * as Sidebar from '$lib/components/ui/sidebar/index.js';
	import { Toaster } from '$lib/components/ui/sonner/index.js';
	import { loadAuthStatus } from '$lib/stores/auth';
	import { ModeWatcher } from 'mode-watcher';

	let authReady = false;
	let checking = false;
	let statusError = '';

	async function syncAuthStatus() {
		if (checking) return;
		checking = true;
		statusError = '';
		try {
			await loadAuthStatus();
			authReady = true;
		} catch (error) {
			statusError = error instanceof Error ? error.message : String(error);
		} finally {
			checking = false;
		}
	}

	onMount(() => {
		syncAuthStatus();
	});
</script>

<ModeWatcher disableHeadScriptInjection />
<Toaster position="top-center" duration={3000} />
<Sidebar.Provider>
	<AppSidebar />
	<Sidebar.Inset class="flex flex-col" style="height: calc(100vh - 1rem)">
		<header class="flex h-16 shrink-0 items-center gap-2">
			<div class="flex items-center gap-2 px-4">
				<Sidebar.Trigger class="-ml-1" />
				<Separator orientation="vertical" class="mr-2 data-[orientation=vertical]:h-4" />
				<BreadCrumb items={$breadcrumbStore} />
			</div>
		</header>
		<div
			class="w-full overflow-y-auto px-6 py-2"
			style="scrollbar-width: thin; scrollbar-gutter: stable !important;"
			id="main"
		>
			{#if authReady}
				<slot />
			{:else if statusError}
				<div class="flex flex-col items-center justify-center gap-4 py-16 text-center">
					<p class="text-muted-foreground">获取后端鉴权状态失败: {statusError}</p>
					<Button variant="outline" disabled={checking} onclick={() => syncAuthStatus()}
						>{checking ? '重试中...' : '重试'}</Button
					>
				</div>
			{:else}
				<div class="flex items-center justify-center py-16">
					<div
						class="border-primary h-6 w-6 animate-spin rounded-full border-2 border-t-transparent"
					></div>
				</div>
			{/if}
		</div>
	</Sidebar.Inset>
</Sidebar.Provider>
