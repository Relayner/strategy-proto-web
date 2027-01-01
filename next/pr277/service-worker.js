/* Shared by the generated service worker and the Node integrity tests. */
(function (root) {
	'use strict';
	const MAX_PROGRESS_OBSERVERS = 64;
	class ReleaseError extends Error {
		constructor(code, message) { super(message); this.code = code; }
	}
	function validateRelease(value) {
		if (!value || value.schema !== 1 || !/^[a-zA-Z0-9_-]{1,96}$/.test(value.id || '') ||
			typeof value.build !== 'string' || value.build.length > 80 ||
			value.base !== `releases/${value.id}/game/` || !Array.isArray(value.files) ||
			value.files.length < 4 || value.files.length > 128) {
			throw new ReleaseError('MANIFEST', 'Некорректное описание обновления.');
		}
		const names = new Set(), partNames = new Set();
		let bytes = 0;
		for (const file of value.files) {
			if (!file || !/^[a-zA-Z0-9_.-]+$/.test(file.path || '') || file.path === '.' || file.path === '..' ||
				names.has(file.path) || !Number.isSafeInteger(file.bytes) || file.bytes < 0 || file.bytes > 512 * 1024 * 1024 ||
				!/^[a-f0-9]{64}$/.test(file.sha256 || '')) {
				throw new ReleaseError('MANIFEST', 'Некорректный файл обновления.');
			}
			names.add(file.path); bytes += file.bytes;
			// Optional resumable parts: gzip slices of the file, each with its own raw size and sha256, in order.
			// An interrupted download (iOS kills the worker in the background) then loses one slice, not the file.
			if (file.parts !== undefined) {
				if (!Array.isArray(file.parts) || file.parts.length < 1 || file.parts.length > 512) {
					throw new ReleaseError('MANIFEST', 'Некорректные части файла обновления.');
				}
				let sum = 0;
				for (const part of file.parts) {
					if (!part || !/^[a-zA-Z0-9_.-]+\.gz$/.test(part.path || '') || partNames.has(part.path) ||
						!Number.isSafeInteger(part.bytes) || part.bytes <= 0 || part.bytes > 64 * 1024 * 1024 ||
						!Number.isSafeInteger(part.gz) || part.gz <= 0 || part.gz > 64 * 1024 * 1024 ||
						!/^[a-f0-9]{64}$/.test(part.sha256 || '')) {
						throw new ReleaseError('MANIFEST', 'Некорректные части файла обновления.');
					}
					partNames.add(part.path); sum += part.bytes;
				}
				if (sum !== file.bytes) throw new ReleaseError('MANIFEST', 'Части файла обновления не сходятся.');
			}
		}
		for (const name of partNames) if (names.has(name)) throw new ReleaseError('MANIFEST', 'Часть файла совпадает с файлом обновления.');
		if (bytes > 1024 * 1024 * 1024 || !['index.html', 'index.js', 'index.wasm', 'index.pck'].every((path) => names.has(path))) {
			throw new ReleaseError('MANIFEST', 'Обновление неполное.');
		}
		return value;
	}
	function signature(release) {
		return JSON.stringify([release.id, release.build, release.base,
			[...release.files].sort((a, b) => a.path.localeCompare(b.path)).map((f) => [f.path, f.bytes, f.sha256,
				f.parts ? f.parts.map((p) => [p.path, p.bytes, p.gz, p.sha256]) : null])]);
	}
	// gzip → raw bytes through the platform's DecompressionStream (service workers of Safari 16.4+, Chrome 80+).
	const defaultInflate = (typeof DecompressionStream === 'function' && typeof Blob === 'function')
		? async (compressed) => new Response(new Blob([compressed]).stream().pipeThrough(new DecompressionStream('gzip'))).arrayBuffer()
		: null;
	// A file assembled from parts never saw the network response of the whole file: the engine still needs the right
	// Content-Type (WebAssembly.instantiateStreaming insists on application/wasm).
	const CONTENT_TYPES = {wasm: 'application/wasm', js: 'text/javascript', html: 'text/html; charset=utf-8', pck: 'application/octet-stream',
		json: 'application/json', png: 'image/png', svg: 'image/svg+xml', ico: 'image/x-icon', webp: 'image/webp', ogg: 'audio/ogg', mp3: 'audio/mpeg'};
	function contentType(path) { return CONTENT_TYPES[String(path).split('.').pop().toLowerCase()] || 'application/octet-stream'; }
	class ReleaseCache {
		constructor({scope, caches, fetch, crypto, now = () => Date.now(), metadataTimeoutMs = 15000,
			assetTimeoutMs = 900000, assetIdleTimeoutMs = 60000, inflate = defaultInflate}) {
			this.inflate = inflate; // (gzipBytes: ArrayBuffer) => Promise<ArrayBuffer>; null = parts unsupported here
			this.scope = new URL('./', scope).href;
			this.caches = caches; this.fetch = fetch; this.crypto = crypto; this.now = now;
			this.metadataTimeoutMs = metadataTimeoutMs; this.assetTimeoutMs = assetTimeoutMs;
			this.assetIdleTimeoutMs = assetIdleTimeoutMs;
			this.prefix = `surface-pwa-${encodeURIComponent(new URL(this.scope).pathname)}-`;
			this.marker = new URL('__complete__', this.scope).href;
			this.stateUrl = new URL('__latest__', this.scope).href;
			this.jobs = new Map();
			this.staging = new Set(); // staging caches written by live jobs of THIS worker instance
		}
		cacheName(release) { return this.prefix + 'release-' + release.id; }
		async network(url, options, timeoutMs, consume) {
			const controller = new AbortController();
			let timer;
			const deadline = new Promise((_, reject) => {
				timer = setTimeout(() => {
					controller.abort();
					reject(new Error('Update request timed out.'));
				}, timeoutMs);
			});
			// The deadline includes the body, not just response headers. Race also bounds
			// transports which ignore abort; consume must not write state or cache data.
			const request = (async () => {
				const response = await this.fetch(url, {...options, signal: controller.signal});
				if (controller.signal.aborted) throw new Error('Update request timed out.');
				return consume(response);
			})();
			try { return await Promise.race([request, deadline]); }
			finally { clearTimeout(timer); }
		}
		async streamAsset(url, file, progress, bounded = false) {
			const controller = new AbortController();
			let reader, buffer, idleTimer, totalTimer, closed = false, cancelled = false;
			const cancel = () => {
				if (!reader || cancelled) return;
				cancelled = true;
				// Cleanup must not wait for a transport which ignores abort or cancellation.
				try { Promise.resolve(reader.cancel()).catch(() => {}); } catch (_) {}
			};
			const checkOpen = () => {
				if (closed || controller.signal.aborted) throw new Error('Update request timed out.');
			};
			let expire;
			const deadline = new Promise((_, reject) => {
				expire = () => {
					closed = true; buffer = null;
					controller.abort(); cancel();
					reject(new Error('Update request timed out.'));
				};
				totalTimer = setTimeout(expire, this.assetTimeoutMs);
			});
			const resetIdle = () => {
				clearTimeout(idleTimer);
				idleTimer = setTimeout(expire, this.assetIdleTimeoutMs);
			};
			resetIdle(); // Includes waiting for response headers.
			const request = (async () => {
				const response = await this.fetch(url, {cache: 'no-store', credentials: 'same-origin', signal: controller.signal});
				checkOpen();
				if (!response.ok) throw new ReleaseError('DOWNLOAD', 'Не удалось загрузить обновление целиком.');
				resetIdle();
				// fetch exposes decoded bytes, so Content-Length may describe a compressed body.
				// Bound allocation and every copy to the integrity manifest, never that header.
				buffer = new Uint8Array(file.bytes);
				if (!response.body) {
					if (file.bytes !== 0) throw new ReleaseError('INTEGRITY', 'Файл обновления повреждён. Повторите загрузку.');
					return {response, buffer: buffer.buffer};
				}
				reader = response.body.getReader();
				let received = 0;
				while (true) {
					const {done, value} = await reader.read();
					checkOpen(); // Ignored abort must not copy bytes or publish late progress.
					if (done) break;
					if (!(value instanceof Uint8Array) || value.byteLength > file.bytes - received) {
						throw new ReleaseError('INTEGRITY', 'Файл обновления повреждён. Повторите загрузку.');
					}
					if (value.byteLength === 0) continue;
					buffer.set(value, received); received += value.byteLength;
					resetIdle();
					progress(received);
				}
				if (bounded) return {response, buffer: buffer.buffer.slice(0, received)};
				if (received !== file.bytes) throw new ReleaseError('INTEGRITY', 'Файл обновления повреждён. Повторите загрузку.');
				return {response, buffer: buffer.buffer};
			})();
			try { return await Promise.race([request, deadline]); }
			finally {
				closed = true; buffer = null;
				clearTimeout(idleTimer); clearTimeout(totalTimer);
				cancel();
				if (reader) { try { reader.releaseLock(); } catch (_) {} }
			}
		}
		async readState() {
			const response = await (await this.caches.open(this.prefix + 'state')).match(this.stateUrl);
			if (!response) return null;
			try { return validateRelease(await response.json()); } catch (_) { return null; }
		}
		async remember(release) {
			await (await this.caches.open(this.prefix + 'state')).put(this.stateUrl,
				new Response(JSON.stringify(release), {headers: {'Content-Type': 'application/json'}}));
		}
		async latest() {
			const release = await this.fetchRelease();
			// Remember an advertised update BEFORE downloading. A later offline launch must not quietly use an older build.
			await this.remember(release);
			return release;
		}
		// release.json from the network. NOTE: GitHub Pages' CDN ignores the query string and may serve a copy up to
		// max-age (600 s) old, so a just-published release can be followed by an older one; see resolve().
		async fetchRelease() {
			let release;
			try {
				release = await this.network(new URL(`release.json?check=${this.now()}`, this.scope).href,
					{cache: 'no-store', credentials: 'same-origin'}, this.metadataTimeoutMs, async (response) => {
						if (!response.ok) throw new ReleaseError('SERVER', `Сервер обновлений недоступен (${response.status}).`);
						try { return validateRelease(await response.json()); }
						catch (error) { throw error instanceof ReleaseError ? error : new ReleaseError('MANIFEST', 'Не удалось прочитать обновление.'); }
					});
			} catch (error) { throw error instanceof ReleaseError ? error : new ReleaseError('OFFLINE', 'Не удалось проверить обновления.'); }
			return release;
		}
		// A release older (created_utc) than the newest complete one on this device is a stale CDN copy: keep the newer
		// build instead of «updating» backwards. Only an explicit `"rollback": true` in release.json goes back.
		async resolve(advertised) {
			if (advertised.rollback === true) return advertised;
			const newest = await this.newestComplete();
			if (newest && newest.id !== advertised.id &&
				String(advertised.created_utc || '') < String(newest.created_utc || '')) return newest;
			return advertised;
		}
		async ready(release) {
			const cache = await this.caches.open(this.cacheName(release));
			const response = await cache.match(this.marker);
			if (!response) return false;
			try { if (signature(validateRelease(await response.json())) !== signature(release)) return false; }
			catch (_) { return false; }
			for (const file of release.files) {
				const item = await cache.match(new URL(release.base + file.path, this.scope).href);
				if (!item || item.headers.get('X-Surface-Pwa-Sha256') !== file.sha256 ||
					Number(item.headers.get('Content-Length')) !== file.bytes) return false;
			}
			return true;
		}
		async reuseCandidates(release) {
			const completed = [];
			for (const name of await this.caches.keys()) {
				if (!name.startsWith(this.prefix + 'release-') || name === this.cacheName(release)) continue;
				const cache = await this.caches.open(name);
				const marker = await cache.match(this.marker);
				if (!marker) continue;
				try {
					const prior = validateRelease(await marker.json());
					if (name === this.cacheName(prior)) completed.push({release: prior, cache});
				} catch (_) {}
			}
			completed.sort((a, b) => String(b.release.created_utc || '').localeCompare(String(a.release.created_utc || '')));
			const candidates = [];
			for (const item of completed) {
				if (await this.ready(item.release)) candidates.push(item);
				// Bound local body reads to the two most recent complete releases.
				if (candidates.length === 2) break;
			}
			return candidates;
		}
		async digest(buffer) {
			return Array.from(new Uint8Array(await this.crypto.subtle.digest('SHA-256', buffer)),
				(v) => v.toString(16).padStart(2, '0')).join('');
		}
		async reusable(file, candidates) {
			for (const item of candidates) {
				if (!item.release.files.some((prior) => prior.path === file.path && prior.bytes === file.bytes && prior.sha256 === file.sha256)) continue;
				try {
					const response = await item.cache.match(new URL(item.release.base + file.path, this.scope).href);
					if (!response || response.headers.get('X-Surface-Pwa-Sha256') !== file.sha256 ||
						Number(response.headers.get('Content-Length')) !== file.bytes) continue;
					// Metadata alone cannot establish integrity. Recheck actual cached bytes,
					// one file at a time, before putting them under the new release URL.
					const buffer = await response.arrayBuffer();
					if (buffer.byteLength !== file.bytes) continue;
					const digest = await this.digest(buffer);
					if (digest === file.sha256) return {response, buffer, digest};
				} catch (_) {} // A missing or corrupt old file is repaired by the network path.
			}
			return null;
		}
		partsCacheName(release) { return this.prefix + 'parts-' + release.id; }
		// One gzip slice: fetched whole (bounded by its compressed size), inflated, verified by raw size and sha256.
		// A host that serves .gz with Content-Encoding already decoded it: raw bytes arrive instead, verified the same way.
		async fetchPart(url, part) {
			const limit = Math.max(part.gz, part.bytes);
			let received;
			try { ({buffer: received} = await this.streamAsset(url, {bytes: limit}, () => {}, true)); }
			catch (error) { throw error instanceof ReleaseError ? error : new ReleaseError('DOWNLOAD', 'Загрузка обновления прервалась.'); }
			const head = new Uint8Array(received, 0, Math.min(2, received.byteLength));
			let raw = received;
			if (head.length === 2 && head[0] === 0x1f && head[1] === 0x8b) {
				if (!this.inflate) throw new ReleaseError('DOWNLOAD', 'Части обновления здесь не распаковать.');
				try { raw = await this.inflate(received); }
				catch (_) { throw new ReleaseError('INTEGRITY', 'Часть обновления повреждена. Повторите загрузку.'); }
			}
			if (raw.byteLength !== part.bytes || await this.digest(raw) !== part.sha256) {
				throw new ReleaseError('INTEGRITY', 'Часть обновления повреждена. Повторите загрузку.');
			}
			return raw;
		}
		// The whole file from its parts. Verified parts live in a cache that survives a killed worker, so a repeated
		// download continues from the next part; the finished file is verified against the file's own sha256 later.
		async assemble(release, file, progress) {
			const cache = await this.caches.open(this.partsCacheName(release));
			const whole = new Uint8Array(file.bytes);
			let offset = 0;
			for (const part of file.parts) {
				const url = new URL(release.base + part.path, this.scope).href;
				let raw = null;
				try {
					const hit = await cache.match(url);
					if (hit && hit.headers.get('X-Surface-Pwa-Sha256') === part.sha256 && Number(hit.headers.get('Content-Length')) === part.bytes) {
						const buffer = await hit.arrayBuffer();
						if (buffer.byteLength === part.bytes && await this.digest(buffer) === part.sha256) raw = buffer;
					}
				} catch (_) { raw = null; }
				if (!raw) {
					raw = await this.fetchPart(url, part);
					await cache.put(url, new Response(raw, {status: 200, headers: {'Content-Type': 'application/octet-stream',
						'Content-Length': String(raw.byteLength), 'X-Surface-Pwa-Sha256': part.sha256}}));
				}
				whole.set(new Uint8Array(raw), offset); offset += part.bytes;
				progress(offset);
			}
			return whole.buffer;
		}
		observe(job, progress) {
			if (typeof progress !== 'function') return;
			// Retain only current observers and one latest snapshot, never a byte history.
			if (!job.observers.has(progress) && job.observers.size >= MAX_PROGRESS_OBSERVERS) job.observers.delete(job.observers.values().next().value);
			job.observers.add(progress);
			if (job.progress) this.notify(job, progress);
		}
		notify(job, progress) {
			try {
				// One closed/disconnected port must not stop the shared integrity job or
				// change another client's snapshot. False is an optional observer opt-out.
				if (progress({...job.progress}) === false) job.observers.delete(progress);
			} catch (_) { job.observers.delete(progress); }
		}
		publish(job, progress) {
			job.progress = {...progress};
			for (const observer of [...job.observers]) this.notify(job, observer);
		}
		async ensure(release, progress) {
			validateRelease(release);
			let job = this.jobs.get(release.id);
			if (job && job.signature !== signature(release)) {
				throw new ReleaseError('MANIFEST', 'Идентификатор загружаемой сборки был изменён. Сервер должен выпустить новую сборку.');
			}
			if (!job) {
				job = {signature: signature(release), observers: new Set(), progress: null, promise: null};
				this.jobs.set(release.id, job);
				this.observe(job, progress);
				job.promise = this.download(release, (item) => this.publish(job, item)).finally(() => {
					job.observers.clear(); job.progress = null;
					if (this.jobs.get(release.id) === job) this.jobs.delete(release.id);
				});
			} else this.observe(job, progress); // Reconnect gets the latest bytes before its next network chunk.
			try { return await job.promise; }
			finally { job.observers.delete(progress); }
		}
		async download(release, progress) {
			if (await this.ready(release)) return release;
			const name = this.cacheName(release);
			const existingMarker = await (await this.caches.open(name)).match(this.marker);
			if (existingMarker) {
				try {
					if (signature(validateRelease(await existingMarker.json())) !== signature(release)) {
						throw new ReleaseError('MANIFEST', 'Идентификатор готовой сборки был изменён. Сервер должен выпустить новую сборку.');
					}
				} catch (error) { if (error instanceof ReleaseError) throw error; }
			}
			// Every download has a private staging cache. Two worker generations cannot erase one another's accepted release.
			const attempt = this.crypto.randomUUID ? this.crypto.randomUUID() : `${this.now()}-${Math.random()}`;
			const stagingName = this.prefix + 'staging-' + release.id + '-' + attempt;
			this.staging.add(stagingName);
			const cache = await this.caches.open(stagingName);
			const total = release.files.reduce((sum, f) => sum + f.bytes, 0);
			let loaded = 0, reused = 0;
			progress({loaded, total, reused, file: ''});
			try {
				const candidates = await this.reuseCandidates(release);
				for (const file of release.files) {
					const url = new URL(release.base + file.path, this.scope).href;
					let response, buffer, digest;
					progress({loaded, total, reused, file: file.path});
					const cached = await this.reusable(file, candidates);
					let headers;
					if (cached) { ({response, buffer, digest} = cached); headers = new Headers(response.headers); }
					else if (file.parts_only && !this.inflate) {
						// Файл есть только частями (больше предела хостинга), а распаковки здесь нет (Safari < 16.4).
						throw new ReleaseError('DOWNLOAD', 'Этот браузер не умеет распаковку частей. Обновите iOS до 16.4 или новее.');
					}
					else if (file.parts && this.inflate) {
						buffer = await this.assemble(release, file, (received) => progress({loaded: loaded + received, total, reused, file: file.path}));
						digest = await this.digest(buffer);
						headers = new Headers({'Content-Type': contentType(file.path)});
					}
					else {
						try {
							({response, buffer} = await this.streamAsset(url, file,
								(received) => progress({loaded: loaded + received, total, reused, file: file.path})));
						}
						catch (error) { throw error instanceof ReleaseError ? error : new ReleaseError('DOWNLOAD', 'Загрузка обновления прервалась.'); }
						digest = await this.digest(buffer);
						headers = new Headers(response.headers);
					}
					if (buffer.byteLength !== file.bytes || digest !== file.sha256) {
						throw new ReleaseError('INTEGRITY', 'Файл обновления повреждён. Повторите загрузку.');
					}
					// fetch returns decoded bytes; retaining Content-Encoding would be wrong for the reconstructed Response.
					headers.delete('Content-Encoding'); headers.delete('Transfer-Encoding');
					headers.set('Content-Length', String(buffer.byteLength));
					headers.set('X-Surface-Pwa-Sha256', digest);
					await cache.put(url, new Response(buffer, {status: 200, headers}));
					loaded += file.bytes;
					if (cached) reused += file.bytes;
					progress({loaded, total, reused, file: file.path});
				}
				const accepted = await this.caches.open(name);
				for (const file of release.files) {
					const url = new URL(release.base + file.path, this.scope).href;
					await accepted.put(url, await cache.match(url));
				}
				// The final marker is the commit barrier. Until this write, no partial release can be played.
				// X-Surface-Installed: when this build became playable on the device (the menu shows «обновлено ДД.ММ ЧЧ:ММ»).
				await accepted.put(this.marker, new Response(JSON.stringify(release), {headers: {'Content-Type': 'application/json',
					'X-Surface-Installed': new Date(this.now()).toISOString()}}));
				try { await this.caches.delete(this.partsCacheName(release)); } catch (_) {}
				return release;
			} finally {
				try { await this.caches.delete(stagingName); }
				finally { this.staging.delete(stagingName); }
			}
		}
		async check(progress, activeReleaseId = null) {
			if (activeReleaseId !== null && (typeof activeReleaseId !== 'string' || !/^[a-zA-Z0-9_-]{1,96}$/.test(activeReleaseId))) {
				throw new ReleaseError('MANIFEST', 'Некорректная активная сборка.');
			}
			// A cold check first drops what interrupted attempts left behind (a killed worker never reaches finally).
			if (activeReleaseId === null) { try { await this.sweep(); } catch (_) {} }
			const advertised = await this.fetchRelease();
			const release = await this.resolve(advertised);
			const stale = release !== advertised;
			// Remembering the advertised descriptor blocks an obsolete offline fallback; a stale copy is not remembered.
			if (!stale) await this.remember(release);
			// Only metadata and committed-cache headers are read while an engine is alive.
			if (activeReleaseId !== null) {
				if (activeReleaseId !== release.id || !(await this.ready(release))) {
					return {release, offline: false, retireRequired: true, stale};
				}
				return {release, offline: false, stale};
			}
			await this.ensure(release, progress);
			return {release, offline: false, stale};
		}
		// Abandoned data: staging caches without a live job in this worker instance, and release caches without the
		// commit marker (an interrupted staging→release move, or empty ones opened by lookups). Never a live job's cache.
		async sweep() {
			const live = new Set([...this.jobs.keys()].map((id) => this.prefix + 'release-' + id));
			// Verified parts of the advertised release are the resume point of an interrupted download: they stay.
			let wanted = null;
			try { wanted = await this.readState(); } catch (_) {}
			const keepParts = new Set([...this.jobs.keys()].map((id) => this.prefix + 'parts-' + id));
			if (wanted) keepParts.add(this.prefix + 'parts-' + wanted.id);
			for (const name of await this.caches.keys()) {
				if (name.startsWith(this.prefix + 'staging-')) {
					if (!this.staging.has(name)) await this.caches.delete(name);
				} else if (name.startsWith(this.prefix + 'parts-')) {
					if (!keepParts.has(name)) await this.caches.delete(name);
				} else if (name.startsWith(this.prefix + 'release-') && !live.has(name)) {
					const marker = await (await this.caches.open(name)).match(this.marker);
					if (!marker) await this.caches.delete(name);
				}
			}
		}
		// Surface rule: without a usable network the player gets the newest release that is
		// completely downloaded and verified. The advertised one wins when it is complete; a
		// partially downloaded release is never returned (no commit marker, or ready() fails).
		async offlineCandidate() {
			const wanted = await this.readState();
			if (wanted && await this.ready(wanted)) return wanted;
			return this.newestComplete();
		}
		// When the release was committed on this device (ISO time from the marker), or null (older markers, no cache).
		async installedAt(release) {
			if (!release || !/^[a-zA-Z0-9_-]{1,96}$/.test(release.id || '')) return null;
			try {
				const marker = await (await this.caches.open(this.cacheName(release))).match(this.marker);
				const value = marker && marker.headers.get('X-Surface-Installed');
				return value && /^\d{4}-\d\d-\d\dT[\d:.]+Z$/.test(value) ? value : null;
			} catch (_) { return null; }
		}
		async newestComplete() {
			const completed = [];
			for (const name of await this.caches.keys()) {
				if (!name.startsWith(this.prefix + 'release-')) continue;
				const marker = await (await this.caches.open(name)).match(this.marker);
				if (!marker) continue;
				try {
					const release = validateRelease(await marker.json());
					if (name === this.cacheName(release)) completed.push(release);
				} catch (_) {}
			}
			completed.sort((a, b) => String(b.created_utc || '').localeCompare(String(a.created_utc || '')));
			for (const release of completed) if (await this.ready(release)) return release;
			return null;
		}
		async asset(requestUrl) {
			const url = new URL(requestUrl);
			if (url.origin !== new URL(this.scope).origin || !url.pathname.startsWith(new URL(this.scope).pathname)) return null;
			const relative = url.pathname.slice(new URL(this.scope).pathname.length);
			const match = relative.match(/^releases\/([a-zA-Z0-9_-]+)\/game\/([a-zA-Z0-9_.-]+)$/);
			if (!match || url.origin !== new URL(this.scope).origin) return null;
			const cache = await this.caches.open(this.prefix + 'release-' + match[1]);
			const marker = await cache.match(this.marker);
			if (!marker) return new Response('Обновление ещё не готово.', {status: 503});
			let release;
			try { release = validateRelease(await marker.json()); } catch (_) { return new Response('Повреждённая сборка.', {status: 503}); }
			if (!release.files.some((file) => file.path === match[2])) return new Response('Файл не входит в сборку.', {status: 404});
			url.search = ''; url.hash = '';
			return await cache.match(url.href) || new Response('Файл сборки утрачен. Закройте и снова откройте приложение.', {status: 503});
		}
		// Keeps the two newest complete releases, releases open in frames (activeIds) and the advertised/remembered
		// one (keepIds, __latest__): a rollback to an older build must survive its own download.
		async prune(activeIds = [], keepIds = []) {
			const completed = [];
			for (const name of await this.caches.keys()) {
				if (!name.startsWith(this.prefix + 'release-')) continue;
				const marker = await (await this.caches.open(name)).match(this.marker);
				if (!marker) continue;
				try { completed.push({name, release: validateRelease(await marker.json())}); } catch (_) {}
			}
			completed.sort((a, b) => (b.release.created_utc || '').localeCompare(a.release.created_utc || ''));
			const keep = new Set([...activeIds, ...keepIds, ...completed.slice(0, 2).map((item) => item.release.id)]);
			try { const wanted = await this.readState(); if (wanted) keep.add(wanted.id); } catch (_) {}
			for (const item of completed) if (!keep.has(item.release.id)) await this.caches.delete(item.name);
			try { await this.sweep(); } catch (_) {}
		}
	}
	root.SurfacePwa = {ReleaseCache, ReleaseError, validateRelease};
	if (typeof module !== 'undefined' && module.exports) module.exports = root.SurfacePwa;
})(globalThis);

/* dec5652dab9e085b and the integrity core are injected by package_surface_pwa.py. */
'use strict';
const SHELL_VERSION = 'dec5652dab9e085b';
const SCOPE = self.registration.scope;
const releases = new SurfacePwa.ReleaseCache({scope: SCOPE, caches, fetch: self.fetch.bind(self), crypto});
const SHELL_CACHE = releases.prefix + 'shell-' + SHELL_VERSION;
const SHELL_FILES = ['index.html', 'index.manifest.json', 'icon-192.png', 'icon-512.png', 'apple-touch-icon.png'];
const TITLE_TRACK = '';        // music of the menu, when there is one (menu_audio.js)
if (TITLE_TRACK !== '' && !TITLE_TRACK.startsWith('__')) SHELL_FILES.push(TITLE_TRACK);
const rootUrl = new URL('index.html', SCOPE).href;
const SHELL_TIMEOUT_MS = 10000;
// With a saved shell, a network that accepts connections but does not answer (metro, lift) waits only this long.
const SHELL_FAST_MS = 5000;
const SHELL_MAX_BYTES = 16 * 1024 * 1024;
let shellNavigation = 0;
let shellWrites = Promise.resolve();
// CHECK handlers in flight in THIS worker instance. A page whose progress stalls asks (PING → busy); 0 means the
// worker that was downloading has been killed and restarted, so the page repeats CHECK instead of waiting minutes.
let checking = 0;

async function navigationShell() {
	const generation = ++shellNavigation;
	const controller = new AbortController();
	const chunks = [];
	let closed = false, reader, timer, fastTimer, fallback, complete;
	const cancel = () => {
		controller.abort();
		if (reader) reader.cancel().catch(() => {});
	};
	const deadline = new Promise((_, reject) => {
		const expire = () => { closed = true; cancel(); reject(new Error('App shell timed out')); };
		timer = setTimeout(expire, SHELL_TIMEOUT_MS);
		fastTimer = setTimeout(() => { if (fallback) expire(); }, SHELL_FAST_MS);
	});
	// Read the fallback in parallel; an unavailable CacheStorage must not extend
	// the navigation deadline either. Cache.match does not consume its body.
	// Keep this handle: reopening after a newer worker deletes this shell cache
	// would recreate the retired cache's name in CacheStorage.
	const shellCache = caches.open(SHELL_CACHE);
	const cached = shellCache.then((cache) => cache.match(rootUrl))
		.then((response) => { fallback = response; return response; }).catch(() => null);
	const request = (async () => {
		const response = await fetch(new URL('index.html?check=' + Date.now(), SCOPE).href,
			{cache: 'no-store', signal: controller.signal});
		if (closed || !response.ok) {
			if (response.body) response.body.cancel().catch(() => {});
			throw new Error('App unavailable');
		}
		// Headers alone do not make a usable shell. Bound the decoded body before
		// handing it to Cache.put, so a stalled tee cannot hold navigation open.
		let bytes = 0;
		if (response.body) {
			reader = response.body.getReader();
			while (true) {
				const {done, value} = await reader.read();
				if (closed) throw new Error('App shell timed out');
				if (done) break;
				bytes += value.byteLength;
				if (bytes > SHELL_MAX_BYTES) throw new Error('App shell too large');
				chunks.push(value);
			}
		}
		const headers = new Headers(response.headers);
		headers.delete('Content-Encoding');
		headers.delete('Transfer-Encoding');
		headers.set('Content-Length', String(bytes));
		complete = new Response(new Blob(chunks), {status: response.status, statusText: response.statusText, headers});
		chunks.length = 0;
		// Cache.put cannot be aborted. Serialize writes so an expired put cannot
		// finish after a newer write; skip superseded requests before committing.
		const write = shellWrites.then(async () => {
			if (closed || generation !== shellNavigation) return;
			const cache = await shellCache;
			if (!closed && generation === shellNavigation) await cache.put(rootUrl, complete.clone());
		});
		shellWrites = write.catch(() => {});
		await write;
		if (closed) throw new Error('App shell timed out');
		return complete;
	})();
	try {
		return await Promise.race([request, deadline]);
	} catch (_) {
		const unavailable = () => new Response('Для запуска нужна сеть. Проверьте соединение и откройте приложение снова.', {status: 503});
		if (closed) return fallback || unavailable();
		try {
			return await Promise.race([cached, deadline]) || unavailable();
		} catch (_) {
			return fallback || unavailable();
		}
	} finally {
		closed = true; clearTimeout(timer); clearTimeout(fastTimer); cancel();
		chunks.length = 0; // Also release partial bodies when a reader ignores cancel.
		complete = null; // Expired queued writes must not retain another full shell.
	}
}

// What the menu shows about the build on this device: when it was installed and whether everything a start without
// network needs is stored (the app shell files and the complete verified release). Never throws.
async function localInfo(release) {
	if (!release) return {installed: null, offlineReady: false};
	let installed = null, offlineReady = false;
	try { installed = await releases.installedAt(release); } catch (_) {}
	try {
		const cache = await caches.open(SHELL_CACHE);
		let shell = true;
		for (const path of SHELL_FILES) if (!(await cache.match(new URL(path, SCOPE).href))) { shell = false; break; }
		offlineReady = shell && await releases.ready(release);
	} catch (_) {}
	return {installed, offlineReady};
}

self.addEventListener('install', (event) => {
	event.waitUntil((async () => {
		const cache = await caches.open(SHELL_CACHE);
		for (const path of SHELL_FILES) {
			const url = new URL(path, SCOPE).href;
			const response = await fetch(new URL(path + '?shell=' + SHELL_VERSION, SCOPE).href, {cache: 'no-store'});
			if (!response.ok) throw new Error('Incomplete app shell');
			await cache.put(url, response);
		}
		await self.skipWaiting();
	})());
});
self.addEventListener('activate', (event) => {
	event.waitUntil((async () => {
		await self.clients.claim();
		for (const name of await caches.keys()) {
			if (name.startsWith(releases.prefix + 'shell-') && name !== SHELL_CACHE) await caches.delete(name);
		}
	})());
});
self.addEventListener('message', (event) => {
	const port = event.ports && event.ports[0];
	if (!port || !event.source || !event.source.url || !event.source.url.startsWith(SCOPE)) return;
	if (event.data && event.data.type === 'PING') { port.postMessage({type: 'PONG', protocol: 1, workerShell: SHELL_VERSION, busy: checking}); return; }
	if (event.data && event.data.type === 'OFFER') {
		// Local only: the newest complete verified release, offered while a slow network check is still running.
		event.waitUntil((async () => {
			let offline = null;
			try { offline = await releases.offlineCandidate(); } catch (_) {}
			port.postMessage({type: 'OFFER', offline, local: await localInfo(offline)});
		})());
		return;
	}
	if (!event.data || event.data.type !== 'CHECK') return;
	checking++;
	event.waitUntil((async () => {
		try {
			const result = await releases.check((progress) => port.postMessage({type: 'PROGRESS', ...progress}),
				event.data.activeReleaseId ?? null);
			if (result.retireRequired) {
				port.postMessage({type: 'RETIRE_REQUIRED', ...result});
				return;
			}
			port.postMessage({type: 'READY', ...result, local: await localInfo(result.release)});
			const clients = await self.clients.matchAll({includeUncontrolled: true});
			const active = clients.map((client) => client.url.match(/\/releases\/([a-zA-Z0-9_-]+)\/game\//)?.[1]).filter(Boolean);
			// The advertised release is kept even when older than two others (a rollback): its frame opens after «Играть».
			await releases.prune(active, [result.release.id]);
		} catch (error) {
			// Any failed check may still offer the newest COMPLETE verified release. The page
			// starts it by itself only for OFFLINE; other failures ask the player first.
			let offline = null;
			try { offline = await releases.offlineCandidate(); } catch (_) {}
			let local = null;
			try { local = await localInfo(offline); } catch (_) {}
			port.postMessage({type: 'ERROR', code: error.code || 'STORAGE', message: error.message, offline, local});
		} finally { checking--; }
	})());
});
self.addEventListener('fetch', (event) => {
	const url = new URL(event.request.url);
	if (event.request.method !== 'GET' || !url.href.startsWith(SCOPE)) return;
	const relative = url.pathname.slice(new URL(SCOPE).pathname.length);
	if (relative === 'release.json') {
		event.respondWith(fetch(event.request, {cache: 'no-store'}));
		return;
	}
	if (relative.startsWith('releases/')) {
		event.respondWith(releases.asset(url.href).then((response) => response || new Response('Файл не найден.', {status: 404})));
		return;
	}
	if (relative === '' || relative === 'index.html') {
		event.respondWith(navigationShell());
		return;
	}
	if (SHELL_FILES.includes(relative)) {
		event.respondWith((async () => {
			try {
				const response = await fetch(event.request, {cache: 'no-store'});
				if (response.ok) return response;
			} catch (_) {}
			return await (await caches.open(SHELL_CACHE)).match(new URL(relative, SCOPE).href) || new Response('', {status: 503});
		})());
	}
});
