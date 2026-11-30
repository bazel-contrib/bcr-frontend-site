import { BrowserBlobCache } from "./blob-cache.js";
import { runAction } from "./runner.js";
import { decodeAction, decodeCommand, decodeDirectory, digestSize } from "./reapi.js";
const bytesPerMiB = 1024 * 1024;
export const defaultInputLimitMiB = 64;
const maxOutputBytes = 32 * 1024 * 1024;
export class SchedulerRequestError extends Error {
    retryable;
    status;
    constructor(message, retryable, status) {
        super(message);
        this.retryable = retryable;
        this.status = status;
    }
}
export async function schedulerFetch(url, init) {
    try {
        return await fetch(url, init);
    }
    catch (error) {
        if (error instanceof TypeError || (error instanceof DOMException && error.name === "TimeoutError")) {
            throw new SchedulerRequestError("Scheduler request failed: " + error.message, true);
        }
        throw error;
    }
}
export function schedulerError(message, status, hasSession = false) {
    const retryable = status === 408 || status === 429 || status >= 500 ||
        (hasSession && (status === 401 || status === 409));
    return new SchedulerRequestError(message + " (HTTP " + status + ")", retryable, status);
}
export async function schedulerJSON(response) {
    try {
        return await response.json();
    }
    catch (error) {
        if (error instanceof TypeError || (error instanceof DOMException && error.name === "TimeoutError")) {
            throw new SchedulerRequestError("Scheduler response was interrupted: " + error.message, true);
        }
        throw error;
    }
}
async function sha256(bytes) {
    const hash = await crypto.subtle.digest("SHA-256", bytes);
    return Array.from(new Uint8Array(hash), byte => byte.toString(16).padStart(2, "0")).join("");
}
function durationMs(value) {
    const ms = Number(value?.replace(/s$/, "")) * 1_000;
    if (!Number.isFinite(ms) || ms <= 0 || ms > 3_600_000)
        throw new Error("Invalid scheduler duration");
    return ms;
}
function segment(name) {
    if (!name || name === "." || name === ".." || /[/\0]/.test(name))
        throw new Error("Invalid input name");
    return name;
}
export class BrowserWorker {
    #urls;
    #options;
    #maxInputBytes;
    #status;
    #update;
    #stopPolling = new AbortController();
    #draining = false;
    #session = "";
    #active;
    constructor(options, status, update) {
        const url = new URL(options.origin);
        if (url.protocol !== "https:" && !(url.protocol === "http:" &&
            ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname))) {
            throw new Error("Use an HTTPS scheduler or a loopback HTTP URL");
        }
        if (url.username || url.password || url.pathname !== "/" || url.search || url.hash) {
            throw new Error("Use the scheduler's origin, without a path or credentials");
        }
        if (!/^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/.test(options.workerId) || !options.token) {
            throw new Error("Enter a valid worker ID and worker token");
        }
        const inputLimitMiB = options.inputLimitMiB ?? defaultInputLimitMiB;
        const maxInputBytes = inputLimitMiB * bytesPerMiB;
        if (!Number.isSafeInteger(inputLimitMiB) || inputLimitMiB < 1 || !Number.isSafeInteger(maxInputBytes)) {
            throw new Error("Enter a positive whole number for the input limit in MiB");
        }
        this.#maxInputBytes = maxInputBytes;
        this.#urls = new URL("/api/remote-execution/worker/", url);
        this.#options = options;
        this.#status = status;
        this.#update = update;
    }
    stop() {
        this.#draining = true;
        this.#stopPolling.abort();
    }
    async #request(path, method, body, contentType, signal) {
        const headers = new Headers({ Authorization: `Bearer ${this.#options.token}` });
        if (contentType)
            headers.set("Content-Type", contentType);
        const response = await schedulerFetch(new URL(path, this.#urls), {
            method, headers, body, signal, cache: "no-store", redirect: "error", credentials: "omit",
        });
        if (!response.ok)
            throw schedulerError(`Scheduler ${method} failed`, response.status, Boolean(this.#session));
        return response;
    }
    async #rpc(method, message, signal = AbortSignal.timeout(20_000)) {
        const response = await this.#request(method, "POST", JSON.stringify(message), "application/json", signal);
        return await schedulerJSON(response);
    }
    async #retryRequest(method, message, signal) {
        for (let attempt = 0;; attempt++) {
            signal.throwIfAborted();
            try {
                return await this.#rpc(method, message, AbortSignal.any([signal, AbortSignal.timeout(20_000)]));
            }
            catch (error) {
                if (signal.aborted || !(error instanceof SchedulerRequestError) || !error.retryable ||
                    error.status === 401 || error.status === 409)
                    throw error;
                const backoff = AbortSignal.any([signal, AbortSignal.timeout(Math.min(200 << Math.min(attempt, 5), 5000))]);
                if (!backoff.aborted)
                    await new Promise(resolve => backoff.addEventListener("abort", () => resolve(), { once: true }));
            }
        }
    }
    #blobPath(offer, digest) {
        return `${this.#session}/${offer.leaseId}/blobs/${digest.hash}/${digestSize(digest)}`;
    }
    async #execute(offer, signal, stats, actionStats, cache) {
        let inputBytes = 0;
        const fetchBlob = async (digest, cacheFile = false) => {
            signal.throwIfAborted();
            const size = digestSize(digest);
            inputBytes += size;
            if (inputBytes > this.#maxInputBytes) {
                const limit = this.#maxInputBytes / bytesPerMiB;
                const needed = Math.ceil(inputBytes / bytesPerMiB);
                throw new Error(`Action needs at least ${needed} MiB of inputs, exceeding this tab's ${limit} MiB limit`);
            }
            const key = cacheFile && cache
                ? JSON.stringify([this.#urls.origin, stats.poolId, offer.instanceName ?? "", digest.hash, size])
                : undefined;
            if (key) {
                const cached = await cache?.read(key, size);
                if (cached && await sha256(cached) === digest.hash) {
                    stats.cache.hits++;
                    stats.cache.reusedBytes += size;
                    signal.throwIfAborted();
                    return cached;
                }
            }
            const path = this.#blobPath(offer, digest);
            const response = await this.#request(path, "GET", undefined, undefined, signal);
            const bytes = new Uint8Array(await response.arrayBuffer());
            if (bytes.length !== size || await sha256(bytes) !== digest.hash) {
                throw new Error("CAS input did not match its digest");
            }
            signal.throwIfAborted();
            if (key) {
                stats.cache.misses++;
                await cache?.write(key, bytes);
            }
            return bytes;
        };
        const action = decodeAction(await fetchBlob(offer.actionDigest));
        const command = decodeCommand(await fetchBlob(action.command));
        actionStats.argv = command.argv;
        actionStats.inputBytes = inputBytes;
        this.#update?.(stats);
        const inputs = [];
        const directories = [];
        const symlinks = [];
        const workspace = { ...command, inputs, directories, symlinks };
        let nodes = 0;
        const stage = async (digest, base, depth) => {
            if (depth > 64)
                throw new Error("Action input directory is nested too deeply");
            const directory = decodeDirectory(await fetchBlob(digest));
            nodes += directory.files.length + directory.directories.length + directory.symlinks.length;
            if (nodes > 10_000)
                throw new Error("Action has too many inputs for a browser worker");
            const names = new Set();
            const child = (name) => {
                if (names.has(name))
                    throw new Error("Duplicate name in CAS directory");
                names.add(name);
                return base + segment(name);
            };
            for (const file of directory.files) {
                inputs.push({ path: child(file.name), bytes: await fetchBlob(file.digest, true), executable: file.executable });
                actionStats.inputFiles++;
                actionStats.inputBytes = inputBytes;
                this.#update?.(stats);
            }
            for (const link of directory.symlinks) {
                symlinks.push({ path: child(link.name), target: link.target });
            }
            for (const subdirectory of directory.directories) {
                const path = child(subdirectory.name);
                directories.push(path);
                await stage(subdirectory.digest, `${path}/`, depth + 1);
            }
        };
        await stage(action.inputs, "", 0);
        actionStats.inputBytes = inputBytes;
        const usage = await cache?.usage();
        stats.cache.storedBytes = usage?.bytes;
        stats.cache.storedFiles = usage?.entries;
        actionStats.phase = "prepare";
        this.#update?.(stats);
        const actionResult = await runAction(workspace, signal, this.#options.distro, ({ message, phase }) => {
            this.#status(message);
            if (phase && phase !== actionStats.phase) {
                actionStats.phase = phase;
                this.#update?.(stats);
            }
        }, memory => {
            actionStats.memory = memory;
            this.#update?.(stats);
        }, durationMs(offer.executionTimeout));
        let outputBytes = 0;
        const put = async (bytes) => {
            outputBytes += bytes.length;
            if (outputBytes > maxOutputBytes)
                throw new Error("Action exceeds the browser output limit");
            const buffer = new Uint8Array(bytes);
            const digest = { hash: await sha256(buffer), sizeBytes: String(buffer.length) };
            if (bytes.length) {
                await this.#request(this.#blobPath(offer, digest), "PUT", buffer, "application/octet-stream", signal);
            }
            return digest;
        };
        actionStats.phase = "upload";
        this.#status("Uploading action results");
        this.#update?.(stats);
        const outputFiles = [];
        for (const file of actionResult.outputs) {
            outputFiles.push({ path: file.path, digest: await put(file.bytes), isExecutable: file.executable });
        }
        const stdoutDigest = actionResult.stdout.length ? await put(actionResult.stdout) : undefined;
        const stderrDigest = actionResult.stderr.length ? await put(actionResult.stderr) : undefined;
        return { exitCode: actionResult.exitCode, outputFiles, stdoutDigest, stderrDigest };
    }
    async run() {
        const { workerId } = this.#options;
        const registered = await this.#rpc("register", {
            workerId, registrationId: crypto.randomUUID(), displayName: workerId, version: "browser-pilot",
            slots: 1,
            platform: { properties: [
                    { name: "OSFamily", value: "Linux" },
                    { name: "Arch", value: "arm64" },
                    { name: "workerRuntime", value: "browser" },
                ] },
        }, AbortSignal.any([this.#stopPolling.signal, AbortSignal.timeout(20_000)]));
        this.#session = registered.sessionId;
        const cache = this.#options.cacheInputs === false ? undefined : await BrowserBlobCache.open();
        const usage = await cache?.usage();
        const stats = {
            poolId: registered.poolId,
            workerId,
            cache: { available: Boolean(cache), hits: 0, misses: 0, reusedBytes: 0, storedBytes: usage?.bytes, storedFiles: usage?.entries },
        };
        this.#update?.(stats);
        let heartbeatError;
        let heartbeatTask;
        const timer = setInterval(() => {
            if (heartbeatTask)
                return;
            const active = this.#active;
            heartbeatTask = this.#rpc("heartbeat", {
                sessionId: this.#session, activeLeaseIds: active ? [active.offer.leaseId] : [],
            }, AbortSignal.timeout(10_000)).then(response => {
                if (response.leases?.some(lease => lease.revoke))
                    active?.cancel.abort();
            }).catch(error => {
                heartbeatError = error;
                active?.cancel.abort();
                this.#stopPolling.abort();
            }).finally(() => { heartbeatTask = undefined; });
        }, durationMs(registered.heartbeatInterval));
        try {
            while (!this.#draining && !heartbeatError) {
                this.#status(`Ready in ${registered.poolId}`);
                const { offer } = await this.#retryRequest("lease", {
                    sessionId: this.#session, requestId: crypto.randomUUID(),
                }, this.#stopPolling.signal);
                if (!offer || this.#draining)
                    continue;
                const lease = { sessionId: this.#session, leaseId: offer.leaseId };
                await this.#rpc("acknowledge", lease);
                const cancel = new AbortController();
                this.#active = { offer, cancel };
                const actionStats = {
                    operationName: offer.operationName, instanceName: offer.instanceName,
                    digest: offer.actionDigest.hash, startedAt: Date.now(), phase: "fetch", inputBytes: 0, inputFiles: 0,
                };
                stats.action = actionStats;
                this.#update?.(stats);
                try {
                    const signal = cancel.signal;
                    this.#status("Fetching action inputs");
                    let outcome;
                    try {
                        const actionResult = await this.#execute(offer, signal, stats, actionStats, cache);
                        outcome = { result: { actionResult, executionStatus: {} } };
                        actionStats.phase = "report";
                    }
                    catch (error) {
                        if (cancel.signal.aborted)
                            continue;
                        if (error instanceof DOMException && error.name === "TimeoutError") {
                            outcome = { result: { executionStatus: { code: 4, message: "Browser action timed out" } } };
                        }
                        else {
                            if (error instanceof SchedulerRequestError && error.retryable)
                                throw error;
                            const diagnostic = error instanceof Error ? error.message : String(error);
                            outcome = { workerFailure: { kind: "WORKER_FAILURE_KIND_RUNNER", diagnostic: diagnostic.slice(0, 2048) } };
                        }
                    }
                    if (!cancel.signal.aborted) {
                        this.#status("Reporting action result");
                        this.#update?.(stats);
                        try {
                            await this.#retryRequest("complete", { ...lease, ...outcome }, cancel.signal);
                        }
                        catch (error) {
                            if (!cancel.signal.aborted)
                                throw error;
                        }
                    }
                }
                finally {
                    this.#active = undefined;
                    stats.action = undefined;
                    this.#update?.(stats);
                }
            }
        }
        catch (error) {
            if (heartbeatError)
                throw heartbeatError;
            if (!this.#draining)
                throw error;
        }
        finally {
            clearInterval(timer);
            cache?.close();
            await heartbeatTask;
            await this.#rpc("heartbeat", { sessionId: this.#session, draining: true }, AbortSignal.timeout(5_000)).catch(() => { });
        }
        if (heartbeatError)
            throw heartbeatError;
    }
}
