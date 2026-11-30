import { signalWithTimeout } from "./abort.js";
const sdkPath = "../vendor/unkernel/web.mjs";
function workspacePath(path) {
    if (path.includes("\0") || path.split("/").some(part => !part || part === "." || part === "..")) {
        throw new Error(`Invalid workspace path: ${path}`);
    }
    return `/${path}`;
}
export async function runGuestAction(action, signal, distro, progress, memory, executionTimeoutMs) {
    if (!action.argv.length || !action.argv[0])
        throw new Error("Action has no executable");
    progress?.({ message: "Loading Unkernel SDK", phase: "prepare" });
    const { checkSupport, createKernel, MemoryFs } = await import(sdkPath);
    const support = await checkSupport();
    if (!support.ok) {
        const reason = support.problems.join("; ");
        if (!support.jspi) {
            throw new Error(`The Linux guest requires WebAssembly JSPI. Use Safari 27+, Firefox 153+, or a recent Chromium browser. ${reason}`);
        }
        throw new Error(reason);
    }
    signal.throwIfAborted();
    const workspace = new MemoryFs();
    for (const path of action.directories ?? [])
        workspace.mkdirp(workspacePath(path));
    for (const input of action.inputs) {
        const mode = input.executable ? 0o555 : 0o444;
        workspace.writeFile(workspacePath(input.path), input.bytes, { mode });
    }
    for (const link of action.symlinks ?? []) {
        const path = workspacePath(link.path);
        if (!link.target || link.target.startsWith("/") || link.target.includes("\0")) {
            throw new Error("Invalid symlink target");
        }
        let depth = link.path.split("/").length - 1;
        for (const part of link.target.split("/")) {
            if (part === "..") {
                if (--depth < 0)
                    throw new Error("Symlink target escapes the workspace");
            }
            else if (part && part !== ".") {
                depth++;
            }
        }
        workspace.writeLink(path, link.target);
    }
    const cwd = action.cwd ? workspacePath(action.cwd) : "";
    const paths = action.outputs.map(path => cwd + workspacePath(path));
    for (const path of paths) {
        const parent = path.slice(0, path.lastIndexOf("/"));
        if (parent)
            workspace.mkdirp(parent);
    }
    progress?.({ message: "Loading guest", phase: "prepare" });
    const vm = await createKernel({ cpus: 1, memoryMiB: 256, distro, net: undefined });
    const stopSampling = new AbortController();
    let pendingSample;
    const sample = () => {
        if (!memory || pendingSample)
            return;
        const signal = signalWithTimeout(stopSampling.signal, 1000);
        pendingSample = vm.exec("/bin/cat", ["/proc/meminfo"], { signal, timeout: 1000 }).then(result => {
            const available = /^MemAvailable:\s+(\d+) kB/m.exec(result.stdout);
            const total = /^MemTotal:\s+(\d+) kB/m.exec(result.stdout);
            if (available && total) {
                memory({ allocatedMiB: vm.memoryMiB, usedBytes: Math.max(0, Number(total[1]) - Number(available[1])) * 1024 });
            }
        }).catch(() => { }).finally(() => { pendingSample = undefined; });
    };
    let timer;
    try {
        signal.throwIfAborted();
        memory?.({ allocatedMiB: vm.memoryMiB });
        progress?.({ message: "Mounting workspace", phase: "prepare" });
        await vm.mount("/work", workspace, { timeout: 20_000 });
        signal.throwIfAborted();
        const environment = Object.entries(action.environment ?? {}).map(([name, value]) => {
            if (!name || name.includes("=") || name.includes("\0") || value.includes("\0")) {
                throw new Error("Invalid action environment variable");
            }
            return `${name}=${value}`;
        });
        // The SDK supplies guest login defaults. env -i gives the action its declared environment.
        progress?.({ message: "Running guest command", phase: "execute" });
        if (memory) {
            sample();
            timer = setInterval(sample, 2000);
        }
        const commandSignal = executionTimeoutMs === undefined ? signal : signalWithTimeout(signal, executionTimeoutMs);
        const result = await vm.exec("env", ["-i", ...environment, ...action.argv], {
            cwd: `/work${cwd}`,
            user: "root",
            encoding: "buffer",
            maxBuffer: 2 << 20,
            signal: commandSignal,
            timeout: executionTimeoutMs,
        }).catch(error => {
            commandSignal.throwIfAborted();
            throw error;
        });
        commandSignal.throwIfAborted();
        if (result.exitCode === null)
            throw new Error(`Guest process ended with signal ${result.signal}`);
        progress?.({ message: "Reading guest outputs", phase: "collect" });
        const outputs = [];
        for (const [index, path] of paths.entries()) {
            const attr = workspace.stat(path);
            if (!attr)
                continue;
            if (attr.type !== "file")
                throw new Error(`Unsupported output type for ${action.outputs[index]}`);
            outputs.push({
                path: action.outputs[index],
                bytes: workspace.readFile(path),
                executable: Boolean((attr.mode ?? 0) & 0o111),
            });
        }
        return { exitCode: result.exitCode, stdout: result.stdout, stderr: result.stderr, outputs };
    }
    finally {
        clearInterval(timer);
        stopSampling.abort();
        await pendingSample;
        progress?.({ message: "Stopping guest" });
        await vm.stop();
    }
}
