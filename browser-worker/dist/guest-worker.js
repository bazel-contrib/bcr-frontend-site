import { runGuestAction } from "./guest.js";
self.addEventListener("message", async (event) => {
    try {
        const result = await runGuestAction(event.data.action, new AbortController().signal, event.data.distro, progress => self.postMessage({ progress }), memory => self.postMessage({ memory }), event.data.executionTimeoutMs);
        const buffers = new Set();
        const transfer = ({ buffer }) => { if (buffer instanceof ArrayBuffer)
            buffers.add(buffer); };
        const collect = (entries) => {
            for (const entry of entries) {
                if (entry.type === "file")
                    transfer(entry.bytes);
                if (entry.type === "directory")
                    collect(entry.children);
            }
        };
        transfer(result.stdout);
        transfer(result.stderr);
        for (const file of result.outputs)
            transfer(file.bytes);
        for (const directory of result.outputDirectories ?? [])
            collect(directory.children);
        self.postMessage({ result }, { transfer: [...buffers] });
    }
    catch (error) {
        self.postMessage({
            error: error instanceof Error ? error.message : String(error),
            timedOut: error instanceof DOMException && error.name === "TimeoutError",
        });
    }
}, { once: true });
