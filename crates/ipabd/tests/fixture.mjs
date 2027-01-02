import fs from "node:fs";
import net from "node:net";
import readline from "node:readline";
import { spawn } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";

const [marker, mode = "normal", flag] = process.argv.slice(2);
const boot = [];
for await (const chunk of process.stdin) boot.push(chunk);
const raw = new TextDecoder("utf-8", { fatal: true }).decode(Buffer.concat(boot));
if (!/^[^\r\n]+\n$/.test(raw)) process.exit(10);
const { endpoint, ticket } = JSON.parse(raw);
if (!/^[A-Za-z0-9_-]{43}$/.test(ticket) ||
    process.argv.some(x => x.includes(ticket)) ||
    Object.values(process.env).some(x => x.includes(ticket))) process.exit(11);

let child;
if (mode === "tree" || mode === "orphan") {
    child = spawn(process.execPath, ["-e", "setInterval(()=>{},1000)"], { stdio: "ignore" });
}
if (marker) {
    const monotonicMs = Number(process.hrtime.bigint() / 1_000_000n);
    fs.appendFileSync(marker, JSON.stringify({ pid: process.pid, child: child?.pid, monotonicMs }) + "\n");
}
if (mode === "crash" && !fs.existsSync(flag)) process.exit(12);
if (mode === "missing") {
    await delay(60_000);
    process.exit(13);
}
if (mode === "delay") {
    while (!fs.existsSync(flag)) await delay(10);
}

let socket;
for (let i = 0; i < 250; i++) {
    try {
        socket = await new Promise((resolve, reject) => {
            const s = net.createConnection(endpoint, () => resolve(s));
            s.once("error", reject);
        });
        break;
    } catch {
        await delay(20);
    }
}
if (!socket) process.exit(14);
const send = (value) => socket.write(JSON.stringify({ jsonrpc: "2.0", ...value }) + "\n");
let next = 100;
const replies = new Map();
const request = (method, params) => new Promise(resolve => {
    const id = next++;
    replies.set(id, resolve);
    send({ id, method, params });
});
readline.createInterface({ input: socket }).on("line", async (line) => {
    const message = JSON.parse(line);
    if (replies.has(message.id)) {
        const reply = replies.get(message.id);
        replies.delete(message.id);
        reply(message);
        return;
    }
    if (message.method !== "instance.message") return;
    const { method, params } = message.params;
    if (method === "record") {
        fs.writeFileSync(flag, JSON.stringify(params));
        return;
    }
    if (method === "disconnect") {
        socket.destroy();
        setInterval(() => {}, 1000);
        return;
    }
    if (method === "reject") {
        send({ id: message.id, error: { code: 123, message: "fixture error" } });
        return;
    }
    if (method === "logs") {
        const stream = process[params];
        for (let i = 0; i < 300; i++) {
            stream.write(`line-${i} ${"x".repeat(2500)}\n`);
        }
        stream.write(`${params}-tail\n`);
    }
    if (method === "publish") {
        const reply = await request("events.publish", params);
        send({ id: message.id, result: reply.result ?? reply.error.code });
    } else if (method === "write") {
        const reply = await request("fs.write", params);
        send({ id: message.id, result: reply.result ?? reply.error.code });
    } else {
        send({ id: message.id, result: params ?? null });
    }
});
if (mode === "late") await request("system.info", {});
const hello = await request("instance.hello", { ticket: mode === "invalid" ? "A".repeat(43) : ticket });
if (hello.error) {
    if (marker) fs.writeFileSync(marker + ".hello", String(hello.error.code));
    process.exit(15);
}
if (mode === "disconnect-probe") {
    // Send only the already consumed ticket, over a test-only loopback channel to memory.
    const probe = net.createConnection({ host: "127.0.0.1", port: Number(flag) }, () => probe.end(ticket));
    probe.on("error", () => process.exit(16));
}
if (mode === "orphan") {
    while (!fs.existsSync(flag)) await delay(10);
    process.exit(0);
}
