import { connect } from 'cloudflare:sockets';

const NODE_ID = '4de283c4-bb22-43af-bed3-1826a7c6f99a';
const FALLBACK_HOSTS = ['8.221.126.227', '47.245.131.215', 'proxyip.aliyun.fxxk.dedyn.io'];

export default {
	async fetch(request) {
		const upgrade = (request.headers.get('Upgrade') || '').toLowerCase();
		if (upgrade !== 'websocket') {
			const url = new URL(request.url);
			if (url.pathname === '/tcptest') return await tcpTest();
			return new Response('ok', { status: 200 });
		}
		return serveVless(request);
	},
};

async function tcpTest() {
	const out = [];
	try {
		const r = await fetch('https://example.com/', { method: 'GET' });
		out.push('fetch https example.com: status ' + r.status);
	} catch (e) { out.push('fetch fail: ' + e); }
	async function rawTest(host, port, payload) {
		let lastErr = null;
		for (let i = 0; i < 5; i++) {
			try {
				const s = connect({ hostname: host, port });
				await Promise.race([
					s.opened,
					new Promise((_, rej) => setTimeout(() => rej(new Error('opened timeout')), 5000)),
				]);
				const w = s.writable.getWriter();
				await w.write(new TextEncoder().encode(payload));
				w.releaseLock();
				const reader = s.readable.getReader();
				let timer;
				const timeout = new Promise(res => { timer = setTimeout(() => res({ timeout: true }), 8000); });
				const res = await Promise.race([reader.read(), timeout]);
				clearTimeout(timer);
				if (res.timeout) return 'tcp ' + host + ':' + port + ': TIMEOUT no data in 8s (attempt ' + (i + 1) + ')';
				if (res.done) return 'tcp ' + host + ':' + port + ': CLOSED with no data (attempt ' + (i + 1) + ')';
				return 'tcp ' + host + ':' + port + ': got ' + res.value.length + ' bytes head=' + new TextDecoder().decode(res.value.slice(0, 60)).replace(/\r/g, '\\r').replace(/\n/g, '\\n') + ' (attempt ' + (i + 1) + ')';
			} catch (e) {
				lastErr = e;
				await new Promise(r => setTimeout(r, 150));
			}
		}
		return 'tcp ' + host + ':' + port + ' fail after retries: ' + lastErr;
	}
	out.push(await rawTest('example.com', 80, 'GET / HTTP/1.0\r\nHost: example.com\r\n\r\n'));
	out.push(await rawTest('example.com', 443, 'GET / HTTP/1.0\r\nHost: example.com\r\n\r\n'));
	return new Response(out.join('\n'), { status: 200 });
}

function b64urlToBytes(s) {
	if (!s) return null;
	try {
		s = s.replace(/-/g, '+').replace(/_/g, '/');
		const bin = atob(s);
		const out = new Uint8Array(bin.length);
		for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
		return out.buffer;
	} catch {
		return null;
	}
}

function uuidText(bytes, off) {
	const h = [...bytes.slice(off, off + 16)].map(b => b.toString(16).padStart(2, '0'));
	return `${h[0]}${h[1]}${h[2]}${h[3]}-${h[4]}${h[5]}-${h[6]}${h[7]}-${h[8]}${h[9]}-${h[10]}${h[11]}${h[12]}${h[13]}${h[14]}${h[15]}`;
}

function parseHeader(buf) {
	if (buf.byteLength < 24) throw new Error('short header');
	const ver = new Uint8Array(buf.slice(0, 1))[0];
	if (uuidText(new Uint8Array(buf), 1) !== NODE_ID) throw new Error('bad id');
	const optLen = new Uint8Array(buf.slice(17, 18))[0];
	const cmd = new Uint8Array(buf.slice(18 + optLen, 19 + optLen))[0];
	if (cmd !== 1 && cmd !== 2) throw new Error('bad cmd ' + cmd);
	const pOff = 19 + optLen;
	const port = new DataView(buf.slice(pOff, pOff + 2)).getUint16(0);
	const aType = new Uint8Array(buf.slice(pOff + 2, pOff + 3))[0];
	let aOff = pOff + 3, addr = '';
	if (aType === 1) {
		addr = [...new Uint8Array(buf.slice(aOff, aOff + 4))].join('.');
		aOff += 4;
	} else if (aType === 2) {
		const n = new Uint8Array(buf.slice(aOff, aOff + 1))[0];
		addr = new TextDecoder().decode(buf.slice(aOff + 1, aOff + 1 + n));
		aOff += 1 + n;
	} else if (aType === 3) {
		const dv = new DataView(buf.slice(aOff, aOff + 16));
		const parts = [];
		for (let i = 0; i < 8; i++) parts.push(dv.getUint16(i * 2).toString(16));
		addr = parts.join(':');
		aOff += 16;
	} else {
		throw new Error('bad addr type ' + aType);
	}
	return { ver, udp: cmd === 2, addr, port, dataOff: aOff };
}

function closeSafe(ws) {
	try {
		if (ws.readyState === 1 || ws.readyState === 2) ws.close();
	} catch { /* ignore */ }
}

async function serveVless(request) {
	const pair = new WebSocketPair();
	const [client, server] = Object.values(pair);
	server.accept();

	let stopped = false;
	const inbound = new ReadableStream({
		start(ctrl) {
			server.addEventListener('message', ev => {
				console.log('DBG ws msg len=' + (ev.data && ev.data.byteLength !== undefined ? ev.data.byteLength : typeof ev.data));
				if (!stopped) ctrl.enqueue(ev.data);
			});
			server.addEventListener('close', () => { console.log('DBG ws close'); closeSafe(server); if (!stopped) { stopped = true; ctrl.close(); } });
			server.addEventListener('error', err => { console.log('DBG ws error ' + err); if (!stopped) { stopped = true; ctrl.error(err); } });
			const early = b64urlToBytes(request.headers.get('sec-websocket-protocol') || '');
			console.log('DBG stream start early=' + (early ? early.byteLength : 0));
			if (early) ctrl.enqueue(early);
		},
		cancel() { stopped = true; closeSafe(server); },
	});

	let sock = null, udpWrite = null, dnsMode = false;
	let headBuf = null;

	inbound.pipeTo(new WritableStream({
		async write(chunk) {
			console.log('DBG write chunk len=' + chunk.byteLength + ' hasSock=' + !!sock);
			if (dnsMode && udpWrite) { udpWrite(chunk); return; }
			if (sock) {
				const w = sock.writable.getWriter();
				await w.write(chunk);
				w.releaseLock();
				return;
			}
			const h = parseHeader(chunk);
			console.log('DBG parsed ' + h.addr + ':' + h.port + ' udp=' + h.udp);
			headBuf = new Uint8Array([h.ver, 0]);
			const data = chunk.slice(h.dataOff);
			if (h.udp) {
				if (h.port !== 53) throw new Error('udp only dns');
				dnsMode = true;
				udpWrite = await startDns(server, headBuf);
				udpWrite(data);
				return;
			}
			sock = await openTcp(h.addr, h.port, data, server, headBuf);
			console.log('DBG openTcp done');
		},
		close() { console.log('DBG inbound close'); },
		abort() { console.log('DBG inbound abort'); },
	})).catch((err) => {
		console.log('DBG pipe err ' + (err && err.stack ? err.stack : String(err)));
		try { server.send('WORKER-ERR: ' + (err && err.stack ? err.stack : String(err))); } catch { /* ignore */ }
		closeSafe(server);
	});

	return new Response(null, { status: 101, webSocket: client });
}

async function openTcp(addr, port, firstData, ws, headBuf) {
	async function tryConnect(host, tries) {
		let lastErr = null;
		for (let i = 0; i < tries; i++) {
			try {
				const s = connect({ hostname: host, port });
				await Promise.race([
					s.opened,
					new Promise((_, rej) => setTimeout(() => rej(new Error('opened timeout')), 5000)),
				]);
				const w = s.writable.getWriter();
				await w.write(firstData);
				console.log('DBG wrote firstData via ' + host + ' attempt=' + (i + 1));
				w.releaseLock();
				return s;
			} catch (e) {
				lastErr = e;
				console.log('DBG connect attempt ' + (i + 1) + ' to ' + host + ' fail: ' + e);
				await new Promise(r => setTimeout(r, 100));
			}
		}
		throw lastErr;
	}
	const candidates = [addr, ...FALLBACK_HOSTS];
	let s = null, lastErr = null;
	for (const host of candidates) {
		try {
			console.log('DBG connecting ' + host + ':' + port);
			s = await tryConnect(host, host === addr ? 3 : 3);
			break;
		} catch (e) {
			lastErr = e;
			console.log('DBG candidate ' + host + ' exhausted: ' + e);
		}
	}
	if (!s) throw lastErr || new Error('all candidates failed');
	let first = true;
	s.readable.pipeTo(new WritableStream({
		async write(chunk) {
			console.log('DBG back chunk len=' + chunk.length + ' first=' + first);
			if (ws.readyState !== 1) return;
			if (first) {
				first = false;
				const merged = new Uint8Array(headBuf.length + chunk.length);
				merged.set(headBuf, 0);
				merged.set(chunk, headBuf.length);
				ws.send(merged);
			} else {
				ws.send(chunk);
			}
		},
		close() { console.log('DBG socket close'); },
		abort() { console.log('DBG socket abort'); },
	})).catch((e) => { console.log('DBG socket pipe err ' + e); closeSafe(ws); });
	return s;
}

async function startDns(ws, headBuf) {
	let sent = false;
	const ts = new TransformStream({
		transform(chunk, ctrl) {
			let i = 0;
			while (i + 2 <= chunk.byteLength) {
				const n = new DataView(chunk.slice(i, i + 2)).getUint16(0);
				ctrl.enqueue(new Uint8Array(chunk.slice(i + 2, i + 2 + n)));
				i += 2 + n;
			}
		},
	});
	ts.readable.pipeTo(new WritableStream({
		async write(q) {
			const r = await fetch('https://1.1.1.1/dns-query', {
				method: 'POST',
				headers: { 'content-type': 'application/dns-message' },
				body: q,
			});
			const buf = await r.arrayBuffer();
			const len = new Uint8Array([(buf.byteLength >> 8) & 255, buf.byteLength & 255]);
			if (ws.readyState !== 1) return;
			const parts = sent ? [len, new Uint8Array(buf)] : [headBuf, len, new Uint8Array(buf)];
			sent = true;
			let total = 0;
			for (const p of parts) total += p.length;
			const merged = new Uint8Array(total);
			let o = 0;
			for (const p of parts) { merged.set(p, o); o += p.length; }
			ws.send(merged);
		},
	})).catch(() => { /* done */ });
	const w = ts.writable.getWriter();
	return chunk => { w.write(chunk); };
}
