// server.js (Cloudflare Workers + Durable Object) — ARQUIVO ÚNICO (cole direto no editor do painel)

/*
 * MESMO protocolo do server.js do Node (HTTP GET/POST + WebSocket, salas, maxAwait, resposta por messageId, 4400/4401, GET_CLIENTS).
 * DIFERENÇAS (obrigatórias na Cloudflare):
 *   - UM Durable Object ("Hub") faz o papel do processo Node: todas as salas vivem nele, então uma mensagem pode ir de uma sala para OUTRA
 *     e um POST HTTP pode esperar a resposta de um cliente WebSocket (igual ao Node).
 *   - As salas NÃO ficam em um objeto 'rooms': cada WebSocket é aceito com a sala como TAG (ctx.acceptWebSocket(ws, [room])) e os metadados vão em serializeAttachment.
 *   - 'ping' → 'pong' é respondido pela própria Cloudflare (setWebSocketAutoResponse), sem acordar o Durable Object.
 *   - A senha vem do secret PSW (npx wrangler secret put PSW), não da constante do utilities.js.
 * Arquivo ÚNICO: as funções do utilities.js que o servidor usa já estão embutidas abaixo.
 */


import { DurableObject } from 'cloudflare:workers';
// ── UTILITIES (embutido do utilities.js; só o que o servidor usa) ───────────
let bodyBytesMaxWs = 500 * 1024; // limite do WebSocket (500KB)
let bodyBytesMaxHttp = 50 * 1024 * 1024; // limite do body do HTTP (50MB)
let maxAwaitMax = 300; // maior maxAwait aceito (5 minutos)

function setRet({ ret, tag, msg, res, }) {
    ret = !!ret; return { ret, 'msg': `${tag}: ${ret ? 'OK' : 'ERRO'}${msg ? ` | ${msg}` : ''}`, ...(res !== undefined && { res, }), };
}

function formatDate({ date = new Date(), full = true, } = {}) {
    let p = (n, size = 2) => String(n).padStart(size, '0'); let hour = `${p(date.getHours())}:${p(date.getMinutes())}:${p(date.getSeconds())}`;
    return full ? `${p(date.getDate())}/${p(date.getMonth() + 1)}/${date.getFullYear()} ${hour}.${p(date.getMilliseconds(), 3)}` : hour;
}

function genMessageId(label) {
    let d = new Date(); let p = (n, size = 2) => String(n).padStart(size, '0');
    return `${d.getUTCFullYear()}_${p(d.getUTCMonth() + 1)}_${p(d.getUTCDate())}-${p(d.getUTCHours())}.${p(d.getUTCMinutes())}.${p(d.getUTCSeconds())}.${p(d.getUTCMilliseconds(), 3)}-${label}`;
}

let msgs = {
    'apenasGetOuPost': `APENAS GET OU POST`, 'urlInvalida': `URL INVÁLIDA`, 'jsonInvalido': `JSON INVÁLIDO`, 'erroInterno': `ERRO INTERNO`,
    'informarPsw': `INFORMAR 'psw'`, 'pswIncorreto': `'psw' INCORRETO`, 'informarRoom': `INFORMAR 'room'`, 'informarMessage': `INFORMAR 'message'`, 'roomInvalida': `'room' INVÁLIDA (MÁXIMO 256 CARACTERES)`,
    'informarBodyOuAction': `INFORMAR 'body' OU 'action'`, 'informarRoomOuMessageId': `INFORMAR 'room' OU 'messageId' (PARA RESPOSTA)`, 'actionInvalido': `action INVÁLIDO`,
    'bodyMuitoGrandeHttp': `body MUITO GRANDE`, 'bodyMuitoGrandeWs': `BODY MUITO GRANDE MANDE POR HTTP`,
    'maxAwaitAcimaDoMaximo': (max) => `'maxAwait' ACIMA DO MÁXIMO (${max}s)`, 'naoExisteRoom': (room) => `NÃO EXISTE room '${room}'`, 'naoExisteMessageId': (messageId) => `NÃO EXISTE messageId '${messageId}'`,
    'clienteNaoRespondeu': `CLIENTE NÃO RESPONDEU A TEMPO`, 'mensagemEnviada': `MENSAGEM ENVIADA`, 'mensagemRecebida': `MENSAGEM RECEBIDA`,
    'respostaRecebida': `RESPOSTA RECEBIDA`, 'respostaEnviada': `RESPOSTA ENVIADA`, 'clients': `CLIENTS`,
};

let send = (ws, obj) => { try { ws.send(JSON.stringify(obj)); } catch { } }; // socket fechando/fechado lança erro: ignora
let byteLength = (raw) => typeof raw === 'string' ? new TextEncoder().encode(raw).length : raw.byteLength;

function getType(headers) {
    let ua = String(headers.get('user-agent') ?? ''); if (headers.get('origin') || /mozilla/i.test(ua)) { return 'BROWSER'; } return (!ua || ua === 'node') ? 'NODE' : 'OUTRO';
}

export class Hub extends DurableObject {
    constructor(ctx, env) {
        super(ctx, env); this.pending = Object.create(null); // pending[messageId] = { answer, tag, timer, } (em memória: o timer ativo impede a hibernação enquanto há espera)
        this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong'));
    }

    async fetch(request) { return request.headers.get('Upgrade') === 'websocket' ? this.upgrade(request) : this.http(request); }

    // ── ENVIAR para uma sala ──────────────────────────────────────────────────
    sendMessage({ tag, roomDestination, maxAwait, message, messageId, roomOrigin, answer, }) {
        if (!roomDestination || message === undefined) { return answer(setRet({ tag, 'msg': !roomDestination ? msgs.informarRoom : msgs.informarMessage, })); }
        maxAwait = Number(maxAwait) || 0; if (maxAwait > maxAwaitMax) { return answer(setRet({ tag, 'msg': msgs.maxAwaitAcimaDoMaximo(maxAwaitMax), })); }
        let members = roomDestination.length <= 256 ? this.ctx.getWebSockets(roomDestination) : []; if (!members.length) { return answer(setRet({ tag, 'msg': msgs.naoExisteRoom(roomDestination), })); }
        if (maxAwait > 0) { this.pending[messageId] = { answer, tag, 'timer': setTimeout(() => { delete this.pending[messageId]; answer(setRet({ tag, 'msg': msgs.clienteNaoRespondeu, })); }, maxAwait * 1000), }; }
        for (let ws of members) { send(ws, setRet({ 'ret': true, 'tag': 'messageReceived [SERVER]', 'msg': msgs.mensagemRecebida, 'res': { messageId, maxAwait, roomOrigin, message, }, })); }
        if (!(maxAwait > 0)) { answer(setRet({ 'ret': true, tag, 'msg': msgs.mensagemEnviada, })); }
    }

    // ── RESPONDER (a primeira resposta vale) ──────────────────────────────────
    replyMessage({ tag, messageId, message, answer, }) {
        if (!messageId) { return answer(setRet({ tag, 'msg': msgs.informarRoomOuMessageId, })); } if (message === undefined) { return answer(setRet({ tag, 'msg': msgs.informarMessage, })); }
        let item = this.pending[messageId]; if (!item) { return answer(setRet({ tag, 'msg': msgs.naoExisteMessageId(messageId), })); } clearTimeout(item.timer); delete this.pending[messageId];
        item.answer(setRet({ 'ret': true, 'tag': item.tag, 'msg': msgs.respostaRecebida, 'res': { messageId, message, }, })); answer(setRet({ 'ret': true, tag, 'msg': msgs.respostaEnviada, }));
    }

    // ── HTTP ──────────────────────────────────────────────────────────────────
    async http(request) {
        let tag = 'SERVER [HTTP]'; let reply = (objRet) => Response.json(objRet, { 'status': objRet.ret ? 200 : 400, });
        try {
            if (request.method !== 'GET' && request.method !== 'POST') { return reply(setRet({ tag, 'msg': msgs.apenasGetOuPost, })); }
            let params = new URL(request.url).searchParams;

            let pswGiven = params.get('psw'); if (!pswGiven) { return reply(setRet({ tag, 'msg': msgs.informarPsw, })); } if (pswGiven !== this.env.PSW) { return reply(setRet({ tag, 'msg': msgs.pswIncorreto, })); }

            let action = params.get('action');
            if (action) { return Object.hasOwn(this.actions, action) ? reply(this.actions[action].call(this, { tag, })) : reply(setRet({ tag, 'msg': msgs.actionInvalido, })); }

            let raw;
            if (request.method === 'POST') {
                if (Number(request.headers.get('content-length')) > bodyBytesMaxHttp) { return reply(setRet({ tag, 'msg': msgs.bodyMuitoGrandeHttp, })); }
                let buffer = await request.arrayBuffer(); if (buffer.byteLength > bodyBytesMaxHttp) { return reply(setRet({ tag, 'msg': msgs.bodyMuitoGrandeHttp, })); } raw = new TextDecoder().decode(buffer);
            } else { raw = params.get('body'); }
            if (!raw || !raw.trim()) { return reply(setRet({ tag, 'msg': msgs.informarBodyOuAction, })); }
            let body; try { body = JSON.parse(raw) || {}; } catch { return reply(setRet({ tag, 'msg': msgs.jsonInvalido, })); }

            let { room, messageId, maxAwait, roomOrigin, message, } = body;
            return await new Promise((resolve) => { // a resposta HTTP só sai quando o 'answer' for chamado (igual ao Node: com maxAwait fica esperando o cliente responder)
                let answer = (objRet) => resolve(reply(objRet));
                if (room) { this.sendMessage({ tag, 'messageId': messageId || genMessageId('LEGACY_HTTP'), 'roomOrigin': (typeof roomOrigin === 'string' && roomOrigin) || 'LEGACY_HTTP', 'roomDestination': room, maxAwait, message, answer, }); }
                else { this.replyMessage({ tag, messageId, message, answer, }); }
            });
        } catch (catchErr) { console.log(`⚠️ [HTTP erro] | ${String(catchErr?.stack ?? catchErr)}`); return reply(setRet({ tag, 'msg': msgs.erroInterno, })); }
    }

    get actions() {
        return {
            'GET_CLIENTS': ({ tag, }) => {
                let res = Object.create(null); for (let ws of this.ctx.getWebSockets()) { let { room, connection, type, } = ws.deserializeAttachment() ?? {}; (res[room] ??= { 'connections': [], }).connections.push({ connection, type, }); }
                return setRet({ 'ret': true, tag, 'msg': msgs.clients, 'res': { 'hour': formatDate({ 'full': true, }), ...res, }, });
            },
        };
    }

    // ── WEBSOCKET: conexão ────────────────────────────────────────────────────
    upgrade(request) {
        let tag = 'SERVER [WS]'; let params = new URL(request.url).searchParams;
        let room = params.get('room'), advanced = params.get('advanced') === 'true', pswGiven = params.get('psw');
        let [client, server,] = Object.values(new WebSocketPair());

        // Recusa: aceita, manda o motivo e fecha com 4400/4401 (o cliente avançado NÃO reconecta). Ordem: psw primeiro
        let erro = !pswGiven ? [4400, msgs.informarPsw,] : pswGiven !== this.env.PSW ? [4401, msgs.pswIncorreto,] : !room ? [4400, msgs.informarRoom,] : room.length > 256 ? [4400, msgs.roomInvalida,] : null;
        if (erro) { server.accept(); send(server, setRet({ tag, 'msg': erro[1], })); server.close(erro[0], 'RECUSADO'); return new Response(null, { 'status': 101, 'webSocket': client, }); }

        this.ctx.acceptWebSocket(server, [room,]); // a sala é a TAG: getWebSockets(room) devolve os membros
        server.serializeAttachment({ room, advanced, 'connection': formatDate(), 'type': getType(request.headers), });
        return new Response(null, { 'status': 101, 'webSocket': client, });
    }

    // ── WEBSOCKET: mensagem ───────────────────────────────────────────────────
    async webSocketMessage(ws, raw) {
        let tag = 'SERVER [WS]';
        try {
            let { room: roomCurrent, advanced, } = ws.deserializeAttachment() ?? {};
            if (byteLength(raw) >= bodyBytesMaxWs) { return send(ws, setRet({ tag, 'msg': msgs.bodyMuitoGrandeWs, })); }
            let text = typeof raw === 'string' ? raw : new TextDecoder().decode(raw); if (text === 'ping') { return ws.send('pong'); } // normalmente já respondido pelo auto-response
            let body; try { body = JSON.parse(text) || {}; } catch { return send(ws, setRet({ tag, 'msg': msgs.jsonInvalido, })); }

            if (body.room) { // NOVA mensagem
                let messageId = body.messageId || genMessageId('LEGACY_WS');
                this.sendMessage({
                    tag, messageId, 'roomOrigin': roomCurrent, 'roomDestination': body.room, 'maxAwait': body.maxAwait, 'message': body.message,
                    'answer': (objRet) => send(ws, advanced ? { ...objRet, messageId, } : objRet),
                });
            } else { // RESPOSTA
                this.replyMessage({ tag, 'messageId': body.messageId, 'message': body.message, 'answer': (objRet) => send(ws, { ...objRet, 'replyTo': body.messageId, }), });
            }
        } catch (catchErr) { console.log(`⚠️ [WS message erro] | ${String(catchErr?.stack ?? catchErr)}`); }
    }

    async webSocketClose(ws, code) { try { ws.close(code >= 3000 && code <= 4999 ? code : 1000); } catch { } }
    async webSocketError(ws, error) { console.log(`⚠️ [WS erro] | ${String(error)}`); try { ws.close(1011); } catch { } }
}

// ── WORKER: manda TUDO (HTTP e WS) para o MESMO Durable Object, que age como o processo Node ──
export default {
    async fetch(request, env) { return env.HUB.get(env.HUB.idFromName('hub')).fetch(request); },
};
