// One instance per IRC transport. Only the exact configured devel host opts in.
const { randomUUID } = require('crypto');
const { cloneIrcMessage } = require('../libs/helpers');
const msgIds = require('../libs/msgIdGenerator');

const required = ['message-tags', 'batch', 'labeled-response', 'echo-message'];
const prefix = 'kb-echo-';
const ownLabel = label => typeof label === 'string' && label.startsWith(prefix);

class CorrelatedEcho {
    static forHost(upstream) {
        const host = config.get('connections.experimental_echo_host', '');
        if (typeof host === 'string' && host && host === upstream.state.host) {
            return new CorrelatedEcho(upstream);
        }
        return null;
    }

    constructor(upstream) {
        this.upstream = upstream;
        this.mode = 'checking';
        this.receivedWelcome = false;
        this.listBeforeWelcome = null;
        this.groupChecked = false;
        this.pending = new Map();
        this.batches = new Map();
    }

    get hasWelcome() {
        // connection.existing sets netRegistered even on a preregistration socket.
        // registrationLines is cleared on open and records the actual upstream 001.
        return this.receivedWelcome || Boolean(this.restoredBatches &&
            this.upstream.state.registrationLines.some(([command]) => command === '001'));
    }

    welcomed() {
        this.receivedWelcome = true;
        if (this.listBeforeWelcome) {
            const caps = this.listBeforeWelcome;
            this.listBeforeWelcome = null;
            this.listed(caps);
        }
    }

    // Ordinary CAP LIST and the welcome can arrive in either order.
    listed(caps) {
        if (!this.hasWelcome) {
            this.listBeforeWelcome = new Set(caps);
            return;
        }
        if (this.requestedCaps) return;
        if (!this.groupChecked && this.offerGroup) {
            this.groupChecked = true;
            const missing = required.filter(cap => !caps.has(cap));
            if (missing.length) {
                this.mode = 'checking';
                this.requestedCaps = missing;
                this.upstream.writeLine('CAP', 'REQ', missing.join(' '));
                return;
            }
        }
        if (required.every(cap => caps.has(cap))) {
            this.mode = 'active';
        } else if (caps.has('echo-message')) {
            this.mode = 'checking';
            if (!this.removingEcho) {
                this.removingEcho = true;
                this.requestedCaps = ['-echo-message'];
                this.upstream.writeLine('CAP', 'REQ', '-echo-message');
            }
        } else {
            this.removingEcho = false;
            this.mode = 'legacy';
        }
    }

    capResponse(tokens) {
        if (this.requestedCaps && this.requestedCaps.some(cap => tokens.includes(cap))) {
            this.requestedCaps = null;
            this.upstream.writeLine('CAP', 'LIST');
            return true;
        }
        return false;
    }

    interested(msg) {
        return this.mode !== 'legacy' &&
            !(msg.command.toUpperCase() === 'PRIVMSG' && msg.params[0] === '*bnc');
    }

    report(entry, reason) {
        const client = this.upstream.conDict.get(entry.origin);
        if (client && client.upstream === this.upstream && client.state.connected) {
            client.writeStatus(reason);
        }
        l.warn('Experimental upstream echo:', reason, this.upstream.id, entry.origin);
    }

    async send(msg, client) {
        if (this.mode !== 'active' || !this.upstream.state.netRegistered ||
            !this.upstream.state.connected || this.pending.size >= 256) {
            client.writeStatus('Message not sent: upstream echo unavailable or pending limit reached.');
            return;
        }
        if (msg.command === 'TAGMSG' && !client.state.caps.has('message-tags')) return;
        if (!msg.params[0] || msg.params[0].includes(',')) {
            client.writeStatus('Message not sent: experimental upstream echo requires a single target.');
            return;
        }
        const label = prefix + randomUUID();
        const entry = { origin: client.id, command: msg.command.toUpperCase() };
        this.pending.set(label, entry);
        entry.timer = setTimeout(() => {
            this.report(entry, 'No upstream response yet; message outcome unknown.');
        }, 30000);
        entry.timer.unref();
        msg.tags.label = label;
        // Check again after asynchronous outbound hooks, immediately before IPC.
        const sent = await this.upstream.write(msg, null, () =>
            this.mode === 'active' && this.pending.has(label)).catch(err => {
            if (this.take(label)) this.report(entry, 'Upstream write failed; message outcome unknown.');
            l.warn('Experimental upstream write:', err.message);
            return false;
        });
        if (!sent && this.take(label)) {
            this.report(entry, 'Message not sent to upstream.');
        }
        return sent;
    }

    take(label) {
        const entry = this.pending.get(label);
        if (entry) {
            clearTimeout(entry.timer);
            this.pending.delete(label);
        }
        return entry;
    }

    close() {
        this.mode = 'closed';
        for (const [label, entry] of this.pending) {
            this.take(label);
            this.report(entry, 'Upstream disconnected; message outcome unknown.');
        }
        this.batches.clear();
    }

    async consume(msg) {
        const tags = msg.tags;
        const parent = this.batches.get(tags.batch);
        const label = parent ? parent.label : tags.label;
        const cmd = msg.command.toUpperCase();
        const marked = Object.prototype.hasOwnProperty.call(tags, 'inspircd.org/echo');
        // After a worker restart we have no ownership information for batches
        // opened before recovery. Never leak their members or closing frames.
        if (this.restoredBatches) {
            if (tags.batch && !this.restoredBatches.has(tags.batch)) return true;
            if (cmd === 'BATCH') {
                const token = msg.params[0] || '';
                const id = token.slice(1);
                if (token[0] === '+') this.restoredBatches.add(id);
                else if (token[0] === '-' && !this.restoredBatches.delete(id)) return true;
            }
        }
        if (cmd === 'BATCH') {
            const token = msg.params[0] || '';
            const id = token.slice(1);
            if (token[0] === '-' && this.batches.has(id)) {
                const batch = this.batches.get(id);
                this.batches.delete(id);
                if (batch.root) {
                    const entry = this.take(batch.label);
                    if (entry && entry.echo && !entry.ambiguous) await this.deliver(entry, entry.echo);
                    else if (entry) this.report(entry, 'Upstream batch ended without a unique echo; outcome unknown.');
                }
                return true;
            }
            if (token[0] === '+' && ownLabel(label)) {
                this.batches.set(id, { label, root: !parent });
                return true;
            }
        }
        if (!ownLabel(label)) {
            // InspIRCd explicitly marks its echoes. An unowned echo (including
            // TAGMSG) must not enter incoming PM, notification or history paths.
            return marked;
        }
        const entry = this.pending.get(label);
        if (!entry) return true; // Late duplicate or label from a retired session.
        delete tags.label;
        delete tags.batch;
        delete tags['inspircd.org/echo'];
        const con = this.upstream;
        if (cmd !== entry.command) {
            if (cmd === 'ACK') {
                if (parent) return true;
                this.take(label);
                this.report(entry, 'Upstream ACK without a message; outcome unknown.');
            } else {
                if (cmd === 'FAIL' || /^[45]\d\d$/.test(cmd) || cmd === '707') this.take(label);
                // Other labeled numerics and server advisories belong to the origin too.
                const origin = con.conDict.get(entry.origin);
                if (origin && origin.upstream === con && origin.state.connected) origin.writeMsg(msg);
            }
            return true;
        }

        if (parent) {
            // A labeled batch is one logical response. A later error in this
            // batch must still be able to veto publication of its provisional echo.
            if (entry.echo) entry.ambiguous = true;
            else entry.echo = msg;
        } else {
            this.take(label); // Claim before any store or downstream await.
            await this.deliver(entry, msg);
        }
        return true;
    }

    async deliver(entry, msg) {
        const con = this.upstream;
        const tags = msg.tags;
        const cmd = entry.command;
        const target = msg.params[0];
        const channel = con.isChannelName(target);
        const isReaction = cmd === 'TAGMSG' &&
            Boolean(tags['+reply']) &&
            (
                Boolean(tags['+draft/react']) !==
                Boolean(tags['+draft/unreact'])
            );
        const buffer = channel && con.state.getBuffer(target);
        if (buffer && !buffer.joined) return true;
        // The separate, unlabelled delivery to ourselves runs through the normal
        // incoming path, including history, for every attached client.
        const self = !channel && target.toLowerCase() === msg.nick.toLowerCase();
        if (cmd !== 'TAGMSG') {
            if (!tags.msgid) tags.msgid = tags['draft/msgid'] || msgIds.generateId();
            // The store uses draft/msgid first. Keep both spellings consistent
            // when an upstream supplies both.
            if (tags['draft/msgid']) tags['draft/msgid'] = tags.msgid;
            if (!self && con.state.logging && con.state.netRegistered) {
                await con.messages.storeMessage(msg, con, null);
            }
        }
        con.forEachClient(client => {
            if (!client.state.netRegistered) return;
            const origin = client.id === entry.origin;
            if ((origin || (!channel && !isReaction)) && !client.state.caps.has('echo-message')) return;
            if ((self || (cmd === 'TAGMSG' && !isReaction)) && !origin) return;
            if (isReaction && !client.state.caps.has('message-tags')) return;
            const copy = cloneIrcMessage(msg);
            if (!client.state.caps.has('message-tags')) {
                for (const key of Object.keys(copy.tags)) {
                    if (key.startsWith('+') || key === 'draft/msgid' || key === 'msgid') delete copy.tags[key];
                }
            }
            client.writeMsg(copy);
        });
    }
}

module.exports = { CorrelatedEcho, required, ownLabel };
