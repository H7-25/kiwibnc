const MessageStoreSqlite = require('./sqlite');
const MessageStoreFlatfile = require('./flatfile');

class MessageStores {
    constructor(config) {
        this.conf = config;
        this.stores = [];
    }

    async init() {
        if (this.conf.get('logging.database')) {
            let m = new MessageStoreSqlite(this.conf);
            await m.init();
            this.stores.push(m);
        }
        if (this.conf.get('logging.files')) {
            let m = new MessageStoreFlatfile(this.conf);
            await m.init();
            this.stores.push(m);
        }
        if (this.conf.get('logging.custom')) {
            let path = this.conf.get('logging.custom')
            let store = require(this.conf.relativePath(path));
            let m = new store(this.conf);
            await m.init();
            this.stores.push(m);
        }
    }

    async getTargets(...args) {
        let readable = this.stores.find(s =>
            s.supportsRead && typeof s.getTargets === 'function'
        );
        if (!readable) {
            return [];
        }

        return await readable.getTargets(...args);
    }

    async getReactionEventsForMessages(...args) {
        const readable = this.stores.find(s => s.supportsRead);

        if (
            !readable ||
            typeof readable.getReactionEventsForMessages !== 'function'
        ) {
            return [];
        }

        return await readable.getReactionEventsForMessages(...args);
    }

    get supportsReactionPlayback() {
        const readable = this.stores.find(s => s.supportsRead);

        return Boolean(
            readable &&
            typeof readable.getReactionEventsForMessages === 'function'
        );
    }

    get supportsTimelinePlayback() {
        const readable = this.stores.find(s => s.supportsRead);

        return Boolean(
            readable &&
            typeof readable.getTimelinePage === 'function' &&
            typeof readable.getTimelineTargets === 'function'
        );
    }

    async getTimelinePage(...args) {
        const readable = this.stores.find(s => s.supportsRead);

        if (
            !readable ||
            typeof readable.getTimelinePage !== 'function'
        ) {
            return null;
        }

        return await readable.getTimelinePage(...args);
    }

    async getTimelineTargets(...args) {
        const readable = this.stores.find(s => s.supportsRead);

        if (
            !readable ||
            typeof readable.getTimelineTargets !== 'function'
        ) {
            return null;
        }

        return await readable.getTimelineTargets(...args);
    }

    async getMessagesFromMsgId(...args) {
        let readable = this.stores.find(s => s.supportsRead);
        if (!readable) {
            return [];
        }

        return await readable.getMessagesFromMsgId(...args);
    }

    async getMessagesFromTime(...args) {
        let readable = this.stores.find(s => s.supportsRead);
        if (!readable) {
            return [];
        }

        return await readable.getMessagesFromTime(...args);
    }

    async getMessagesBeforeMsgId(...args) {
        let readable = this.stores.find(s => s.supportsRead);
        if (!readable) {
            return [];
        }

        return await readable.getMessagesBeforeMsgId(...args);
    }

    async getMessagesBeforeTime(...args) {
        let readable = this.stores.find(s => s.supportsRead);
        if (!readable) {
            return [];
        }

        return await readable.getMessagesBeforeTime(...args);
    }

    async getMessagesBetween(...args) {
        let readable = this.stores.find(s => s.supportsRead);
        if (!readable) {
            return [];
        }

        return await readable.getMessagesBetween(...args);
    }

    async countMessagesSince(...args) {
        let readable = this.stores.find(s => s.supportsRead);
        if (!readable || typeof readable.countMessagesSince !== 'function') {
            return 0;
        }

        return await readable.countMessagesSince(...args);
    }

    async getNthLatestMessageTime(...args) {
        let readable = this.stores.find(s => s.supportsRead);
        if (!readable || typeof readable.getNthLatestMessageTime !== 'function') {
            return 0;
        }

        return await readable.getNthLatestMessageTime(...args);
    }

    get connectHistory() {
        let readable = this.stores.find(s => s.supportsRead);
        return readable ? readable.connectHistory : 50;
    }

    async storeMessage(...args) {
        this.stores.filter(s => s.supportsWrite).forEach(async store => {
            await store.storeMessage(...args);
        });
    }

    async storeReactionEvent(event) {
        for (const store of this.stores) {
            if (
                store.supportsWrite &&
                typeof store.storeReactionEvent === 'function'
            ) {
                await store.storeReactionEvent(event);
            }
        }
    }

    async deleteUserMessages(userId) {
        for (const store of this.stores) {
            if (typeof store.deleteUserMessages === 'function') {
                await store.deleteUserMessages(userId);
            }
        }
    }
}

module.exports = MessageStores;
