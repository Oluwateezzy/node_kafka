const net = require('net');

class Consumer {
    constructor(brokerAddress, topic, partition, groupId) {
        const [host, port] = brokerAddress.split(':');
        this.host = host;
        this.port = parseInt(port);
        this.topic = topic;
        this.partition = partition;
        this.groupId = groupId;
        this.currentOffset = 0;
        this.client = new net.Socket();
    }

    async connect() {
        return new Promise((resolve, reject) => {
            this.client.connect(this.port, this.host, () => {
                console.log(`Connected to broker at ${this.host}:${this.port} (Group: ${this.groupId})`);
                resolve();
            });
            this.client.on('error', (error) => {
                console.error(`Connection error: ${error.message}`);
                reject(error);
            });
        });
    }

    async syncOffset() {
        return new Promise((resolve, reject) => {
            console.log(`Fetching last committed offset for group: ${this.groupId}...`);
            
            const errorHandler = (err) => reject(err);
            this.client.once('error', errorHandler);

            this.client.write(JSON.stringify({
                type: 'GET_OFFSET',
                topic: this.topic,
                partition: this.partition,
                groupId: this.groupId
            }) + '\n');

            this.client.once('data', (data) => {
                this.client.removeListener('error', errorHandler);
                try {
                    const response = JSON.parse(data.toString());
                    if (response.type === 'get_offset_response') {
                        this.currentOffset = response.offset;
                        console.log(`Resuming from offset: ${this.currentOffset}`);
                        resolve();
                    }
                } catch (e) {
                    reject(e);
                }
            });
        });
    }

    async fetch() {
        return new Promise((resolve, reject) => {
            const request = {
                type: 'FETCH',
                topic: this.topic,
                partition: this.partition,
                offset: this.currentOffset
            };

            const errorHandler = (err) => reject(err);
            this.client.once('error', errorHandler);

            // CRITICAL: Always end JSON with \n for the broker's split() logic
            this.client.write(JSON.stringify(request) + '\n');

            this.client.once('data', (data) => {
                this.client.removeListener('error', errorHandler);
                try {
                    const response = JSON.parse(data.toString());
                    if (response.type === 'fetch_response') {
                        this.currentOffset = response.nextOffset;
                        resolve(response.messages);
                    } else if (response.type === 'error') {
                        reject(new Error(response.message));
                    }
                } catch (e) {
                    reject(e);
                }
            });
        });
    }

    async commit() {
        return new Promise((resolve, reject) => {
            const request = {
                type: 'COMMIT_OFFSET',
                topic: this.topic,
                partition: this.partition,
                groupId: this.groupId,
                offset: this.currentOffset
            };
            
            const errorHandler = (err) => reject(err);
            this.client.once('error', errorHandler);

            this.client.write(JSON.stringify(request) + '\n');

            this.client.once('data', (data) => {
                this.client.removeListener('error', errorHandler);
                resolve();
            });
        });
    }

    async start(handler) {
        console.log('Starting consumer loop...');
        await this.syncOffset();

        while (true) {
            try {
                const messages = await this.fetch();
                if (messages.length > 0) {
                    for (const msg of messages) {
                        handler(msg.message, msg.offset);
                    }
                    // Commit progress after processing the batch
                    await this.commit();
                }
            } catch (err) {
                console.error('Fetch error:', err.message);
            }
            await new Promise((resolve) => setTimeout(resolve, 1000));
        }
    }

    disconnect() {
        this.client.destroy();
    }
}

module.exports = Consumer;