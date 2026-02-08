const net = require('net');

class Producer {
    constructor(brokerAddress) {
        const [host, port] = brokerAddress.split(':');
        this.host = host;
        this.port = parseInt(port);
        this.client = new net.Socket();
    }

    connect() {
        return new Promise((resolve, reject) => {
            this.client.connect(this.port, this.host, () => {
                console.log(`Connected to broker at ${this.host}:${this.port}`);
                resolve();
            });
            this.client.on('error', (error) => {
                console.error(`Failed to connect to broker at ${this.host}:${this.port}: ${error.message}`);
                reject(error);
            });
        });
    }

    async send(topic, partition, message) {
        return new Promise((resolve, reject) => {
            const request = {
                type: 'PRODUCE',
                topic,
                partition,
                data: message
            };
            this.client.write(JSON.stringify(request));

            this.client.once('data', (data) => {
                const response = JSON.parse(data);
                if (response.type === 'produce_response') {
                    resolve(response.offset);
                } else {
                    reject(new Error(`Unexpected response type: ${response.type}`));
                }
            });

            this.client.on('error', (error) => {
                console.error(`Failed to send message to broker at ${this.host}:${this.port}: ${error.message}`);
                reject(error);
            });
        })
    }
    async getMetadata(topic) {
        return new Promise((resolve, reject) => {
            const request = {
                type: 'METADATA',
                topic
            };
            this.client.write(JSON.stringify(request) + '\n');
            this.client.once('data', (data) => {
                const response = JSON.parse(data.toString());
                if (response.type === 'metadata_response') {
                    resolve(response);
                } else {
                    reject(new Error(`Unexpected response type: ${response.type}`));
                }
            });
        });
    }
    disconnect() {
        this.client.destroy();
    }
}

module.exports = Producer;
