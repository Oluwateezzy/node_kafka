
const CommitLog = require('./commitLog');
const path = require('path');
const net = require('net');

class Broker {
    constructor(port) {
        this.port = port;
        this.logs = new Map();
        this.offset = new Map();
    }

    getLog(topic, partition) {
        const partitionKey = `${topic}-${partition}`;
        if (!this.logs.has(partitionKey)) {
            const logPath = path.join(__dirname, 'data', topic, partition);
            this.logs.set(partitionKey, new CommitLog(logPath));
        }
        return this.logs.get(partitionKey);
    }

    start(){
        const server = net.createServer((socket) => {
            console.log('Client connected');

            socket.on('data', async (data) => {
                const chunks = data.toString().split('\n');

                console.log(`[TCP] Received ${data.length} bytes`);
                
                const hex = data.toString('hex').match(/.{1,2}/g).join(' ');
                console.log(`[TCP] Hex: ${hex}`);
                
                for (const chunk of chunks) {
                    if (!chunk.trim()) continue;

                    try {
                        const request = JSON.parse(chunk);
                        console.log('Received request:', request.type);
                        console.log(`[PARSED] Request type: ${request.type}`);

                        if (request.type === 'COMMIT_OFFSET') {
                            const key = `${request.topic}-${request.partition}:${request.groupId}`;
                            this.offset.set(key, request.offset);
                            socket.write(JSON.stringify({
                                type: 'commit_response',
                                status: 'success'
                            }) + '\n');
                        }
                        else if (request.type === 'GET_OFFSET') {
                            const key = `${request.topic}-${request.partition}:${request.groupId}`;
                            const offset = this.offset.get(key) || 0;
                            socket.write(JSON.stringify({
                                type: 'get_offset_response',
                                offset
                            }) + '\n');
                        }
                        
                        if (request.type === 'PRODUCE') {
                            const log = this.getLog(request.topic, request.partition);
                            console.log(`log: ${JSON.stringify(log)}`)
                            const offset = await log.append(request.data);
                            socket.write(JSON.stringify({
                                type: 'produce_response',
                                offset
                            }) + '\n');
                        } else if (request.type === 'FETCH') {
                            const log = this.getLog(request.topic, request.partition);
                            const { messages, nextOffset } = await log.read(request.offset || 0);
                            socket.write(JSON.stringify({
                                type: 'fetch_response',
                                messages,
                                nextOffset
                            }) + '\n');
                        } else if (request.type === 'METADATA') {
                            socket.write(JSON.stringify({
                                type: 'metadata_response',
                                brokers: [{ id: 0, host: 'localhost', port: this.port }],
                                topics: [
                                    { 
                                        name: request.topic || 'all', 
                                        partitions: [
                                            { id: 0, leader: 0 },
                                            { id: 1, leader: 0 }
                                        ] 
                                    }
                                ]
                            }) + '\n');
                            console.log(`[METADATA] Served cluster layout for topic: ${request.topic}`);
                        }
                    } catch (error) {
                        console.error('Error parsing request:', error, 'Chunk:', chunk);
                        socket.write(JSON.stringify({
                            type: 'error',
                            message: error.message
                        }) + '\n');
                    }
                }
            })
        })

        server.listen(this.port, () => {
            console.log(`Broker listening on port ${this.port}`);
        })
    }
}

const broker = new Broker(9092);
broker.start();