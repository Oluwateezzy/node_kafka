const net = require('net');

async function testMetadata() {
    const client = new net.Socket();
    client.connect(9092, 'localhost', () => {
        console.log('Connected to broker, sending METADATA request...');
        const request = {
            type: 'METADATA',
            topic: 'test-topic'
        };
        client.write(JSON.stringify(request) + '\n');
    });

    client.on('data', (data) => {
        console.log('--- RESPONSE RECEIVED ---');
        console.log(data.toString());
        console.log('-------------------------');
        client.destroy();
    });

    client.on('error', (err) => {
        console.error('Connection error:', err.message);
    });
}

testMetadata();
