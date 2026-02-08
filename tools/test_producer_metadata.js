const Producer = require('../producer');

async function testProducerMetadata() {
    const producer = new Producer('localhost:9092');
    try {
        await producer.connect();
        console.log('Producer connected. Fetching metadata...');

        const metadata = await producer.getMetadata('test-topic');
        console.log('--- METADATA RECEIVED BY PRODUCER ---');
        console.log(JSON.stringify(metadata, null, 2));
        console.log('------------------------------------');

        producer.disconnect();
    } catch (err) {
        console.error('Error:', err.message);
    }
}

testProducerMetadata();
