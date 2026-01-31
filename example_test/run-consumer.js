const Consumer = require('../consumer');

async function run() {
  // We specify a Group ID so the broker can remember our progress
  const consumer = new Consumer('localhost:9092', 'test-topic', '0', 'my-group');
  
  await consumer.connect();

  console.log('Monitoring test-topic for new messages...');

  await consumer.start((message, offset) => {
    console.log(`[Offset ${offset}] Consumed:`, message);
  });
}

run().catch(console.error);