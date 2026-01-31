const Producer = require('../producer');

async function run() {
  const producer = new Producer('localhost:9092');
  await producer.connect();

  console.log('Sending message 1 to P0...');
  const offset1 = await producer.send('test-topic', '0', { user: 'Alice', action: 'click' });
  console.log('Message 1 at offset:', offset1);

  console.log('Sending message 2 to P0...');
  const offset2 = await producer.send('test-topic', '0', { user: 'Bob', action: 'buy' });
  console.log('Message 2 at offset:', offset2);

  console.log('Sending to Partition 0...');
  const offset3 = await producer.send('test-topic', '0', { msg: 'Hello P0' });
  console.log('Sending to Partition 1...');
  const offset4 = await producer.send('test-topic', '1', { msg: 'Hello P1' });

  producer.disconnect();
}

run().catch(console.error);