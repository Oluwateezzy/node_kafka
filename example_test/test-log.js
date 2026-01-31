const CommitLog = require('../commitLog');
const path = require('path');
async function runTest() {
  const log = new CommitLog(path.join(__dirname, 'data/test-topic'));
  
  const offset1 = await log.append({ event: 'user_login', userId: 1 });
  const offset2 = await log.append({ event: 'user_logout', userId: 1 });
  console.log('Offset 1:', offset1);
  console.log('Offset 2:', offset2);
  
  // Verify file content
  const content = require('fs').readFileSync(path.join(__dirname, 'data/test-topic/000000.log'), 'utf8');
  console.log('\nLog File Content:\n' + content);

  // Test Reading
  console.log('\nReading from Offset 34:');
  const messages = await log.read(offset2);
  console.log(JSON.stringify(messages, null, 2));
}
runTest();