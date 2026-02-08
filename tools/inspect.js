const fs = require('fs');

const logPath = process.argv[2];

if (!logPath) {
    console.log('Usage: node inspect.js <path-to-log-file>');
    process.exit(1);
}

const buffer = fs.readFileSync(logPath);
let position = 0;

console.log(`Inspecting log: ${logPath}`);

const lines = buffer.toString().split('\n');
let logicalOffset = 0;

for (const line of lines) {
    if (!line.trim()) continue;

    const size = Buffer.byteLength(line, 'utf8') + 1;
    console.log(`[Pos: ${position.toString().padStart(4, ' ')}] Offset: ${logicalOffset} | Size: ${size}`);
    position += size;
    logicalOffset += size;
}