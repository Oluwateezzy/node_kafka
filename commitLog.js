const fs = require('fs');
const path = require('path');
const MAX_SEGMENT_SIZE = 1024;
const INDEX_INTERVAL_BYTES = 100;

class CommitLog {

    constructor(dirPath) {
        this.directory = dirPath;

        if (!fs.existsSync(this.directory)) {
            fs.mkdirSync(this.directory, { recursive: true });
        }
    }

    getSegments() {
        const files = fs.readdirSync(this.directory);
        return files
            .filter(f => f.endsWith('.log'))
            .map(f => parseInt(f.replace('.log', ''), 10))
            .sort((a, b) => a - b);
    }
    getSegmentPath(offset) {
        return path.join(this.directory, offset.toString().padStart(10, '0') + '.log');
    }

    async append(message) {
        let segments = this.getSegments();
        
        // Bootstrap: Create the first file if none exist
        if (segments.length === 0) {
            fs.writeFileSync(this.getSegmentPath(0), '');
            segments = [0];
        }
        let baseOffset = segments[segments.length - 1];
        let activePath = this.getSegmentPath(baseOffset);
        
        const stats = fs.statSync(activePath);
        const formattedMessage = JSON.stringify(message) + '\n';
        const msgSize = Buffer.byteLength(formattedMessage, 'utf8');
        // Check if we need to rotate
        if (stats.size + msgSize > MAX_SEGMENT_SIZE) {
            baseOffset = baseOffset + stats.size; 
            activePath = this.getSegmentPath(baseOffset);
            fs.writeFileSync(activePath, '');
            console.log(`Rotating to new segment: ${path.basename(activePath)}`);
        }
        const relativeOffset = fs.statSync(activePath).size;
        fs.appendFileSync(activePath, formattedMessage);

        const indexPath = activePath.replace('.log', '.index');
        const lastIndexEntryPos = stats.size;

        if (Math.floor(lastIndexEntryPos / INDEX_INTERVAL_BYTES) < Math.floor((lastIndexEntryPos + msgSize) / INDEX_INTERVAL_BYTES)) {
            const indexEntry = `${baseOffset + relativeOffset}, ${relativeOffset}\n`;
            fs.appendFileSync(indexPath, indexEntry);
            console.log(`[INDEX] Added entry to ${path.basename(indexPath)}: ${indexEntry.trim()}`);
        }

        return baseOffset + relativeOffset; 
    }

    async read(targetOffset) {
        const segments = this.getSegments();
        if (segments.length === 0) return { messages: [], nextOffset: targetOffset };

        let segmentbase = segments[0];

        for (const segment of segments) {
            if (segment <= targetOffset) {
                segmentbase = segment;
            }
        }

        const logPath = this.getSegmentPath(segmentbase);
        const buffer = fs.readFileSync(logPath);
        const relativeOffset = targetOffset - segmentbase;

        if (relativeOffset >= buffer.length) {
            const nextIdx = segments.indexOf(segmentbase) + 1;
            if (nextIdx < segments.length) {
                const nextSegment = segments[nextIdx];
                return this.read(nextSegment);
            }
            return { messages: [], nextOffset: targetOffset };
        }

        const data = buffer.toString('utf8', relativeOffset);
        const lines = data.split('\n');
    
        const messages = [];
        let currentTotalOffset = targetOffset;
        for (const line of lines) {
            if (line.trim() === '') {
                currentTotalOffset += 1;
                continue;
            }
            try {
                messages.push({
                    offset: currentTotalOffset,
                    message: JSON.parse(line)
                });
            } catch (e) { break; }
            
            currentTotalOffset += Buffer.byteLength(line, 'utf8') + 1;
            }
        return { messages, nextOffset: currentTotalOffset };
    }
}

module.exports = CommitLog;