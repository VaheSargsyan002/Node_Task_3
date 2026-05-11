const { EventEmitter } = require('events');
const { createReadStream, createWriteStream, statSync } = require('fs');
const { basename, resolve } = require('path');
const { Transform, pipeline } = require('stream');

class FileCopyEmitter extends EventEmitter {}

function createUppercaseTransform(eventBus, fileSize) {
  let copiedBytes = 0;
  let previousPercent = -1;

  return new Transform({
    transform(chunk, encoding, callback) {
      const chunkText = chunk.toString();
      const uppercasedChunk = chunkText.toUpperCase();

      copiedBytes += Buffer.byteLength(chunkText, encoding);

      const percent = fileSize === 0
        ? 100
        : Math.floor((copiedBytes / fileSize) * 100);

      if (percent !== previousPercent) {
        previousPercent = percent;
        eventBus.emit('progress', {
          copiedBytes,
          fileSize,
          percent,
        });
      }

      callback(null, uppercasedChunk);
    },
  });
}

function copyFileUppercase(inputFile, outputFile) {
  const eventBus = new FileCopyEmitter();
  const inputLocation = resolve(inputFile);
  const outputLocation = resolve(outputFile);
  const fileSize = statSync(inputLocation).size;

  const reader = createReadStream(inputLocation, {
    encoding: 'utf8',
    highWaterMark: 64 * 1024,
  });

  const uppercaseTransform = createUppercaseTransform(eventBus, fileSize);
  const writer = createWriteStream(outputLocation, {
    encoding: 'utf8',
  });
  let didEmitError = false;

  const emitErrorOnce = (error) => {
    if (didEmitError) {
      return;
    }

    didEmitError = true;
    eventBus.emit('error', error);
  };

  eventBus.on('start', ({ source, destination }) => {
    console.log(`Starting copy: ${basename(source)} -> ${basename(destination)}`);
  });

  eventBus.on('progress', ({ copiedBytes, fileSize: totalFileBytes, percent }) => {
    console.log(`Progress: ${percent}% (${copiedBytes}/${totalFileBytes} bytes)`);
  });

  eventBus.on('finish', ({ destination }) => {
    console.log(`Finished writing uppercase copy to ${destination}`);
  });

  eventBus.on('error', (error) => {
    console.error(`Copy failed: ${error.message}`);
  });

  reader.on('open', () => {
    eventBus.emit('start', {
      source: inputLocation,
      destination: outputLocation,
    });
  });

  reader.on('error', emitErrorOnce);
  uppercaseTransform.on('error', emitErrorOnce);
  writer.on('error', emitErrorOnce);

  return new Promise((resolveCopy, rejectCopy) => {
    pipeline(reader, uppercaseTransform, writer, (error) => {
      if (error) {
        emitErrorOnce(error);
        rejectCopy(error);
        return;
      }

      eventBus.emit('finish', { destination: outputLocation });
      resolveCopy();
    });
  });
}

async function main() {
  const [, , inputFile, outputFile] = process.argv;

  if (!inputFile || !outputFile) {
    console.log('Usage: node stream-file-copier.js <source-file> <destination-file>');
    process.exitCode = 1;
    return;
  }

  try {
    await copyFileUppercase(inputFile, outputFile);
  } catch {
    process.exitCode = 1;
  }
}

if (require.main === module) {
  main();
}

module.exports = {
  copyFileUppercase,
  createUppercaseTransform,
  FileCopyEmitter,
};
