const fs = require('fs');
const path = require('path');
const { EventEmitter } = require('events');
const { pipeline } = require('stream');
const { promisify } = require('util');

const pipelineAsync = promisify(pipeline);

class FileProcessor extends EventEmitter {
  constructor(config = {}) {
    super();
    this.config = {
      chunkSize: config.chunkSize || 64 * 1024,
      concurrency: config.concurrency || 4,
      ...config
    };
    this.processing = new Map();
  }

  async process(filePath, handler) {
    const id = this._generateId();
    this.processing.set(id, { filePath, status: 'processing' });
    this.emit('start', { id, filePath });

    try {
      const stream = fs.createReadStream(filePath, {
        highWaterMark: this.config.chunkSize
      });

      const chunks = [];
      for await (const chunk of stream) {
        const result = await handler(chunk);
        chunks.push(result);
      }

      this.processing.delete(id);
      this.emit('complete', { id, filePath, chunks: chunks.length });
      return chunks;
    } catch (error) {
      this.processing.delete(id);
      this.emit('error', { id, filePath, error });
      throw error;
    }
  }

  async processDirectory(dirPath, handler, options = {}) {
    const files = await this._listFiles(dirPath, options.recursive);
    const results = [];

    for (const file of files) {
      if (options.filter && !options.filter(file)) {
        continue;
      }

      try {
        const result = await this.process(file, handler);
        results.push({ file, result });
      } catch (error) {
        results.push({ file, error });
      }
    }

    return results;
  }

  async _listFiles(dirPath, recursive = false) {
    const files = [];
    const entries = await fs.promises.readdir(dirPath, { withFileTypes: true });

    for (const entry of entries) {
      const fullPath = path.join(dirPath, entry.name);

      if (entry.isDirectory() && recursive) {
        const subFiles = await this._listFiles(fullPath, recursive);
        files.push(...subFiles);
      } else if (entry.isFile()) {
        files.push(fullPath);
      }
    }

    return files;
  }

  _generateId() {
    return `${Date.now()}-${Math.random().toString(36).substring(2, 15)}`;
  }

  getStatus() {
    return {
      processing: this.processing.size,
      items: Array.from(this.processing.values())
    };
  }
}

class FileTransformer {
  constructor(config = {}) {
    this.config = config;
    this.transformers = new Map();
  }

  register(name, fn) {
    this.transformers.set(name, fn);
  }

  async transform(inputPath, outputPath, transformerName) {
    const transformer = this.transformers.get(transformerName);
    if (!transformer) {
      throw new Error(`Transformer ${transformerName} not found`);
    }

    const input = fs.createReadStream(inputPath);
    const output = fs.createWriteStream(outputPath);

    await pipelineAsync(input, transformer, output);
  }
}

class FileWatcher extends EventEmitter {
  constructor(config = {}) {
    super();
    this.config = config;
    this.watchers = new Map();
  }

  watch(filePath, handler) {
    const watcher = fs.watch(filePath, (eventType, filename) => {
      this.emit('change', { eventType, filename, path: filePath });
      if (handler) {
        handler(eventType, filename);
      }
    });

    this.watchers.set(filePath, watcher);
  }

  unwatch(filePath) {
    const watcher = this.watchers.get(filePath);
    if (watcher) {
      watcher.close();
      this.watchers.delete(filePath);
    }
  }

  unwatchAll() {
    for (const watcher of this.watchers.values()) {
      watcher.close();
    }
    this.watchers.clear();
  }
}

class FileBatcher {
  constructor(config = {}) {
    this.config = {
      batchSize: config.batchSize || 10,
      timeout: config.timeout || 5000,
      ...config
    };
    this.batch = [];
    this.timer = null;
  }

  add(file, handler) {
    this.batch.push({ file, handler });

    if (this.batch.length >= this.config.batchSize) {
      this.flush();
    } else if (!this.timer) {
      this.timer = setTimeout(() => this.flush(), this.config.timeout);
    }
  }

  async flush() {
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }

    if (this.batch.length === 0) {
      return;
    }

    const items = this.batch.splice(0);
    const results = await Promise.all(
      items.map(({ file, handler }) => handler(file))
    );

    return results;
  }
}

module.exports = {
  FileProcessor,
  FileTransformer,
  FileWatcher,
  FileBatcher
};
