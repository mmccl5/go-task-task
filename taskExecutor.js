class TaskExecutor {
  constructor(concurrency = 2) {
    this.concurrency = concurrency;
    this.running = 0;
    this.queue = [];
  }

  async run(task) {
    return new Promise((resolve, reject) => {
      this.queue.push({ task, resolve, reject });
      this._next();
    });
  }

  _next() {
    if (this.running >= this.concurrency || this.queue.length === 0) {
      return;
    }

    this.running++;
    const { task, resolve, reject } = this.queue.shift();

    Promise.resolve()
      .then(() => task())
      .then(
        (result) => {
          this.running--;
          resolve(result);
          this._next();
        },
        (error) => {
          this.running--;
          reject(error);
          this._next();
        }
      );
  }
}

module.exports = TaskExecutor;