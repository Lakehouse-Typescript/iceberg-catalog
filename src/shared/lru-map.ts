export class LruMap<K, V extends {}> extends Map<K, V> {
  #weight = 0;
  #bytes = 0;

  constructor(
    private readonly maximumEntries: number,
    private readonly maximumWeight = Number.POSITIVE_INFINITY,
    private readonly weightOf: (value: V) => number = () => 1,
    private readonly maximumBytes = Number.POSITIVE_INFINITY,
    private readonly bytesOf: (value: V, key: K) => number = () => 0,
  ) {
    super();
  }

  override get(key: K): V | undefined {
    if (!super.has(key)) {
      return;
    }
    const value = super.get(key);
    if (value === undefined) {
      return;
    }
    super.delete(key);
    super.set(key, value);
    return value;
  }

  override set(key: K, value: V): this {
    const nextWeight = this.weightOf(value);
    const nextBytes = this.bytesOf(value, key);
    if (nextWeight > this.maximumWeight || nextBytes > this.maximumBytes) {
      this.delete(key);
      return this;
    }
    if (super.has(key)) {
      const previous = super.get(key);
      if (previous !== undefined) {
        this.#weight -= this.weightOf(previous);
        this.#bytes -= this.bytesOf(previous, key);
      }
      super.delete(key);
    }
    super.set(key, value);
    this.#weight += nextWeight;
    this.#bytes += nextBytes;
    this.#trim();
    return this;
  }

  override delete(key: K): boolean {
    if (!super.has(key)) {
      return false;
    }
    const value = super.get(key);
    if (value !== undefined) {
      this.#weight -= this.weightOf(value);
      this.#bytes -= this.bytesOf(value, key);
    }
    return super.delete(key);
  }

  override clear(): void {
    this.#weight = 0;
    this.#bytes = 0;
    super.clear();
  }

  #trim(): void {
    while (
      this.size > this.maximumEntries || this.#weight > this.maximumWeight ||
      this.#bytes > this.maximumBytes
    ) {
      const oldest = this.keys().next().value;
      if (oldest === undefined) {
        return;
      }
      this.delete(oldest);
    }
  }
}
