# Benchmark Results

Machine: Apple Silicon (Darwin 24.5.0)
Each producer pushes 200,000 items. Best of 3 iterations reported.

## Symmetric (N producers, N consumers)

| Config        | Capacity | ops/sec     | Time      |
|---------------|----------|-------------|-----------|
|  1P /  1C     | 64       | 60,107,442  | 6.65ms    |
|  1P /  1C     | 256      | 77,400,010  | 5.17ms    |
|  1P /  1C     | 1024     | 95,492,925  | 4.19ms    |
|  2P /  2C     | 64       | 19,211,277  | 41.64ms   |
|  2P /  2C     | 256      | 20,330,368  | 39.35ms   |
|  2P /  2C     | 1024     | 27,627,569  | 28.96ms   |
|  4P /  4C     | 64       | 19,316,857  | 82.83ms   |
|  4P /  4C     | 256      | 17,930,419  | 89.23ms   |
|  4P /  4C     | 1024     | 17,058,797  | 93.79ms   |
|  8P /  8C     | 64       | 18,226,028  | 175.57ms  |
|  8P /  8C     | 256      | 18,053,465  | 177.25ms  |
|  8P /  8C     | 1024     | 20,736,189  | 154.32ms  |
| 16P / 16C     | 64       | 15,101,380  | 423.80ms  |
| 16P / 16C     | 256      | 15,725,508  | 406.98ms  |
| 16P / 16C     | 1024     | 23,079,239  | 277.31ms  |

## Asymmetric workloads

| Config        | Capacity | ops/sec      | Time      |
|---------------|----------|--------------|-----------|
|  8P /  2C     | 256      | 20,950,949   | 152.74ms  |
|  2P /  8C     | 256      | 80,469,574   | 39.77ms   |
| 16P /  4C     | 256      | 18,469,415   | 346.52ms  |
|  4P / 16C     | 256      | 73,671,750   | 86.87ms   |
|  8P /  2C     | 1024     | 21,109,670   | 151.59ms  |
|  2P /  8C     | 1024     | 101,832,453  | 31.42ms   |

## Observations

- **Single-threaded peak: ~95M ops/sec** at capacity 1024. No contention overhead; the CAS always succeeds on the first attempt.
- **Larger capacities help under contention.** At 16P/16C, capacity 1024 achieves 23M ops/sec vs 15M at capacity 64 — a ~53% improvement. More slots reduce the probability that producers and consumers CAS-contend on the same slot.
- **Throughput is relatively stable from 2 to 16 thread-pairs** (15-27M ops/sec), showing the lock-free design scales without collapse.
- **Asymmetric few-producer workloads are fastest** (2P/8C hits 101M ops/sec). With only 2 producers, tail contention is minimal and 8 consumers can drain slots as fast as they're written.
- **Many-producer / few-consumer is the bottleneck case** (8P/2C: ~21M ops/sec). Producers frequently find the queue full and must spin, and 2 consumers become the throughput ceiling.
