# Benchmark environment

- commit: c021c4b
- started: 2027-01-01T14:14:32Z
- CPU: 13th Gen Intel(R) Core(TM) i5-13420H, 8 cores, 12 threads
- RAM: 15.7 GB; WSL2 VM: 7.6Gi
- disk: NVMe WD PC SN5000S SDEQNSJ-512G-1002, SSD, NVMe
- OS: Microsoft Windows 11 Home Single Language 10.0.26300
- WSL: 2.7.10.0, Ubuntu 26.04 LTS, kernel 6.18.33.2-microsoft-standard-WSL2
- Go: go1.27.5 linux/amd64
- data directory: /home/mahesh/raftkv-bench/data (ext4)
- fsync: on (the WAL always fsyncs; raftkv has no option to turn it off). --group-sync only sets how many writes share one fsync.
- power plan: Balanced
- power mode at start: Best performance, on AC
- all nodes and the load generator share this one machine; the network is loopback
- finished: 2027-01-01T15:19:13Z
- AC power: 255 of 255 samples (one per 15 s) on AC, 0 unknown
- lowest Windows free memory seen: 2513 MB (0 failed queries)
