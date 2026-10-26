3. Performance-Portable Distributed Data Management and Processing Framework For
Time-Domain Surveys
• Core Objective: Create a unified, performance-portable software framework (e.g., using SYCL, Kokkos, or Alpaka) that handles both distributed metadata indexing and parallel difference-imaging algorithms across heterogeneous HPC centers, ensuring code runs efficiently on diverse architectures without rewrite.
• JPDC & SI Alignment:
• SI Topics: Data management and storage solutions, performance portability of key astronomical software, parallel algorithms for transient detection.
• JPDC Scope: Performance portability, distributed storage solutions, scalable parallel algorithms.
• Key Technical Challenges: Abstracting hardware-specific optimizations (e.g., GPU shared memory vs. CPU vectorization) while maintaining high throughput for metadata indexing and image subtraction at scale.
• Target Case Study: Vera C. Rubin Observatory (LSST) or