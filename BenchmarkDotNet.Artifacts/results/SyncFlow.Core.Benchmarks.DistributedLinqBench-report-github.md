```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26200.7840/25H2/2025Update/HudsonValley2)
13th Gen Intel Core i5-13500H 2.60GHz, 1 CPU, 16 logical and 12 physical cores
.NET SDK 9.0.304
  [Host]     : .NET 9.0.8 (9.0.8, 9.0.825.36511), X64 RyuJIT x86-64-v3
  DefaultJob : .NET 9.0.8 (9.0.8, 9.0.825.36511), X64 RyuJIT x86-64-v3


```
| Method                | NodeCount | RowsPerNode | Mean     | Error   | StdDev  | Gen0       | Allocated |
|---------------------- |---------- |------------ |---------:|--------:|--------:|-----------:|----------:|
| **FilterByProject_Count** | **4**         | **50000**       | **125.3 ms** | **2.50 ms** | **6.22 ms** | **18000.0000** | **164.81 MB** |
| RangeFilter_Count     | 4         | 50000       | 119.0 ms | 2.38 ms | 3.56 ms | 17000.0000 |  152.6 MB |
| **FilterByProject_Count** | **8**         | **50000**       | **233.2 ms** | **4.60 ms** | **9.40 ms** | **36000.0000** |  **329.6 MB** |
| RangeFilter_Count     | 8         | 50000       | 218.7 ms | 4.37 ms | 9.85 ms | 34000.0000 | 305.19 MB |
