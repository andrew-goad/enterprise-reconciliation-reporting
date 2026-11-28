# SAS test data

The five-observation sample and its reference CSV are unmodified copies from
[pyreadstat v1.3.2, test_data/basic](https://github.com/Roche/pyreadstat/tree/v1.3.2/test_data/basic).
The upstream package license, including its notices, is included as [LICENSE.txt](LICENSE.txt).
The original reference filename was sample.csv.

| File | SHA-256 |
|---|---|
| sample.sas7bdat | 007425379a0504f5c54a7c0bb8f9776670a2456d3692f37907d38e080ac4b07b |
| sample.xpt | 2e7791b96e35234d1f7016b4f4b22ddc93b4c27b7cad6ae23cfc8dab692c79ab |
| reference.csv | 33583f3cf4bbdf5749c170fe7b01c26b45dc68368018376df98c15937dbebf72 |

The local two-row padded_key.xpt fixture contains numeric IDs 7 and 8 stored with a SAS Z5. display format. The code rejects these as keys until the operator supplies their intended character representation. The six-row example/baseline.xpt was generated from the kit's synthetic decision example. Both were written with pyreadstat 1.3.2 in version 8 transport format.
