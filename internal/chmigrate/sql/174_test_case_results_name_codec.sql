-- ZSTD for the two name columns of test_case_results, the largest ClickHouse table (CHAOS-10729).
--
--   test_case_results.case_name   String            CODEC(ZSTD(3))
--   test_case_results.class_name  Nullable(String)  CODEC(ZSTD(3))
--
-- A test name repeats across every run of its suite, and ZSTD keeps more of that repetition than the default LZ4.
-- Only the codec changes: no type, default, key or stored value. A MODIFY COLUMN that names a codec and no type changes
-- the table metadata only: no mutation is queued. A part written after it uses ZSTD; an older part is recompressed when
-- a background merge rewrites it. Every reader reads the same values. Every statement can run again.
ALTER TABLE test_case_results MODIFY COLUMN case_name CODEC(ZSTD(3));
ALTER TABLE test_case_results MODIFY COLUMN class_name CODEC(ZSTD(3));
