/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#pragma once

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Forward declarations for Arrow C Data Interface */
struct ArrowSchema;
struct ArrowArray;

/* Opaque handles */
typedef struct VortexFileReader VortexFileReader;
typedef struct VortexScanIterator VortexScanIterator;
typedef struct VortexFileWriter VortexFileWriter;

/* ---------- Reader API ---------- */

/**
 * Open a Vortex file from a memory buffer.
 * @param data Pointer to file contents
 * @param len Length of file contents in bytes
 * @param err Output: 0 on success, non-zero on error
 * @return Opaque reader handle, or NULL on error
 */
VortexFileReader* vortex_reader_open(
    const uint8_t* data,
    uint64_t len,
    int* err);

/**
 * Free a reader handle.
 */
void vortex_reader_free(VortexFileReader* reader);

/**
 * Get total number of rows in the file.
 */
uint64_t vortex_reader_num_rows(const VortexFileReader* reader);

/**
 * Export the file schema as an Arrow schema.
 * The caller owns the ArrowSchema and must call its release callback.
 * @return 0 on success, non-zero on error
 */
int vortex_reader_schema(
    const VortexFileReader* reader,
    struct ArrowSchema* out);

/**
 * Check if the entire file can be pruned (skipped) based on footer statistics
 * and the given filter.
 * @param filter_buf Serialized filter buffer (binary protocol)
 * @param filter_len Length of filter buffer
 * @param err Output error code
 * @return 1 if file can be pruned (no rows match), 0 otherwise
 */
int vortex_reader_can_prune(
    const VortexFileReader* reader,
    const uint8_t* filter_buf,
    uint32_t filter_len,
    int* err);

/**
 * Create a scan iterator with projection and filter pushdown.
 * Vortex internally applies all 4 filter levels:
 *   file stats -> zone pruning -> row-level filtering -> encoding-aware comparison
 *
 * @param reader File reader handle
 * @param col_indices Array of column indices for projection (NULL = all columns)
 * @param num_cols Number of column indices
 * @param filter_buf Serialized filter buffer (NULL = no filter)
 * @param filter_len Length of filter buffer
 * @param row_range_start Start of row range (0 = beginning)
 * @param row_range_end End of row range (0 = end of file)
 * @param err Output error code
 * @return Scan iterator handle, or NULL on error
 */
VortexScanIterator* vortex_reader_scan(
    VortexFileReader* reader,
    const int32_t* col_indices,
    uint32_t num_cols,
    const uint8_t* filter_buf,
    uint32_t filter_len,
    uint64_t row_range_start,
    uint64_t row_range_end,
    int* err);

/**
 * Free a scan iterator handle.
 */
void vortex_scan_iterator_free(VortexScanIterator* iter);

/**
 * Fetch the next batch of rows as Arrow arrays (zero-copy via Arrow C Data
 * Interface).
 * @param iter Scan iterator
 * @param max_rows Maximum number of rows to return
 * @param out_array Output Arrow array (caller must release)
 * @param out_schema Output Arrow schema (caller must release)
 * @param err Output error code
 * @return Number of rows in batch, 0 = end of scan
 */
uint64_t vortex_scan_iterator_next(
    VortexScanIterator* iter,
    uint64_t max_rows,
    struct ArrowArray* out_array,
    struct ArrowSchema* out_schema,
    int* err);

/* ---------- Writer API ---------- */

/**
 * Create a writer targeting a file path.
 * @param path Output file path (UTF-8)
 * @param schema Arrow schema describing the output columns
 * @param err Output error code
 * @return Writer handle, or NULL on error
 */
VortexFileWriter* vortex_writer_create(
    const char* path,
    const struct ArrowSchema* schema,
    int* err);

/**
 * Write a batch of data (Arrow C Data Interface).
 * The ArrowArray is consumed (release set to null after call).
 * @return 0 on success, non-zero on error
 */
int vortex_writer_write(
    VortexFileWriter* writer,
    struct ArrowArray* array,
    struct ArrowSchema* schema,
    int* err);

/**
 * Hint to flush buffered data. Vortex manages its own segment boundaries,
 * so this is advisory.
 * @return 0 on success, non-zero on error
 */
int vortex_writer_flush(VortexFileWriter* writer, int* err);

/**
 * Finalize the file: write footer, statistics, and close.
 * @return Total bytes written, or 0 on error
 */
uint64_t vortex_writer_close(VortexFileWriter* writer, int* err);

/**
 * Abort writing: discard buffered data, clean up resources.
 */
void vortex_writer_abort(VortexFileWriter* writer);

/**
 * Free a writer handle.
 */
void vortex_writer_free(VortexFileWriter* writer);

/**
 * Get the number of bytes written so far.
 */
uint64_t vortex_writer_bytes_written(const VortexFileWriter* writer);

/* ---------- Error handling ---------- */

/**
 * Get the last error message. Returns NULL if no error.
 * The returned string is valid until the next FFI call on the same thread.
 */
const char* vortex_last_error(void);

#ifdef __cplusplus
} /* extern "C" */
#endif
