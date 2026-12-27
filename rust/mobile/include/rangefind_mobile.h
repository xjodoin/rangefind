#ifndef RANGEFIND_MOBILE_H
#define RANGEFIND_MOBILE_H
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif

#define RFM_ABI_VERSION 2u

// Owned UTF-8 JSON byte buffer returned by rfm_request_bytes.
// Free exactly once with rfm_free_bytes.
typedef struct RfmBytes {
    uint8_t *ptr;
    size_t len;
    size_t cap;
} RfmBytes;

uint32_t rfm_version(void);
// Returns zero on failure. A handle is safe to use from different threads.
uint64_t rfm_new(void);
// Returns a nonzero monotonically increasing request ID for rfm_cancel.
uint64_t rfm_next_request_id(void);
// Primary ABI v2 entry point. Pass length-prefixed UTF-8 JSON bytes (no
// strlen, no NUL requirement). Pass request_id = 0 when cancellation is not
// needed, or a fresh ID from rfm_next_request_id(). Free the returned buffer
// exactly once with rfm_free_bytes.
RfmBytes rfm_request_bytes(uint64_t handle, const uint8_t *input, size_t input_len, uint64_t request_id);
void rfm_free_bytes(RfmBytes buf);
// Best-effort cancellation of an in-flight request. Safe from any thread.
void rfm_cancel(uint64_t handle, uint64_t request_id);
// Convenience wrapper for NUL-terminated UTF-8 JSON requests. Free the
// returned UTF-8 JSON response exactly once with rfm_free.
char *rfm_request(uint64_t handle, const char *json);
void rfm_free(char *result);
// Invalidates the handle. Already queued or running requests may still finish.
void rfm_close(uint64_t handle);
#ifdef __cplusplus
}
#endif
#endif
