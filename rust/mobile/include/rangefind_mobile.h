#ifndef RANGEFIND_MOBILE_H
#define RANGEFIND_MOBILE_H
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
uint32_t rfm_version(void);
// Returns zero on failure. A handle is safe to use from different threads.
uint64_t rfm_new(void);
// Blocking. Pass a NUL-terminated UTF-8 JSON request. Free the returned
// UTF-8 JSON response exactly once with rfm_free.
char *rfm_request(uint64_t handle, const char *json);
void rfm_free(char *result);
// Invalidates the handle. An already running request may still finish.
void rfm_close(uint64_t handle);
#ifdef __cplusplus
}
#endif
#endif
