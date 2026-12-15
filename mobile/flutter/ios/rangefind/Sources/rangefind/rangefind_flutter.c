#include "include/rangefind_flutter.h"

extern uint32_t rfm_version(void);

uint32_t rangefind_flutter_abi(void) {
    return rfm_version();
}
