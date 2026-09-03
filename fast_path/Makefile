CC ?= cc
CXX ?= c++
CFLAGS ?= -O3 -DNDEBUG -fPIC -std=c11 -Wall -Wextra -Wpedantic -Wconversion
LDFLAGS ?= -shared -Wl,-z,defs

.PHONY: all clean test

all: libhl_node_block_mirror.so

libhl_node_block_mirror.so: hl_node_block_mirror.c block_ring_protocol.h
	$(CC) $(CFLAGS) $(LDFLAGS) -o $@ hl_node_block_mirror.c -ldl -pthread

hook_smoke_test: hook_smoke_test.c block_ring_protocol.h
	$(CC) -O2 -std=c11 -Wall -Wextra -Wpedantic -o $@ hook_smoke_test.c

hook_cpp_smoke_test: hook_cpp_smoke_test.cpp block_ring_protocol.h
	$(CXX) -O2 -std=c++20 -Wall -Wextra -Wpedantic -o $@ hook_cpp_smoke_test.cpp

test: all hook_smoke_test hook_cpp_smoke_test
	set -e; \
	test_ring=$$(mktemp /tmp/hl-block-ring-hook.XXXXXX); \
	rm -f "$$test_ring"; \
	HL_BLOCK_RING_PATH="$$test_ring" \
	HL_BLOCK_RING_CAPACITY_BYTES=1048576 \
	LD_PRELOAD="$$PWD/libhl_node_block_mirror.so" \
	./hook_smoke_test; \
	rm -f "$$test_ring"; \
	HL_BLOCK_RING_PATH="$$test_ring" \
	HL_BLOCK_RING_CAPACITY_BYTES=1048576 \
	LD_PRELOAD="$$PWD/libhl_node_block_mirror.so" \
	./hook_cpp_smoke_test; \
	rm -f "$$test_ring"

clean:
	rm -f libhl_node_block_mirror.so hook_smoke_test hook_cpp_smoke_test
