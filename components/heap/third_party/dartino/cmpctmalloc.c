// Copyright (c) 2016, the Dartino project authors. Please see the AUTHORS file
// for details. All rights reserved. Use of this source code is governed by a
// BSD-style license that can be found in the LICENSE.md file.
//
// Copyright (C) 2019 Toitware ApS. All rights reserved.

#include "cmpctmalloc.h"

#include <assert.h>
#include <inttypes.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#if defined(TEST_CMPCTMALLOC) || defined (CMPCTMALLOC_ON_LINUX)

// Define these here for test purposes so we don't have to include
// a lot of junk to run the cmpctmalloc tests.
#define MALLOC_OPTION_DISABLE_FREE 0
#define MALLOC_OPTION_THREAD_TAG 1

#include <limits.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <pthread.h>

#define LTRACEF(...)
#define LTRACE_ENTRY
#define DEBUG_ASSERT assert
#define ASSERT(x) do { if (!(x)) { fprintf(stderr, "Failed assert at %s:%d\n", __FILE__, __LINE__); abort(); } } while(0)
#define USE(x) ((void)(x))
#define STATIC_ASSERT(condition)
#define dprintf(...) fprintf(__VA_ARGS__)
#define INFO stderr
#define IRAM_ATTR

#ifdef CMPCTMALLOC_ON_LINUX
#define MULTI_HEAP_LOCK(x) while(!__sync_bool_compare_and_swap(&(x), NULL, (void *)(&(x))))
#define MULTI_HEAP_UNLOCK(x) __sync_bool_compare_and_swap(&(x), (void *)(&(x)), NULL)
#else
#define MULTI_HEAP_LOCK(x)
#define MULTI_HEAP_UNLOCK(x)
#endif

// For testing we just use a static variable for the current tag.
#define GET_THREAD_LOCAL_TAG pthread_getspecific(tls_key)
static pthread_key_t tls_key;

typedef struct multi_heap_info cmpct_heap_t;

#else  // TEST_CMPCTMALLOC

#include "freertos/FreeRTOS.h"
#include "freertos/task.h"

#include "../../multi_heap_platform.h"

typedef struct multi_heap_info cmpct_heap_t;

void *multi_heap_malloc(cmpct_heap_t *heap, size_t size)
    __attribute__((alias("cmpct_malloc_impl")));

void multi_heap_free(cmpct_heap_t *heap, void *p)
    __attribute__((alias("cmpct_free_impl")));

void *multi_heap_realloc(cmpct_heap_t *heap, void *p, size_t size)
    __attribute__((alias("cmpct_realloc_impl")));

void *multi_heap_aligned_alloc(cmpct_heap_t *heap, size_t size, size_t alignment)
    __attribute__((alias("cmpct_aligned_alloc_impl")));

void multi_heap_aligned_free(cmpct_heap_t *heap, void *p)
    __attribute__((alias("cmpct_free_impl")));

size_t multi_heap_get_allocated_size(cmpct_heap_t *heap, void *p)
    __attribute__((alias("cmpct_get_allocated_size_impl")));

cmpct_heap_t *multi_heap_register(void *start, size_t size)
    __attribute__((alias("cmpct_register_impl")));

void multi_heap_get_info(cmpct_heap_t *heap, multi_heap_info_t *info)
    __attribute__((alias("cmpct_get_info_impl")));

size_t multi_heap_free_size(cmpct_heap_t *heap)
    __attribute__((alias("cmpct_free_size_impl")));

size_t multi_heap_minimum_free_size(cmpct_heap_t *heap)
    __attribute__((alias("cmpct_minimum_free_size_impl")));

void multi_heap_iterate_tagged_memory_areas(cmpct_heap_t *heap, void *user_data, void *tag, tagged_memory_callback_t callback, uint32_t flags)
    __attribute__((alias("cmpct_iterate_tagged_memory_areas")));

void multi_heap_set_option(cmpct_heap_t *heap, int option, void *value)
    __attribute__((alias("cmpct_set_option")));

void *multi_heap_get_option(int option)
    __attribute__((alias("cmpct_get_option")));

void multi_heap_set_lock(cmpct_heap_t *heap, void *lock)
    __attribute__((alias("cmpct_set_lock_impl")));

void multi_heap_internal_lock(cmpct_heap_t *heap)
    __attribute__((alias("cmpct_internal_lock_impl")));

void multi_heap_internal_unlock(cmpct_heap_t *heap)
    __attribute__((alias("cmpct_internal_unlock_impl")));

size_t multi_heap_get_full_block_size(cmpct_heap_t *heap, void *p)
    __attribute__((alias("cmpct_get_allocated_size_impl")));

void multi_heap_dump(cmpct_heap_t *heap)
    __attribute__((alias("cmpct_dump")));

bool multi_heap_check(cmpct_heap_t *heap, bool print_errors)
    __attribute__((alias("cmpct_check_impl")));

size_t multi_heap_reset_minimum_free_bytes(cmpct_heap_t *heap)
    __attribute__((alias("cmpct_reset_minimum_free_bytes_impl")));

void multi_heap_restore_minimum_free_bytes(cmpct_heap_t *heap, const size_t new_minimum_free_bytes_value)
    __attribute__((alias("cmpct_restore_minimum_free_bytes_impl")));

void multi_heap_walk(cmpct_heap_t *heap, multi_heap_walker_cb_t walker_func, void *user_data)
    __attribute__((alias("cmpct_walk_impl")));

void *multi_heap_find_containing_block(cmpct_heap_t *heap, void *ptr)
    __attribute__((alias("cmpct_find_containing_block_impl")));

typedef uintptr_t addr_t;
typedef uintptr_t vaddr_t;

#define LTRACEF(...)
#define LTRACE_ENTRY
#define DEBUG_ASSERT assert
#define ASSERT(x) do {} while(false)
#define USE(x) ((void)(x))
#define STATIC_ASSERT(condition)
#define dprintf(...) fprintf(__VA_ARGS__)
#define INFO stdout

static int first_allocations = true;

#ifdef __XTENSA__
IRAM_ATTR inline static bool in_interrupt_service_routine()
{
    int ps_register;
    __asm__ __volatile__("rsr.ps %0" : "=a"(ps_register));
    const int interrupt_priority_mask = 0xf;
    // During an interrupt the interrupt level is raised so that interrupts
    // below a certain level are masked.  We have seen an interrupt level of 3
    // (interrupt levels 0-3 are masked) while running normal code, so we now
    // require a higher level to indicate that we are calling malloc from an
    // interrupt, which is deprecated but may still happen.  We haven't seen it
    // recently.
    bool result = (ps_register & interrupt_priority_mask) > 3;
    return result;
}

// First allocation is too early in the boot process to get a thread local data, so we skip that.
#define GET_THREAD_LOCAL_TAG ((in_interrupt_service_routine() || first_allocations) ? NULL : pvTaskGetThreadLocalStoragePointer(NULL, MULTI_HEAP_THREAD_TAG_INDEX))
#elif defined(ESP_PLATFORM)
// Malloc from interrupts is deprecated, but keep the allocator robust if an
// IDF component still does it. RISC-V ports provide the same ISR-context
// query as Xtensa, so normal task allocations can retain their owner tag.
#define GET_THREAD_LOCAL_TAG ((xPortInIsrContext() || first_allocations) ? NULL : pvTaskGetThreadLocalStoragePointer(NULL, MULTI_HEAP_THREAD_TAG_INDEX))
#else
#define GET_THREAD_LOCAL_TAG (pvTaskGetThreadLocalStoragePointer(NULL, MULTI_HEAP_THREAD_TAG_INDEX))
#endif

#endif  // TEST_CMPCTMALLOC

#define ROUND_UP(x, alignment) (((x) + (alignment) - 1) & ~((alignment) - 1))
#define ROUND_DOWN(x, alignment) ((x) & ~((alignment) - 1))
#define IS_ALIGNED(x, alignment) (((x) & ((alignment) - 1)) == 0)
#ifdef MIN
#undef MIN
#endif
#ifdef MAX
#undef MAX
#endif
#define MIN(x, y) ((x) < (y) ? (x) : (y))
#define MAX(x, y) ((x) > (y) ? (x) : (y))
// Provoke crash.  Often because of a double free.
#define FATAL(reason) do { *(char *)(0xdeadf1ee) = 0; abort(); } while (0)
#define INLINE __attribute__((always_inline)) inline

// This is a two layer allocator.  Allocations that are a multiple of 4k in
// size or > 16336 bytes are allocated from a block allocator that gives out 4k
// aligned blocks.  Those less than 16336 bytes are allocated from cmpctmalloc.
// All allocations requesting a size divisible by 4k are fulfilled with
// addresses that are 4k aligned.

// Malloc implementation tuned for space.
//
// Allocation strategy takes place with a global mutex.  Freelist entries are
// kept in linked lists with 8 different sizes per binary order of magnitude
// and the header size is two words with eager coalescing on free.

void *cmpct_alloc(cmpct_heap_t *heap, size_t size);
void cmpct_free(cmpct_heap_t *heap, void *payload);
size_t cmpct_free_size_impl(cmpct_heap_t *heap);
size_t cmpct_get_allocated_size_impl(cmpct_heap_t *heap, void *p);
void cmpct_set_option(cmpct_heap_t *heap, int option, void *value);
void *cmpct_get_option(int option);
static void *page_alloc(cmpct_heap_t *heap, intptr_t pages, uintptr_t alignment, void *tag, bool for_malloc);
static void page_free(cmpct_heap_t *heap, void *address, int pages_unused, bool for_malloc);
struct header_struct;
struct free_struct;
static inline struct header_struct *right_header(struct header_struct *header);
static inline struct header_struct *left_header(struct header_struct *header);
static size_t page_number(cmpct_heap_t *heap, void *p);
static void *allocation_tail(cmpct_heap_t *heap, struct free_struct *head, size_t size, size_t rounded_up, int bucket);

#ifdef DEBUG
#define CMPCT_DEBUG
#endif

#define ALLOC_FILL 0x99
#define FREE_FILL 0x77
#define PADDING_FILL 0x55

#define PAGE_SIZE_SHIFT 12
#define PAGE_SIZE (1 << PAGE_SIZE_SHIFT)
#define IS_PAGE_ALIGNED(x) (((uintptr_t)(x) & (PAGE_SIZE - 1)) == 0)
#define PAGES_FOR_BYTES(x) (((x) + PAGE_SIZE - 1) >> PAGE_SIZE_SHIFT)

// Individual allocations above 16kbytes must be fetched directly from the
// block allocator.
#define HEAP_ALLOC_VIRTUAL_BITS 14
// The biggest allocation on a page is limited by size of the biggest bucket.
// With 8 buckets per order of magnitude the biggest bucket is bucket 7 (binary
// 111) and so follows the pattern 1 111 0*.  Bucket sizes don't include the
// header.
#define SMALL_ALLOCATION_LIMIT ((0xf << (HEAP_ALLOC_VIRTUAL_BITS - 4)))
#define ROUNDED_SMALL_ALLOCATION_LIMIT (1 << HEAP_ALLOC_VIRTUAL_BITS)

// Buckets for allocations.  The smallest 15 buckets are 8, 16, 24, etc. up to
// 120 bytes.  After that we round up to the nearest size that can be written
// /^0*1...0*$/, giving 8 buckets per order of binary magnitude.  The freelist
// entries in a given bucket have at least the given size, plus the header
// size.  On 64 bit, the 8 byte bucket is useless, since the freelist header
// is 16 bytes larger than the header, but we have it for simplicity.
#define NUMBER_OF_BUCKETS (1 + 15 + (HEAP_ALLOC_VIRTUAL_BITS - 7) * 8)

// Everything that happens on the heap is 8-byte aligned.
#define NATURAL_ALIGNMENT 8

// All individual memory areas on the heap start with this.
typedef struct header_struct {
    // This is divided up into two 16 bit fields, size and left_size.  We don't use actual
    // 16 bit fields because they don't work in IRAM, which is 32 bit only.
    // left_size: Used to find the previous memory area in address order.
    // size: For the next memory area.  Both size fields include the header.
    size_t size_;
    void *tag;  // Used for the pointer set by the user with heap_caps_set_option.
} header_t;

// Prevents some optimizations by doing a null operation on a register variable
// that the compiler cannot see.  This is used to prevent the compiler
// converting 32 bit load instructions into 16 bit load instructions that do
// not work on IRAM on the ESP32.
#define OBFUSCATE(variable)    \
  __asm__ (""                  \
          :"=r"(variable)      \
          :"0"(variable)       \
          :                    \
  )                            \

static INLINE size_t get_left_size(header_t *header)
{
    size_t field = header->size_;
    OBFUSCATE(field);
    return field & 0xffff;
}

static INLINE void set_left_size(header_t *header, size_t size)
{
    size_t field = header->size_ & ~0xffff;
    OBFUSCATE(field);
    size_t result = field | size;
    OBFUSCATE(result);
    header->size_ = result;
}

static INLINE size_t get_size(header_t *header)
{
    size_t field = header->size_;
    OBFUSCATE(field);
    return field >> 16;
}

static INLINE void set_size(header_t *header, size_t size)
{
    ASSERT(size <= 0xffff);
    ASSERT((size & 1) == 0);
    size_t field = header->size_;
    OBFUSCATE(field);
    size_t result = (field & 0xffff) | (size << 16);
    OBFUSCATE(result);
    header->size_ = result;
}

typedef struct free_struct {
    header_t header;
    struct free_struct *next;  // Double linked list of free areas in the same bucket.
    struct free_struct *prev;
} free_t;

typedef enum {
    PAGE_FREE = 0,
    PAGE_IN_USE = 1,              // Page is first in an allocation.
    PAGE_IN_USE_FOR_MALLOCS = 2,  // Page is first in a malloc arena, used for smaller allocations.
    PAGE_CONTINUED = 3            // Page is subsequent in an allocation.
} page_use_t;

// For page allocator, not originally part of cmpctmalloc.  These fields are 32 bit
// so that they work in IRAM on ESP32.
typedef struct Page {
    uint32_t status;
    void *tag;           // Used for the pointer set by the user with heap_caps_set_option.
} Page;

// Allocation arenas are linked together with this header.
typedef struct arena_struct {
    struct arena_struct *previous;
    struct arena_struct *next;
} arena_t;

struct multi_heap_info {
    size_t size;
    size_t remaining;
    size_t free_blocks;
    size_t allocated_blocks;
    // Includes the array of struct Pages after this struct and some rounding.
    void *end_of_heap_structure;
    void *lock;
    void *ignore_free;  // Actually a bool, but use void* so that it works in IRAM.
    free_t *free_lists[NUMBER_OF_BUCKETS];
    // We have some 32 bit words that tell us whether there is an entry in the
    // freelist.
#define BUCKET_WORDS (((NUMBER_OF_BUCKETS) + 31) >> 5)
    uint32_t free_list_bits[BUCKET_WORDS];

    // Doubly linked list for allocation arenas.
    arena_t arenas;

    // For page allocator, not originally part of cmpctmalloc.
    int32_t number_of_pages;
    char *page_base;
    void *highest_address;
    // Actually has (number_of_pages + 1) elements.
    Page pages[1];
};

static ssize_t heap_grow(cmpct_heap_t *heap, free_t **bucket, int pages);

IRAM_ATTR static void lock(cmpct_heap_t *heap)
{
    MULTI_HEAP_LOCK(heap->lock);
}

IRAM_ATTR static void unlock(cmpct_heap_t *heap)
{
    MULTI_HEAP_UNLOCK(heap->lock);
}

static void dump_free(header_t *header)
{
    dprintf(INFO, "\t\tbase %p, end %p, len 0x%zx\n", header, right_header(header), get_size(header));
}

void cmpct_dump(cmpct_heap_t *heap)
{
    lock(heap);
    dprintf(INFO, "Heap dump (using cmpctmalloc):\n");
    dprintf(INFO, "\tsize %lu, remaining %lu, allocated_blocks %lu, free_blocks %lu\n",
            (unsigned long)heap->size,
            (unsigned long)heap->remaining,
            (unsigned long)heap->allocated_blocks,
            (unsigned long)heap->free_blocks);

    dprintf(INFO, "\tfree list:\n");
    for (int i = 0; i < NUMBER_OF_BUCKETS; i++) {
        bool header_printed = false;
        free_t *free_area = heap->free_lists[i];
        for (; free_area != NULL; free_area = free_area->next) {
            ASSERT(free_area != free_area->next);
            if (!header_printed) {
                dprintf(INFO, "\tbucket %d\n", i);
                header_printed = true;
            }
            dump_free(&free_area->header);
        }
    }
    unlock(heap);
}

// Operates in sizes that don't include the allocation header.
IRAM_ATTR static int size_to_index_helper(
    size_t size, size_t *rounded_up_out, int adjust, int increment)
{
    // First buckets are simply 8-spaced up to 128.
    if (size <= 128) {
        if (sizeof(size_t) == 8u && size <= sizeof(free_t) - sizeof(header_t)) {
            *rounded_up_out = sizeof(free_t) - sizeof(header_t);
        } else {
            *rounded_up_out = size;
        }
        // No allocation is smaller than 8 bytes, so the first bucket is for 8
        // byte spaces (not including the header).  For 64 bit, the free list
        // struct is 16 bytes larger than the header, so no allocation can be
        // smaller than that (otherwise how to free it), but we have empty 8
        // and 16 byte buckets for simplicity.
        return (size >> 3) - 1;
    }

    // We are going to go up to the next size to round up, but if we hit a
    // bucket size exactly we don't want to go up. By subtracting 8 here, we
    // will do the right thing (the carry propagates up for the round numbers
    // we are interested in).
    size += adjust;
    // After 128 the buckets are logarithmically spaced, every 16 up to 256,
    // every 32 up to 512 etc.  This can be thought of as rows of 8 buckets.
    // We use the compiler intrinsic count-leading-zeros to find the bucket.
    // Eg. 128-255 has 24 leading zeros and we want row to be 4.
    unsigned row = sizeof(size_t) * 8 - (4 + __builtin_clzl(size));
    // For row 4 we want to shift down 4 bits.
    unsigned column = (size >> row) & 7;
    int row_column = (row << 3) | column;
    row_column += increment;
    size = (8 + (row_column & 7)) << (row_column >> 3);
    *rounded_up_out = size;
    // We start with 15 buckets, 8, 16, 24, 32, 40, 48, 56, 64, 72, 80, 88, 96,
    // 104, 112, 120.  Then we have row 4, sizes 128 and up, with the
    // row-column 8 and up.
    unsigned answer = row_column + 15 - 32;
    if (answer >= NUMBER_OF_BUCKETS) FATAL("Invalid size");
    return answer;
}

// Round up size to next bucket when allocating.
IRAM_ATTR static int size_to_index_allocating(size_t size, size_t *rounded_up_out)
{
    size_t rounded = ROUND_UP(size, NATURAL_ALIGNMENT);
    return size_to_index_helper(rounded, rounded_up_out, -8, 1);
}

// Round down size to next bucket when freeing.
IRAM_ATTR static int size_to_index_freeing(size_t size)
{
    size_t unused;
    return size_to_index_helper(size, &unused, 0, 0);
}

IRAM_ATTR inline static size_t tag_as_free(size_t left_size)
{
    return left_size | 1;
}

IRAM_ATTR inline static bool is_tagged_as_free(header_t *header)
{
    return (get_left_size(header) & 1) != 0;
}

IRAM_ATTR inline static size_t untag(size_t left_size)
{
    return left_size & ~1;
}

IRAM_ATTR inline static header_t *right_header(header_t *header)
{
    return (header_t *)((char *)header + get_size(header));
}

IRAM_ATTR inline static header_t *left_header(header_t *header)
{
    return (header_t *)((char *)header - (get_left_size(header) & ~1));
}

IRAM_ATTR inline static void set_free_list_bit(cmpct_heap_t *heap, int index)
{
    heap->free_list_bits[index >> 5] |= (1u << (31 - (index & 0x1f)));
}

IRAM_ATTR inline static void clear_free_list_bit(cmpct_heap_t *heap, int index)
{
    heap->free_list_bits[index >> 5] &= ~(1u << (31 - (index & 0x1f)));
}

IRAM_ATTR static int find_nonempty_bucket(cmpct_heap_t *heap, int index)
{
    uint32_t mask = (1u << (31 - (index & 0x1f))) - 1;
    mask = mask * 2 + 1;
    mask &= heap->free_list_bits[index >> 5];
    if (mask != 0) return (index & ~0x1f) + __builtin_clz(mask);
    for (index = ROUND_UP(index + 1, 32); index <= NUMBER_OF_BUCKETS; index += 32) {
        mask = heap->free_list_bits[index >> 5];
        if (mask != 0u) return index + __builtin_clz(mask);
    }
    return -1;
}

IRAM_ATTR static bool is_start_of_page_allocation(header_t *header)
{
    return get_left_size(header) == 0;
}

IRAM_ATTR static void create_free_area(cmpct_heap_t *heap, void *address, size_t left_size, size_t size, free_t **bucket)
{
    free_t *free_area = (free_t *)address;
    set_size(&free_area->header, size);
    set_left_size(&free_area->header, tag_as_free(left_size));
    if (bucket == NULL) {
        int index = size_to_index_freeing(size - sizeof(header_t));
        ASSERT(index >= 0);
        set_free_list_bit(heap, index);
        bucket = &heap->free_lists[index];
    }
    free_t *old_head = *bucket;
    if (old_head != NULL) old_head->prev = free_area;
    free_area->next = old_head;
    free_area->prev = NULL;
    *bucket = free_area;
    heap->free_blocks++;
    heap->remaining += size;
#ifdef CMPCT_DEBUG
    memset(free_area + 1, FREE_FILL, size - sizeof(free_t));
#endif
}

IRAM_ATTR static bool is_end_of_page_allocation(header_t *header)
{
    return get_size(header) == 0;
}

// Called with the lock.
IRAM_ATTR static void free_to_page_allocator(cmpct_heap_t *heap, header_t *header, size_t size)
{
    // Arena structure is immediately before the sentinel header.
    arena_t *arena = (arena_t *)header - 1;
    size += sizeof(*arena);

    // Unlink from doubly linked list.
    arena_t *next = arena->next;
    arena_t *previous = arena->previous;
    next->previous = previous;
    previous->next = next;

    DEBUG_ASSERT(IS_PAGE_ALIGNED(size));
    page_free(heap, arena, size >> PAGE_SIZE_SHIFT, /* for_malloc = */ true);
    // Adjust the heap->size.  Free pages are counted fully, but arenas
    // allocated on pages have the arena pointer and sentinels subtracted.
    heap->size += sizeof(arena_t) + 2 * sizeof(header_t);
}

IRAM_ATTR static void fix_left_size(header_t *right, header_t *new_left)
{
    int tag = get_left_size(right) & 1;
    set_left_size(right, (char *)right - (char *)new_left + tag);
}

IRAM_ATTR static void unlink_free(cmpct_heap_t *heap, free_t *free_area, int bucket)
{
    if (get_size(&free_area->header) >= (1 << HEAP_ALLOC_VIRTUAL_BITS)) FATAL("Invalid free");
    heap->remaining -= get_size(&free_area->header);
    heap->free_blocks--;
    ASSERT(heap->remaining < 4000000000u);
    ASSERT(heap->free_blocks < 4000000000u);
    ASSERT(bucket >= 0 && bucket < NUMBER_OF_BUCKETS);
    free_t *next = free_area->next;
    free_t *prev = free_area->prev;
    if (heap->free_lists[bucket] == free_area) {
        heap->free_lists[bucket] = next;
        if (next == NULL) clear_free_list_bit(heap, bucket);
    }
    if (prev != NULL) prev->next = next;
    if (next != NULL) next->prev = prev;
}

IRAM_ATTR static void unlink_free_unknown_bucket(cmpct_heap_t *heap, free_t *free_area)
{
    return unlink_free(heap, free_area, size_to_index_freeing(get_size(&free_area->header) - sizeof(header_t)));
}

// Called with the lock.
IRAM_ATTR static void free_memory(cmpct_heap_t *heap, header_t *header, size_t left_size, size_t size)
{
    create_free_area(heap, header, left_size, size, NULL);
    header_t *left = left_header(header);
    header_t *right = right_header(header);
    fix_left_size(right, header);
    // The alignment test is both for efficiency and to ensure that non-page
    // aligned areas that we give to the allocator are not returned to the page
    // allocator, which cannot handle them.
    if (IS_PAGE_ALIGNED((uintptr_t)left - sizeof(arena_t)) &&
        IS_PAGE_ALIGNED((uintptr_t)right + sizeof(header_t)) &&
        is_start_of_page_allocation(left) &&
        is_end_of_page_allocation(right)) {
        // A whole number of pages were free and can be returned to the page allocator.
        unlink_free_unknown_bucket(heap, (free_t *)header);
        free_to_page_allocator(heap, left, size + get_size(left) + sizeof(header_t));
    }
}

IRAM_ATTR static void *create_allocation_header(
    header_t *header, size_t size, size_t left_size, void *tag)
{
    set_left_size(header, untag(left_size));
    set_size(header, size);
    header->tag = tag;
    return header + 1;
}

#ifdef TEST_CMPCTMALLOC

IRAM_ATTR void *cmpct_aligned_alloc_impl(cmpct_heap_t *heap, size_t size, size_t alignment);

void cmpct_test_buckets(void)
{
    size_t rounded;
    int bucket; // Check for the 8-spaced buckets up to 128.
    for (unsigned i = 0; i <= 128; i++) {
        // Round up when allocating.
        bucket = size_to_index_allocating(i, &rounded);
        ASSERT(bucket >= 0 && bucket < NUMBER_OF_BUCKETS);
        unsigned expected = (ROUND_UP(i, 8) >> 3) - 1;
        USE(expected);
        USE(bucket);
        ASSERT(bucket == expected);
        ASSERT(IS_ALIGNED(rounded, 8));
        ASSERT(rounded >= i);
        if (i >= sizeof(free_t) - sizeof(header_t)) {
            // Once we get above the size of the free area struct (4 words), we
            // won't round up much for these small size.
            ASSERT(rounded - i < 8);
        }
        // Only rounded sizes are freed.
        if ((i & 7) == 0) {
            // Up to size 128 we have exact buckets for each multiple of 8.
            ASSERT(bucket == (unsigned)size_to_index_freeing(i));
        }
    }
    int bucket_base = 7;
    for (unsigned j = 16; j < 1024; j *= 2, bucket_base += 8) {
        // Note the "<=", which ensures that we test the powers of 2 twice to ensure
        // that both ways of calculating the bucket number match.
        for (unsigned i = j * 8; i <= j * 16; i++) {
            // Round up to j multiple in this range when allocating.
            bucket = size_to_index_allocating(i, &rounded);
            ASSERT(bucket >= 0 && bucket < NUMBER_OF_BUCKETS);
            unsigned expected = bucket_base + ROUND_UP(i, j) / j;
            USE(expected);
            ASSERT(bucket == expected);
            ASSERT(IS_ALIGNED(rounded, j));
            ASSERT(rounded >= i);
            ASSERT(rounded - i < j);
            // Only 8-rounded sizes are freed or chopped off the end of a free area
            // when allocating.
            if ((i & 7) == 0) {
                // When freeing, if we don't hit the size of the bucket precisely,
                // we have to put the free space into a smaller bucket, because
                // the buckets have entries that will always be big enough for
                // the corresponding allocation size (so we don't have to
                // traverse the free chains to find a big enough one).
                if ((i % j) == 0) {
                    ASSERT((int)bucket == size_to_index_freeing(i));
                } else {
                    ASSERT((int)bucket - 1 == size_to_index_freeing(i));
                }
            }
        }
    }
}

static void cmpct_test_get_back_newly_freed_helper(cmpct_heap_t *heap, size_t size)
{
    void *allocated = cmpct_alloc(heap, size);
    if (allocated == NULL) return;
    char *allocated2 = cmpct_alloc(heap, 8);
    char *expected_position = (char *)allocated + size;
    if (allocated2 < expected_position || allocated2 > expected_position + 128) {
        // If the allocated2 allocation is not in the same OS allocation as the
        // first allocation then the test may not work as expected (the memory
        // may be returned to the OS when we free the first allocation, and we
        // might not get it back).
        cmpct_free(heap, allocated);
        cmpct_free(heap, allocated2);
        return;
    }

    cmpct_free(heap, allocated);
    void *allocated3 = cmpct_alloc(heap, size);
    // To avoid churn and fragmentation we would want to get the newly freed
    // memory back again when we allocate the same size shortly after.
    ASSERT(allocated3 == allocated);
    cmpct_free(heap, allocated2);
    cmpct_free(heap, allocated3);
}

static uint64_t test_random_state[2] = {0x12837219, 0x29834};

static uint64_t cmpct_test_random_next()
{
    uint64_t s1 = test_random_state[0];
    const uint64_t s0 = test_random_state[1];
    const uint64_t result = s0 + s1;
    test_random_state[0] = s0;
    s1 ^= s1 << 23;
    test_random_state[1] = s1 ^ s0 ^ (s1 >> 18) ^ (s0 >> 5);
    return result;
}

static void cmpct_test_huge_allocations(cmpct_heap_t *heap)
{
    for (unsigned i = 1; i < PAGE_SIZE * 2; i++) {
        void *p = cmpct_malloc_impl(heap, (size_t)0 - i);
        ASSERT(!p);   // Badmalloc overflow.
        p = cmpct_malloc_impl(heap, (unsigned)0 - i);
        ASSERT(!p);   // Badmalloc overflow.
    }
}

static void cmpct_test_get_info(cmpct_heap_t *heap)
{
    multi_heap_info_t info;
    cmpct_get_info_impl(heap, &info);
    size_t free_bytes_1 = info.total_free_bytes;
    size_t allocated_bytes_1 = info.total_allocated_bytes;

    size_t SIZE = 1024 * 16;

    void *p = cmpct_malloc_impl(heap, SIZE);

    cmpct_get_info_impl(heap, &info);
    size_t free_bytes_2 = info.total_free_bytes;
    size_t allocated_bytes_2 = info.total_allocated_bytes;

    ASSERT(free_bytes_2 + SIZE == free_bytes_1);
    ASSERT(allocated_bytes_2 - SIZE == allocated_bytes_1);
    cmpct_free_impl(heap, p);
}

// The heap_caps functions use the aligned allocation function for all
// allocations. Without a special alignment it must use as much memory as malloc.
static void cmpct_test_natural_alignment(cmpct_heap_t *heap)
{
    size_t remaining = heap->remaining;
    for (size_t size = 1; size < PAGE_SIZE * 2; size++) {
        void *p = cmpct_malloc_impl(heap, size);
        ASSERT(p);
        size_t used_by_malloc = remaining - heap->remaining;
        cmpct_free_impl(heap, p);
        p = cmpct_aligned_alloc_impl(heap, size, 4);
        ASSERT(p);
        ASSERT(remaining - heap->remaining == used_by_malloc);
        cmpct_free_impl(heap, p);
        ASSERT(heap->remaining == remaining);
    }
}

static void cmpct_test_realloc(cmpct_heap_t *heap)
{
    size_t pre_churn_remaining = heap->remaining;
    size_t pre_churn_free_blocks = heap->free_blocks;

    for (unsigned i = 1; i < PAGE_SIZE * 4; i++) {
        uint8_t *p = cmpct_malloc_impl(heap, i);
        ASSERT(p);
        for (int j = 0; j < i; j++) {
            p[j] = j + (j >> 8);
        }
        uint8_t *p2 = cmpct_realloc_impl(heap, p, i + 8);
        for (int j = 0; j < i; j++) {
            ASSERT(p2[j] == ((j + (j >> 8)) & 0xff));
        }
        cmpct_free_impl(heap, p2);
    }
    size_t post_churn_remaining = heap->remaining;
    size_t post_churn_free_blocks = heap->free_blocks;

    ASSERT(pre_churn_remaining == post_churn_remaining);
    ASSERT(pre_churn_free_blocks == post_churn_free_blocks);

    /* For a 1.5 Mbyte heap we need to fill it up a lot before it
       falls back to overlapping reallocations.  This allocation is
       adjusted until there are exactly 8 pages left at the end of
       the page pool.  */
    uint8_t *most_of_the_heap = cmpct_malloc_impl(heap, 1500000 - PAGE_SIZE * (sizeof(void *) == 8 ? 12 : 11));
    ASSERT(most_of_the_heap);

    size_t post_most_remaining = heap->remaining;
    size_t post_most_free_blocks = heap->free_blocks;

    /* The heap is so full we will exercise the in-place page realloc.  */

    /* Test overlapping realloc when there is space after the
       current allocation.  */
    uint8_t *p = cmpct_malloc_impl(heap, PAGE_SIZE * 6);
    ASSERT(p);
    ASSERT(post_most_remaining - 6 * PAGE_SIZE == heap->remaining);
    ASSERT(post_most_free_blocks == heap->free_blocks);

    /* No move when you realloc the same size.  */
    uint8_t *p_again = cmpct_realloc_impl(heap, p, PAGE_SIZE * 6);
    ASSERT(p_again == p);
    ASSERT(post_most_remaining - 6 * PAGE_SIZE == heap->remaining);
    ASSERT(post_most_free_blocks == heap->free_blocks);

    /* No move when you realloc one more page.  */
    uint8_t *p7 = cmpct_realloc_impl(heap, p_again, PAGE_SIZE * 7);
    ASSERT(p7 == p);
    ASSERT(post_most_remaining - 7 * PAGE_SIZE == heap->remaining);
    ASSERT(post_most_free_blocks == heap->free_blocks);

    /* No move when you realloc one more page, but now there are no more pages
       at the end so the number of free blocks is reduced.  */
    uint8_t *p8 = cmpct_realloc_impl(heap, p7, PAGE_SIZE * 8);
    ASSERT(p8 == p);
    ASSERT(post_most_remaining - 8 * PAGE_SIZE == heap->remaining);
    ASSERT(post_most_free_blocks - 1 == heap->free_blocks);

    /* Shrink the allocation a little, creating a free page at the end.  */
    p7 = cmpct_realloc_impl(heap, p8, PAGE_SIZE * 7);
    ASSERT(p7 == p8);
    ASSERT(post_most_remaining - 7 * PAGE_SIZE == heap->remaining);
    ASSERT(post_most_free_blocks == heap->free_blocks);

    /* Free the block allocations near the end.  */
    cmpct_free_impl(heap, p7);
    ASSERT(post_most_remaining == heap->remaining);
    ASSERT(post_most_free_blocks == heap->free_blocks);

    /* Test overlapping realloc when there is space before the
       current allocation.  */
    uint8_t *disappearer = cmpct_malloc_impl(heap, PAGE_SIZE);

    p = cmpct_malloc_impl(heap, PAGE_SIZE * 5);
    ASSERT(disappearer + PAGE_SIZE == p);

    ASSERT(post_most_remaining - 6 * PAGE_SIZE == heap->remaining);
    ASSERT(post_most_free_blocks == heap->free_blocks);

    /* Make a hole.  */
    cmpct_free_impl(heap, disappearer);

    ASSERT(post_most_remaining - 5 * PAGE_SIZE == heap->remaining);
    ASSERT(post_most_free_blocks + 1 == heap->free_blocks);

    /*  Grow realloc towards the end of the heap. */
    p7 = cmpct_realloc_impl(heap, p, PAGE_SIZE * 7);
    ASSERT(p7 == p);

    /*  Now the space at the end was used up and the number of free blocks
        falls again.  */
    ASSERT(post_most_remaining - 7 * PAGE_SIZE == heap->remaining);
    ASSERT(post_most_free_blocks == heap->free_blocks);

    /*  Forced to step backwards to realloc into the gap.  */
    p8 = cmpct_realloc_impl(heap, p, PAGE_SIZE * 8);
    ASSERT(p8 == p7 - PAGE_SIZE);

    ASSERT(post_most_remaining - 8 * PAGE_SIZE == heap->remaining);
    ASSERT(post_most_free_blocks - 1 == heap->free_blocks);

    cmpct_free_impl(heap, p8);

    ASSERT(post_most_remaining  == heap->remaining);
    ASSERT(post_most_free_blocks == heap->free_blocks);

    cmpct_free_impl(heap, most_of_the_heap);

    ASSERT(post_churn_remaining == heap->remaining);
    ASSERT(post_churn_free_blocks == heap->free_blocks);
}

static void cmpct_test_get_back_newly_freed(cmpct_heap_t *heap)
{
    size_t increment = 16;
    for (size_t i = 128; i < PAGE_SIZE; i *= 2, increment *= 2) {
        for (size_t j = i; j < i * 2; j += increment) {
            if (i - 1 <= SMALL_ALLOCATION_LIMIT) {
                cmpct_test_get_back_newly_freed_helper(heap, i - 1);
            }
            if (i <= SMALL_ALLOCATION_LIMIT) {
                cmpct_test_get_back_newly_freed_helper(heap, i);
            }
            if (i + 1 <= SMALL_ALLOCATION_LIMIT) {
                cmpct_test_get_back_newly_freed_helper(heap, i + 1);
            }
        }
    }
    for (size_t i = ROUNDED_SMALL_ALLOCATION_LIMIT / 2; i <= ROUNDED_SMALL_ALLOCATION_LIMIT; i++) {
        if (i <= SMALL_ALLOCATION_LIMIT) {
            cmpct_test_get_back_newly_freed_helper(heap, i);
        }
    }
}

typedef struct cmpct_test_visit_record_struct {
    bool visited;
    void *address;
    size_t largest_free_area_visited;
    size_t largest_overhead_area_visited;
    size_t size;
} cmpct_test_visit_record;

static bool cmpct_test_visitor_keep(void *r, void *tag, void *address, size_t size)
{
    cmpct_test_visit_record *record = (cmpct_test_visit_record *)r;
    if (tag == (void *)CMPCTMALLOC_ITERATE_TAG_FREE) {
        if (size > record->largest_free_area_visited) record->largest_free_area_visited = size;
    } else if (tag == (void *)CMPCTMALLOC_ITERATE_TAG_HEAP_OVERHEAD) {
        if (size > record->largest_overhead_area_visited) record->largest_overhead_area_visited = size;
    } else if (tag != NULL) {
        record->visited = true;
        record->address = address;
        record->size = size;
    }
    return false;  // Don't free.
}

static bool cmpct_test_visitor_free(void *r, void *tag, void *address, size_t size)
{
    cmpct_test_visit_record *record = (cmpct_test_visit_record *)r;
    record->visited = true;
    record->address = address;
    record->size = size;
    return true;  // Free the allocation.
}

static void cmpct_test_tagged_allocations(cmpct_heap_t *heap)
{
    cmpct_set_option(heap, MALLOC_OPTION_THREAD_TAG, NULL);  // From here, allocations are not tagged.
    void *alloc_1 = cmpct_alloc(heap, 113);
    void *alloc_2 = cmpct_alloc(heap, 113);
    cmpct_test_visit_record record;
    record.visited = false;

    cmpct_iterate_tagged_memory_areas(heap, &record, &record, cmpct_test_visitor_keep, 0);
    ASSERT(!record.visited);  // No allocations were tagged.

    cmpct_set_option(heap, MALLOC_OPTION_THREAD_TAG, &record);  // From here, allocations are tagged.

    record.largest_free_area_visited = 0;
    record.largest_overhead_area_visited = 0;

    cmpct_iterate_tagged_memory_areas(heap, &record, &record, cmpct_test_visitor_keep, 0);
    ASSERT(!record.visited);  // Still no tagged allocations.
    ASSERT(record.largest_free_area_visited == 0);
    ASSERT(record.largest_overhead_area_visited == 0);

    cmpct_iterate_tagged_memory_areas(heap, &record, &record, cmpct_test_visitor_keep, CMPCTMALLOC_ITERATE_UNUSED);
    ASSERT(!record.visited);  // Still no tagged allocations.
    ASSERT(record.largest_free_area_visited > 100);
    ASSERT(record.largest_overhead_area_visited > 100);

    void *alloc_3 = cmpct_alloc(heap, 113);  // This allocation will be tagged.
    cmpct_iterate_tagged_memory_areas(heap, &record, &record, cmpct_test_visitor_keep, 0);
    ASSERT(record.visited);  // We found the tagged allocation.
    ASSERT(record.address == alloc_3);
    ASSERT(record.size == 120);  // 113 rounded up.

    record.visited = false;
    record.address = NULL;
    record.size = 0;

    // Check that the tag changed after realloc.
    cmpct_set_option(heap, MALLOC_OPTION_THREAD_TAG, &record + 1);  // Allocations now tagged with a different pointer.
    alloc_3 = cmpct_realloc_impl(heap, alloc_3, 113);  // Realloc of same size, so nothing is moved.
    cmpct_iterate_tagged_memory_areas(heap, &record, &record, cmpct_test_visitor_keep, 0);
    ASSERT(!record.visited);  // We didn't find it because the realloc changed the tag.
    cmpct_set_option(heap, MALLOC_OPTION_THREAD_TAG, &record);  // Set the current malloc tag back.
    alloc_3 = cmpct_realloc_impl(heap, alloc_3, 113);  // Reset the tag on the allocation.

    // Use flag so all allocations are iterated over, but the callback ignores those
    // with a null tag.
    cmpct_iterate_tagged_memory_areas(heap, &record, NULL, cmpct_test_visitor_keep, CMPCTMALLOC_ITERATE_ALL_ALLOCATIONS);
    ASSERT(record.visited);  // We found the tagged allocation.
    ASSERT(record.address == alloc_3);
    ASSERT(record.size >= 113);

    record.visited = false;
    record.address = NULL;
    record.size = 0;

    cmpct_free(heap, alloc_3);
    cmpct_iterate_tagged_memory_areas(heap, &record, &record, cmpct_test_visitor_keep, 0);
    ASSERT(!record.visited);  // The allocation was freed, so it is not found.

    cmpct_free(heap, alloc_1);
    cmpct_free(heap, alloc_2);

    alloc_1 = cmpct_malloc_impl(heap, PAGE_SIZE * 2);  // New allocation more than one page
    record.visited = false;
    cmpct_iterate_tagged_memory_areas(heap, &record, &record, cmpct_test_visitor_keep, 0);
    ASSERT(record.visited);  // It was found.
    ASSERT(record.size == PAGE_SIZE * 2);
    record.visited = false;

    // Check that the tag changed after realloc.
    cmpct_set_option(heap, MALLOC_OPTION_THREAD_TAG, &record + 1);  // Allocations now tagged with a different pointer.
    alloc_1 = cmpct_realloc_impl(heap, alloc_1, PAGE_SIZE * 2);  // Realloc of same size, so nothing is moved.
    cmpct_iterate_tagged_memory_areas(heap, &record, &record, cmpct_test_visitor_keep, 0);
    ASSERT(!record.visited);  // We didn't find it because the realloc changed the tag.
    cmpct_set_option(heap, MALLOC_OPTION_THREAD_TAG, &record);  // Set the current malloc tag back.
    alloc_1 = cmpct_realloc_impl(heap, alloc_1, PAGE_SIZE * 2);  // Reset the tag on the allocation.

    cmpct_iterate_tagged_memory_areas(heap, &record, &record, cmpct_test_visitor_keep, 0);
    ASSERT(record.visited);  // Still found (not freed by the keep callback).

    cmpct_free_impl(heap, alloc_1);

    alloc_1 = cmpct_alloc(heap, 113);  // Create new tagged allocation.

    record.visited = false;
    record.address = NULL;
    record.size = 0;
    cmpct_iterate_tagged_memory_areas(heap, &record, &record, cmpct_test_visitor_free, 0);  // Use freeing callback.
    ASSERT(record.visited);  // It was found.
    ASSERT(record.address == alloc_1);
    ASSERT(record.size >= 113);

    record.visited = false;
    record.address = NULL;
    record.size = 0;
    cmpct_iterate_tagged_memory_areas(heap, &record, &record, cmpct_test_visitor_free, 0);
    ASSERT(!record.visited);  // It was freed last time so it's gone now.

    // Create big tagged allocations that are put on the page heap.
    alloc_1 = cmpct_malloc_impl(heap, PAGE_SIZE);
    cmpct_iterate_tagged_memory_areas(heap, &record, &record, cmpct_test_visitor_free, 0);
    ASSERT(record.visited);  // It was found.
    ASSERT(record.address == alloc_1);
    ASSERT(record.size == PAGE_SIZE);

    alloc_2 = cmpct_malloc_impl(heap, ROUNDED_SMALL_ALLOCATION_LIMIT * 3 / 2);
    cmpct_iterate_tagged_memory_areas(heap, &record, &record, cmpct_test_visitor_free, 0);
    ASSERT(record.visited);  // It was found.
    ASSERT(record.address == alloc_2);
    ASSERT(record.size == (ROUNDED_SMALL_ALLOCATION_LIMIT * 3) / 2);
}

static void cmpct_test_churn(cmpct_heap_t *heap)
{
    size_t remaining = cmpct_free_size_impl(heap);
    size_t heap_size = heap->size;
    USE(remaining);
    USE(heap_size);
#define TEST_ITERATIONS 4096
    char *allocations[TEST_ITERATIONS] = { NULL };
    for (int i = 0; i < TEST_ITERATIONS; i++) {
        bool aligned = (i & 3) == 0;
        int free_index = (i + 500) % TEST_ITERATIONS;
        cmpct_free_impl(heap, allocations[free_index]);
        allocations[free_index] = NULL;
        size_t size = cmpct_test_random_next() & 0xff;
        if (aligned) {
            uintptr_t alignment = 1 << ((i / 2) % 13);
            allocations[i] = cmpct_aligned_alloc_impl(heap, size, alignment);
            ASSERT((((uintptr_t)allocations[i]) & (alignment - 1)) == 0);
        } else {
            allocations[i] = cmpct_malloc_impl(heap, size);
            ASSERT(cmpct_get_allocated_size_impl(heap, allocations[i]) >= size);
            // Waste is rather more on 64 bit because the doubly-linked freelist
            // entries are so big.
            if (sizeof(void *) == 4) {
                ASSERT(cmpct_get_allocated_size_impl(heap, allocations[i]) <= size * 1.06 + sizeof(free_t));
            }
        }
        for (size_t j = 0; j < size; j++) {
            allocations[i][j] = cmpct_test_random_next();
        }
    }
    for (int i = 0; i < TEST_ITERATIONS; i++) {
        cmpct_free_impl(heap, allocations[i]);
    }
    ASSERT(remaining == cmpct_free_size_impl(heap));
    ASSERT(heap_size == heap->size);
}

#endif  // TEST_CMPCTMALLOC

IRAM_ATTR static int get_bucket_for_size(cmpct_heap_t *heap, size_t size, int start_bucket)
{
    int bucket = find_nonempty_bucket(heap, start_bucket);
    if (bucket == -1) {
        // Grow heap by a few pages. If we can.
        int pages_needed = ROUND_UP(size + ROUNDED_SMALL_ALLOCATION_LIMIT - SMALL_ALLOCATION_LIMIT, PAGE_SIZE) >> PAGE_SIZE_SHIFT;
        if (heap_grow(heap, NULL, pages_needed) < 0) {
            unlock(heap);
            return -1;
        }
        bucket = find_nonempty_bucket(heap, start_bucket);
        // Allocation is always less than one page so this must succeed.
        ASSERT(bucket >= 0 && bucket < NUMBER_OF_BUCKETS);
    }
    return bucket;
}

IRAM_ATTR void *cmpct_alloc(cmpct_heap_t *heap, size_t size)
{
    // In C++ we are not allowed to return null for zero length allocations, so
    // bump the size and return a small allocation instead.
    if (size == 0u) size = 1;

    ASSERT(size <= SMALL_ALLOCATION_LIMIT);

    size_t rounded_up;
    int start_bucket = size_to_index_allocating(size, &rounded_up);

    rounded_up += sizeof(header_t);

    lock(heap);

    int bucket = get_bucket_for_size(heap, size, start_bucket);
    if (bucket == -1) return NULL;

    free_t *head = heap->free_lists[bucket];
    return allocation_tail(heap, head, size, rounded_up, bucket);
}

// Takes a block on the free list, unlinks it, possibly creates a new freelist
// entry from the excess, and returns the newly allocated memory.  On entry the
// heap should be locked.  Unlocks the heap.
IRAM_ATTR static void *allocation_tail(cmpct_heap_t *heap, free_t *head, size_t size, size_t rounded_up, int bucket)
{
    header_t *block = &head->header;
    size_t block_size = get_size(block);
    size_t rest = block_size - rounded_up;
    // We can't carve off the rest for a new free space if it's smaller than
    // the free-list linked structure.  We also don't carve it off if it's less
    // than 3.2% the size of the allocation.  This is to avoid small long-lived
    // allocations being placed right next to large allocations, hindering
    // coalescing and returning pages to the OS.  Note that the buckets already
    // cause allocations to be rounded up to the nearest bucket size.  The
    // buckets are spaced in intervals that are between 6% and 12% apart.
    if (rest >= sizeof(free_t) && rest > (size >> 5)) {
        header_t *right = right_header(block);
        unlink_free(heap, head, bucket);
        header_t *free = (header_t *)((char *)head + rounded_up);
        create_free_area(heap, free, rounded_up, rest, NULL);
        fix_left_size(right, free);
        block_size -= rest;
    } else {
        unlink_free(heap, head, bucket);
    }
    void *tag = GET_THREAD_LOCAL_TAG;
    void *result =
        create_allocation_header(block, block_size, get_left_size(block), tag);
    heap->allocated_blocks++;
    for (int i = 0; i < rounded_up - sizeof(header_t); i += sizeof(int)) {
        ((int *)(result))[i >> 2] = 0;
    }
#ifdef CMPCT_DEBUG
    memset(result, ALLOC_FILL, size);
    memset(((char *)result) + size, PADDING_FILL, (rounded_up - size) - sizeof(header_t));
#endif
    unlock(heap);
    return result;
}

IRAM_ATTR void cmpct_free_optionally_locked(cmpct_heap_t *heap, void *payload, bool use_locking)
{
    if (payload == NULL) return;
    if (heap->ignore_free) return;
    header_t *header = (header_t *)payload - 1;
    if (is_tagged_as_free(header)) FATAL("Invalid free");
    size_t size = get_size(header);
    if (use_locking) lock(heap);
    heap->allocated_blocks--;
    header_t *left = left_header(header);
    header_t *right = right_header(header);
    if (is_tagged_as_free(left)) {
        // Place a free marker in the middle of the coalesced free area in
        // order to catch more double frees.
        set_left_size(header, tag_as_free(get_left_size(header)));
        // Coalesce with left free object.
        unlink_free_unknown_bucket(heap, (free_t *)left);
        if (is_tagged_as_free(right)) {
            // Coalesce both sides.
            unlink_free_unknown_bucket(heap, (free_t *)right);
            free_memory(heap, left, get_left_size(left), get_size(left) + size + get_size(right));
        } else {
            // Coalesce only left.
            free_memory(heap, left, get_left_size(left), get_size(left) + size);
        }
    } else {
        if (is_tagged_as_free(right)) {
            // Coalesce only right.
            unlink_free_unknown_bucket(heap, (free_t *)right);
            free_memory(heap, header, get_left_size(header), size + get_size(right));
        } else {
            free_memory(heap, header, get_left_size(header), size);
        }
    }
    if (use_locking) unlock(heap);
}

IRAM_ATTR void cmpct_free(cmpct_heap_t *heap, void *payload)
{
    cmpct_free_optionally_locked(heap, payload, true);
}

INLINE void cmpct_free_already_locked(cmpct_heap_t *heap, void *payload)
{
    cmpct_free_optionally_locked(heap, payload, false);
}

// Get the rounded-up size of an allocation on the cmpct heap, given the
// address.  Can be called without the lock.
IRAM_ATTR static size_t allocation_size(void *payload)
{
    header_t *header = (header_t *)payload - 1;
    size_t size = get_size(header) - sizeof(header_t);
    return size;
}

// Set the accounting tag of an existing allocation.
IRAM_ATTR static void set_tag(void *payload, void *tag)
{
    header_t *header = (header_t *)payload - 1;
    header->tag = tag;
}

// Each allocation area has an arena structure at the start to link them
// together and a sentinel at either end that is the size of one header.
static const size_t arena_overhead = 2 * sizeof(header_t) + sizeof(arena_t);

// Adds an arena for small allocations to the heap.
IRAM_ATTR static void add_to_heap(cmpct_heap_t *heap, void *new_area, size_t size, free_t **bucket)
{
    ASSERT(size < 32 * 1024);  // We use 16 bit offsets within arenas.
    void *top = (char *)new_area + size;
    arena_t *new_arena = (arena_t *)new_area;
    // Link into doubly linked list.
    arena_t *old_next = heap->arenas.next;
    new_arena->next = old_next;
    new_arena->previous = &heap->arenas;
    heap->arenas.next = new_arena;
    old_next->previous = new_arena;

    header_t *left_sentinel = (header_t *)(new_arena + 1);
    // Not free, stops attempts to coalesce left.
    create_allocation_header(left_sentinel, sizeof(header_t), 0, NULL);
    header_t *new_header = left_sentinel + 1;
    size_t free_size = size - arena_overhead;
    heap->size += free_size;
    create_free_area(heap, new_header, sizeof(header_t), free_size, bucket);
    header_t *right_sentinel = (header_t *)(top - sizeof(header_t));
    // Not free, stops attempts to coalesce right.
    create_allocation_header(right_sentinel, 0, free_size, NULL);
}

// Grab n pages of memory from the page allocator.
// Called with the lock, apart from during init.
IRAM_ATTR static ssize_t heap_grow(cmpct_heap_t *heap, free_t **bucket, int pages)
{
    // Allocate more pages.  The allocation tag is a pointer to the heap
    // itself so that it won't match any allocation tag used by the program.
    void *ptr = page_alloc(heap, pages, PAGE_SIZE, NULL, /* for_malloc = */ true);
    if (ptr == NULL) return -1;
    LTRACEF("growing heap by 0x%x bytes, new ptr %p\n", pages << PAGE_SIZE_SHIFT, ptr);
    // Add_to_heap will increase size.  That's often OK when we are adding
    // non-page-sized areas to the heap, but that's not appropriate here
    // because the pages were already part of the heap.
    heap->size -= pages * PAGE_SIZE;
    add_to_heap(heap, ptr, pages * PAGE_SIZE, bucket);
    return pages * PAGE_SIZE;
}

void cmpct_init(cmpct_heap_t *heap)
{
    LTRACE_ENTRY;

    // Initialize the free list.  The heap structure can reside in
    // IRAM, so it is important to avoid byte stores here.  We've
    // seen cases where the compiler cleverly optimizes tight loops,
    // turning word stores into byte stores.  When passed properly
    // aligned addresses and sizes, the memset implementation is
    // guaranteed to only use word stores, so we use that.
    memset(heap->free_lists, 0, sizeof(heap->free_lists));
    memset(heap->free_list_bits, 0, sizeof(heap->free_list_bits));

    heap->lock = NULL;
    heap->ignore_free = NULL;
    heap->size = heap->number_of_pages * PAGE_SIZE;
    heap->remaining = heap->size;
    heap->free_blocks = 1;  // All the free pages make up one free block.
    heap->allocated_blocks = 0;
    // Empty doubly linked list points to itself.
    heap->arenas.previous = &heap->arenas;
    heap->arenas.next = &heap->arenas;
}

// Takes a memory area for a heap.  The first part of the memory that was given
// is used for an instance of cmpct_heap_t with the bookkeeping information for
// the heap.  The whole pages are added to the page allocator for this heap.
// Space that is not page-aligned is put on the freelist.  It will never be
// returned to the page allocator because only page aligned free entries trigger
// the code that detects wholly empty pages and returns them to the page allocator.
cmpct_heap_t *cmpct_register_impl(void *start, size_t size)
{
    if (size < sizeof(cmpct_heap_t) + sizeof(header_t)) return NULL;  // Area too small.
    // We can't have more pages than the rounded down size so
    // this does an optimistic calculation of the number pages.
    intptr_t pages = size >> PAGE_SIZE_SHIFT;
    ASSERT(pages >= 0);

    uintptr_t start_int = (uintptr_t)start;
    intptr_t header_waste = ROUND_UP(start_int, sizeof(header_t)) - start_int;
    uintptr_t end_int = (uintptr_t)start + size;
    start_int += header_waste;
    uintptr_t end_of_struct = ROUND_UP(start_int + sizeof(cmpct_heap_t) + pages * sizeof(Page), sizeof(header_t));
    ASSERT(end_of_struct <= end_int);
    uintptr_t start_of_first_page = ROUND_UP(end_of_struct, PAGE_SIZE);

    // May be a little smaller than the old value of pages because the array of
    // struct Pages goes into what we thought would the first page(s).
    pages = start_of_first_page > end_int ? 0 : (end_int - start_of_first_page) >> PAGE_SIZE_SHIFT;

    cmpct_heap_t *page_heap = (cmpct_heap_t *)start_int;
    page_heap->end_of_heap_structure = (void *)end_of_struct;
    page_heap->number_of_pages = pages;
    page_heap->page_base = (char *)start_of_first_page;
    for (size_t i = 0; i < pages; i++) {
        page_heap->pages[i].status = PAGE_FREE;
        page_heap->pages[i].tag = NULL;
    }
    // A sentinel page is in_use, but not a continuation of any previous
    // allocation.  This is just in the index, we don't actually waste a page
    // on this.
    page_heap->pages[pages].status = PAGE_IN_USE;
    page_heap->pages[pages].tag = NULL;

    page_heap->highest_address = (void *)end_int;

    cmpct_init(page_heap);

    // If we were handed a very small amount of memory then we just give the
    // entire space to the small allocation arena.
    if (start_of_first_page >= end_int) {
        intptr_t rest = ROUND_DOWN(end_int, sizeof(header_t)) - end_of_struct;
        if (rest >= (intptr_t)(arena_overhead + sizeof(free_t))) {
            add_to_heap(page_heap, (void *)end_of_struct, rest, NULL);
        }
    } else {
        // Unaligned memory before the start of the first page is added to the
        // heap for small allocations.
        intptr_t rest = start_of_first_page - end_of_struct;
        if (rest > (intptr_t)(arena_overhead + sizeof(free_t))) {
            add_to_heap(page_heap, (void *)end_of_struct, rest, NULL);
        }
        // Unaligned memory after the end of the last page can also be added to
        // the heap for small allocations.
        size_t end_of_last_page = start_of_first_page + PAGE_SIZE * pages;
        rest = ROUND_DOWN(end_int, sizeof(header_t)) - end_of_last_page;
        if (rest > (intptr_t)(arena_overhead + sizeof(free_t))) {
            add_to_heap(page_heap, (void *)end_of_last_page, rest, NULL);
        }
    }
    return page_heap;
}

IRAM_ATTR void *cmpct_malloc_impl(cmpct_heap_t *heap, size_t size)
{
    // Allocations smaller than 0.75 pages or between one page and 1.5 pages
    // are allocated using the bucket allocator from a larger area.  Everything
    // else is rounded up to a page size and taken from the page allocator.
    // (It is important for correctness that 0 length allocations don't go to
    // the page allocator.)
    const size_t ALMOST_FULL_PAGE = PAGE_SIZE / 4 * 3;
    const size_t PAGE_AND_A_HALF = PAGE_SIZE / 2 * 3;
    ASSERT(PAGE_AND_A_HALF <= SMALL_ALLOCATION_LIMIT);
    if (size < ALMOST_FULL_PAGE ||
        (PAGE_SIZE < size && size <= PAGE_AND_A_HALF)) {
      return cmpct_alloc(heap, size);
    }
    // Size is (almost) a multiple of page size or just big.
    lock(heap);
    void *tag = GET_THREAD_LOCAL_TAG;
    void *result = page_alloc(heap, PAGES_FOR_BYTES(size), PAGE_SIZE, tag, /* for_malloc = */ false);
    unlock(heap);
    return result;
}

IRAM_ATTR void *cmpct_aligned_alloc_impl(cmpct_heap_t *heap, size_t size, size_t alignment) {
    // Only allow powers of 2 as alignments.
    if (((alignment - 1) & alignment) != 0) return NULL;

    // Must come before the size check below: cmpct_malloc_impl takes sizes
    // between one page and 1.5 pages from an arena, instead of rounding them up
    // to two pages.
    if (alignment <= NATURAL_ALIGNMENT) return cmpct_malloc_impl(heap, size);

    // The page allocator already has the ability to return allocations that
    // are more aligned than the page size.
    if (alignment >= PAGE_SIZE / 2 || size >= PAGE_SIZE / 4 * 3) {
        // We take 2k (half-page) allocations in here too, because treating them as
        // page allocations will waste 2k, but putting them in the normal system
        // actually wastes even more.
        lock(heap);
        void *tag = GET_THREAD_LOCAL_TAG;
        void *result = page_alloc(heap, PAGES_FOR_BYTES(size), alignment, tag, /* for_malloc = */ false);
        unlock(heap);
        return result;
    }

    size = ROUND_UP(size, NATURAL_ALIGNMENT);

    // Our approach to aligned allocations requires us to temporarily create a
    // free space of the required size, so there's a minimum size below which
    // it doesn't work.
    if (size < sizeof(free_t)) size = sizeof(free_t);

    // This gives us at least one alignment of slack to position the returned
    // pointer, plus space for the header.  Worst case looking from the back of
    // the allocation is that there almost an alignment-worth of waste at the
    // end, the allocation requested, then an allocation header,
    // sizeof(header_t), then a free list entry, sizeof(free_t).
    size_t aligned_size = size + alignment - NATURAL_ALIGNMENT + sizeof(header_t) + sizeof(free_t);

    size_t unused;
    int start_bucket = size_to_index_allocating(aligned_size, &unused);

    lock(heap);

    int bucket = get_bucket_for_size(heap, aligned_size, start_bucket);
    if (bucket == -1) return NULL;  // Out of memory.

    free_t *head = heap->free_lists[bucket];
    header_t *block = &head->header;
    uintptr_t first_possible_location = (uintptr_t)(block + 1);
    uintptr_t location = ROUND_UP(first_possible_location, alignment);
    size_t size_with_header = size + sizeof(header_t);
    if (location == first_possible_location) {
        // Luckily already aligned.
        return allocation_tail(heap, head, size, size_with_header, bucket);
    }
    while (location - first_possible_location < sizeof(free_t)) {
        // No space for the free list header.
        location += alignment;
    }
    // We are splitting a free block into an unneeded part on the left and an
    // aligned part.
    header_t *right = right_header(block);
    unlink_free(heap, head, bucket);
    size_t unneeded_free_size = location - first_possible_location;
    size_t aligned_part_size = get_size(block) - unneeded_free_size;
    create_free_area(heap, head, get_left_size(block), unneeded_free_size, NULL);
    header_t *aligned_header = (header_t *)location - 1;
    // Note: This is the only moment where there are two free areas adjacent to
    // each other.  Normally we coalesce agressively.
    create_free_area(heap, aligned_header, unneeded_free_size, aligned_part_size, NULL);
    fix_left_size(right, aligned_header);

    // Create the allocation from the aligned area, possibly freeing the excess
    // on the right.
    return allocation_tail(heap, (free_t *)aligned_header, size, size_with_header, size_to_index_freeing(aligned_part_size - sizeof(header_t)));
}

IRAM_ATTR static bool is_page_allocated(cmpct_heap_t *heap, void *p)
{
    if (p == NULL || ((size_t)p & (PAGE_SIZE - 1)) != 0) return false;
    // The pointer is page-aligned, so it might be a page-allocation, or it
    // could just be a normal allocation in the middle of a multi-page arena
    // that happens to be aligned.
    size_t page = page_number(heap, p);
    // Only the first page in a multi-page allocation is marked as PAGE_IN_USE.
    // The others are marked as PAGE_CONTINUED.
    int status = heap->pages[page].status;
    if (status == PAGE_FREE) FATAL("Invalid free");
    return status == PAGE_IN_USE;
}

IRAM_ATTR void cmpct_free_impl(cmpct_heap_t *heap, void *p)
{
    if (is_page_allocated(heap, p)) {
        lock(heap);
        page_free(heap, p, 0, /* for_malloc = */ false);
        unlock(heap);
    } else {
        cmpct_free(heap, p);
    }
}

// Get the page number of a page-aligned pointer in the current heap.  Called
// with the lock.
IRAM_ATTR static size_t page_number(cmpct_heap_t *heap, void *p)
{
    size_t offset = (char *)p - heap->page_base;
    size_t page = offset >> PAGE_SIZE_SHIFT;
    return page;
}

/* Can be called without the lock. */
IRAM_ATTR size_t cmpct_get_allocated_size_impl(cmpct_heap_t *heap, void *p)
{
    if (p == NULL) return 0;
    if (!is_page_allocated(heap, p)) {
        size_t size = allocation_size(p);
        return size;
    }
    size_t page = page_number(heap, p);
    for (size_t i = 1; true; i++) {
        /* The pages always end with a dummy allocated page.
           Since we don't necessarily have the lock the status of the
           one-past-the-end page may change between PAGE_FREE,
           PAGE_IN_USE, and PAGE_IN_USE_FOR_MALLOCS, but all will
           give the same result here.  */
        if (heap->pages[page + i].status != PAGE_CONTINUED) return i << PAGE_SIZE_SHIFT;
    }
}

/* Effectuates a page-based realloc when we have found an overlapping new area
   big enough for the allocation.
   Called with the lock.  */
IRAM_ATTR static void *page_grow_allocation(cmpct_heap_t *heap, void *p, size_t old_page, size_t old_pages, size_t new_page, size_t new_pages) {
    heap->pages[new_page].status = PAGE_IN_USE;
    for (size_t j = new_page + 1; j < new_page + new_pages; j++) {
        heap->pages[j].status = PAGE_CONTINUED;
    }
    /* Adjust the heap accounting for number of contiguous blocks.  */
    if (new_page != old_page &&
        (new_page == 0 || heap->pages[new_page - 1].status != PAGE_FREE)) {
        heap->free_blocks--;
    }
    if (new_page + new_pages != old_page + old_pages &&
        heap->pages[new_page + new_pages].status != PAGE_FREE) {
        heap->free_blocks--;
    }
    heap->remaining -= (new_pages - old_pages) << PAGE_SIZE_SHIFT;
    /* Move the data to the new location.  */
    size_t distance = (old_page - new_page) << PAGE_SIZE_SHIFT;
    if (distance == 0) return p;
    uint8_t *destination = (uint8_t *)p - distance;
    memmove(destination, p, old_pages << PAGE_SIZE_SHIFT);
    return destination;
}

/* Attempts to grow the current page-based allocation into adjacent pages
   or shrink the current page-based allocation without moving data.
   Called with the lock.  */
IRAM_ATTR static void *realloc_page_allocation_helper(cmpct_heap_t *heap, void *p, size_t size, size_t old_size)
{
    size_t new_pages = ROUND_UP(size, PAGE_SIZE) >> PAGE_SIZE_SHIFT;
    size_t old_pages = old_size >> PAGE_SIZE_SHIFT;
    if (new_pages == old_pages) return p;
    size_t page = page_number(heap, p);
    if (new_pages > old_pages) {
        /* Growing a page allocation. */
        for (size_t i = page + old_pages; i < page + new_pages; i++) {
            if (heap->pages[i].status != PAGE_FREE) {
                /* Failed to grow only forwards - can we grow backwards? */
                if (i < new_pages) return NULL;
                size_t first_page = i - new_pages;
                for (size_t j = first_page; j < page; j++) {
                    if (heap->pages[j].status != PAGE_FREE) {
                        return NULL;
                    }
                }
                return page_grow_allocation(heap, p, page, old_pages, first_page, new_pages);
            }
        }
        return page_grow_allocation(heap, p, page, old_pages, page, new_pages);
    } else {
        /* Shrinking a page allocation. */
        for (size_t i = page + new_pages; i < page + old_pages; i++) {
            heap->pages[i].status = PAGE_FREE;
        }
        if (heap->pages[page + old_pages].status != PAGE_FREE) {
            heap->free_blocks++;
        }
        heap->remaining += (old_pages - new_pages) << PAGE_SIZE_SHIFT;
        return p;
    }
}

/* Attempts to grow the current page-based allocation into adjacent pages
   or shrink the current page-based allocation without moving data.
   Called with the lock.  */
IRAM_ATTR static void *realloc_page_allocation(cmpct_heap_t *heap, void *p, size_t size, size_t old_size)
{
    void *result = realloc_page_allocation_helper(heap, p, size, old_size);
    if (result == NULL) return NULL;
    // On a successful realloc, set the accounting tag to the current value.
    void *tag = GET_THREAD_LOCAL_TAG;
    heap->pages[page_number(heap, p)].tag = tag;
    return result;
}

/* This realloc implementation always first tries to create a new allocation
   and copy the data.  There are so few chances to defragment a malloc heap
   that we will try to move the data when we can.

   If this fails we may just return the original area if the size is close
   enough.

   For large (page-based) failing reallocations we attempt a new allocation
   that overlaps with the old one.

   A successful realloc will always set the accounting tag of the allocation,
   regardless of whether the allocation is actually moved.
   */
IRAM_ATTR void *cmpct_realloc_impl(cmpct_heap_t *heap, void *p, size_t size)
{
    if (!size) {
        cmpct_free_impl(heap, p);
        /* C++ "new" does not like null responses for zero-length allocations,
           but it never calls realloc so we can get away with it here.  */
        return NULL;
    }
    void *new_allocation = cmpct_malloc_impl(heap, size);
    if (!p) return new_allocation;
    size_t old_size = cmpct_get_allocated_size_impl(heap, p);
    if (new_allocation) {
        memcpy(new_allocation, p, MIN(old_size, size));
        cmpct_free_impl(heap, p);
        return new_allocation;
    }
    // New allocation failed.
    if (is_page_allocated(heap, p)) {
        lock(heap);
        // Although the new allocation failed we may be able to shrink or grow
        // the original page-based allocation.
        void *result = realloc_page_allocation(heap, p, size, old_size);
        unlock(heap);
        return result;
    } else {
        /* We know the old area was not page allocated, which puts an
           upper bound on how large it could be.  Therefore it can't
           overflow the calculation below.  */
        if (size <= old_size && size + sizeof(free_t) > (old_size * 4) / 3) {
            /* We are already in roughly the correct bucket, do nothing.
               Since the old_size is often larger than the original requested
               allocation we may hit this case even when growing the
               allocation.  */
            set_tag(p, GET_THREAD_LOCAL_TAG);
            return p;
        }
        return NULL;
    }
}

size_t cmpct_free_size_impl(cmpct_heap_t *heap)
{
    return heap->remaining;
}

void cmpct_get_info_impl(cmpct_heap_t *heap, multi_heap_info_t *info)
{
    lock(heap);

    info->total_free_bytes = heap->remaining;
    // total_allocated_bytes includes the headers on each allocation, but
    // doesn't include the static structures that are always there once
    // the heap has been set up.  This means it doesn't include the arena
    // structures and the sentinels at each end of each arena.
    info->total_allocated_bytes = heap->size - heap->remaining;
    info->largest_free_block = 0;
    // TODO: We don't currently keep track of the all-time low number of free
    // bytes.
    info->minimum_free_bytes = 0;
    info->allocated_blocks = heap->allocated_blocks;
    info->free_blocks = heap->free_blocks;
    size_t current_page_run = 0;
    page_use_t current_status = PAGE_FREE;
    bool current_page_run_is_a_single_allocation = false;
    // Include sentinel in iteration.
    for (size_t i = 0; i <= heap->number_of_pages; i++) {
        Page *page = &heap->pages[i];
        if (page->status == current_status && i != heap->number_of_pages) {
            current_page_run += PAGE_SIZE;
        } else {
            if (current_status == PAGE_FREE) {
                if (current_page_run != 0) {
                    info->free_blocks++;
                    if (current_page_run > info->largest_free_block) {
                        info->largest_free_block = current_page_run;
                    }
                }
            } else {
                ASSERT(current_status == PAGE_CONTINUED);
                if (current_page_run_is_a_single_allocation) {
                    if (current_page_run != 0) info->allocated_blocks++;
                }
            }
            if (page->status == PAGE_FREE) {
                current_status = PAGE_FREE;
            } else {
                // When we move from one allocation to the next the first page
                // in the new allocation is in use or free (never continued).
                ASSERT(page->status == PAGE_IN_USE ||
                       page->status == PAGE_IN_USE_FOR_MALLOCS);
                // Subsequent pages in the same allocation will be marked as
                // continued, so set us up to expect that.
                current_status = PAGE_CONTINUED;
                current_page_run_is_a_single_allocation = page->status == PAGE_IN_USE;
            }
            current_page_run = PAGE_SIZE;
        }
    }
    if (info->largest_free_block == 0) {
        // All pages are taken so largest free block is in the cmpctmalloc-
        // controlled area.
        for (int i = BUCKET_WORDS * 32 - 1; i >= 0; i--) {
            if (find_nonempty_bucket(heap, i) != -1) {
                free_t *head = heap->free_lists[i];
                size_t size = get_size(&head->header) - sizeof(header_t);
                if (size <= 128) {
                    // These buckets are precise.
                    info->largest_free_block = size;
                } else {
                    // For larger sizes the bucket sizes are approximate, so
                    // round down by 1/8th to get a size we are guaranteed to
                    // be able to deliver.
                    info->largest_free_block = (size_t)(size * 0.87499) & ~7l;
                }
                break;
            }
        }
    }
    info->total_blocks = info->free_blocks + info->allocated_blocks;
    // The implementation always takes the first part of its area for admin, so
    // it can never return an address that is lower than the end of that.
    info->lowest_address = heap->end_of_heap_structure;
    info->highest_address = heap->highest_address;
    unlock(heap);
}

size_t cmpct_minimum_free_size_impl(cmpct_heap_t *heap)
{
    multi_heap_info_t info;
    cmpct_get_info_impl(heap, &info);
    return info.minimum_free_bytes;
}

// Called with the lock.
IRAM_ATTR static void *page_alloc(cmpct_heap_t *heap, intptr_t pages, uintptr_t alignment, void *tag, bool for_malloc)
{
    // If pages == 0, then we assume that the caller ran into an integer
    // overflow. This can happen if PAGES_FOR_BYTES was used on
    // a really big size.
    if (pages == 0) return NULL;
    for (int i = 0; i <= heap->number_of_pages - pages; i++) {
        uintptr_t start_address = (uintptr_t)(heap->page_base + i * PAGE_SIZE);
        if (heap->pages[i].status == PAGE_FREE && (start_address & (alignment - 1)) == 0) {
            bool big_enough = true;
            for (int j = 1; j < pages; j++) {
                if (heap->pages[i + j].status != PAGE_FREE) {
                    big_enough = false;
                    i += j;
                    break;
                }
            }
            if (big_enough) {
                heap->pages[i].status = for_malloc ? PAGE_IN_USE_FOR_MALLOCS : PAGE_IN_USE;
                heap->pages[i].tag = tag;
                for (int j = 1; j < pages; j++) {
                    heap->pages[i + j].status = PAGE_CONTINUED;
                }
                void *result = heap->page_base + i * PAGE_SIZE;
                for (int i = 0; i < pages << PAGE_SIZE_SHIFT; i += sizeof(int)) {
                    ((int *)(result))[i >> 2] = 0;
                }
                if (heap->pages[i + pages].status != PAGE_FREE) {
                  // We used up a whole contiguous sequence of free pages so
                  // this reduced the number of free blocks.
                  heap->free_blocks--;
                }
                // If the pages are being allocated for an arena for small
                // allocations then most of this reduction in heap->remaining
                // will be re-added in create_free_area.
                heap->remaining -= pages * PAGE_SIZE;
                return heap->page_base + i * PAGE_SIZE;
            }
        }
    }
    return NULL;
}

IRAM_ATTR static void page_iterate(cmpct_heap_t *heap, void *user_data, void *tag, tagged_memory_callback_t callback, int flags)
{
    for (int i = 0; i < heap->number_of_pages; i++) {
        int status = heap->pages[i].status;
        if (status != PAGE_CONTINUED) {
            // A flag can indicate that we should iterate over all allocations, but we still
            // don't iterate over the page allocations that the sub-page allocator made.
            bool iterate_free = false;
            bool iterate_allocated = false;
            int continuation_status = 0;
            void *found_tag = NULL;
            if (status == PAGE_FREE && (flags & CMPCTMALLOC_ITERATE_UNUSED) != 0) {
                iterate_free = true;
                continuation_status = PAGE_FREE;  // It's all one area as long as we see free pages.
                found_tag = (void *)CMPCTMALLOC_ITERATE_TAG_FREE;
            }
            if (status == PAGE_IN_USE &&
                (heap->pages[i].tag == tag ||
                 (flags & CMPCTMALLOC_ITERATE_ALL_ALLOCATIONS) != 0)) {
                iterate_allocated = true;
                continuation_status = PAGE_CONTINUED;  // It's all one area as long as we see continued pages.
                found_tag = heap->pages[i].tag;
            }
            if (iterate_free || iterate_allocated) {
                for (int j = 1; true; j++) {
                    ASSERT(i + j <= heap->number_of_pages);
                    if (heap->pages[i + j].status != continuation_status) {
                        void *allocation = heap->page_base + i * PAGE_SIZE;
                        if (callback(user_data, found_tag, allocation, j * PAGE_SIZE) && iterate_allocated) {
                            // Callback indicates we should free the memory.
                            page_free(heap, allocation, j, /* for_malloc = */ false);
                        }
                        i += j - 1;
                        break;
                    }
                }
            }
        }
    }
}

// Frees a number of pages allocated in one chunk.  This version of cmpctmalloc
// does not contain support for trimming a region obtained from the page
// allocator, so the number of pages is always the number of pages allocated,
// and we ignore the page count argument.  Called with the lock.
IRAM_ATTR static void page_free(cmpct_heap_t *heap, void *address, int page_count_unused, bool for_malloc)
{
    size_t page = page_number(heap, address);
    bool previous_is_free = page != 0 && heap->pages[page - 1].status == PAGE_FREE;
    int expected_status = for_malloc ? PAGE_IN_USE_FOR_MALLOCS : PAGE_IN_USE;
    if (page >= heap->number_of_pages || heap->pages[page].status != expected_status) {
        FATAL("Invalid free");
    }
    int pages_freed = 1;
    for (intptr_t j = page + 1; heap->pages[j].status == PAGE_CONTINUED; j++) {
        heap->pages[j].status = PAGE_FREE;
        pages_freed = j + 1 - page;
    }
    heap->remaining += pages_freed * PAGE_SIZE;
    bool next_is_free = heap->pages[page + pages_freed].status == PAGE_FREE;
    if (!previous_is_free && !next_is_free) {
      heap->free_blocks++;
    } else if (previous_is_free && next_is_free) {
      heap->free_blocks--;
    }
    heap->pages[page].status = PAGE_FREE;
}

void cmpct_set_lock_impl(cmpct_heap_t *heap, void *lock)
{
    heap->lock = lock;
}

void cmpct_internal_lock_impl(cmpct_heap_t *heap)
{
    USE(heap);
    // This function should never be called, as it would indicate that
    // some part of the original malloc implementation is still active.
    FATAL("cmpct_internal_lock should not be called");
}

void cmpct_internal_unlock_impl(cmpct_heap_t *heap)
{
    USE(heap);
    // This function should never be called, as it would indicate that
    // some part of the original malloc implementation is still active.
    FATAL("cmpct_internal_unlock should not be called");
}

void cmpct_set_option(cmpct_heap_t *heap, int option, void *value)
{
    if (option == MALLOC_OPTION_THREAD_TAG) {
#if !defined(TEST_CMPCTMALLOC) && !defined(CMPCTMALLOC_ON_LINUX)
        first_allocations = false;
        assert(MULTI_HEAP_THREAD_TAG_INDEX < configNUM_THREAD_LOCAL_STORAGE_POINTERS);
        vTaskSetThreadLocalStoragePointer(NULL, MULTI_HEAP_THREAD_TAG_INDEX, value);
#else
        pthread_setspecific(tls_key, value);
#endif
    } else if (option == MALLOC_OPTION_DISABLE_FREE) {
        heap->ignore_free = value;
    }
}

void *cmpct_get_option(int option)
{
    if (option != MALLOC_OPTION_THREAD_TAG) return NULL;
#if !defined(TEST_CMPCTMALLOC) && !defined(CMPCTMALLOC_ON_LINUX)
    return pvTaskGetThreadLocalStoragePointer(NULL, MULTI_HEAP_THREAD_TAG_INDEX);
#else
    return pthread_getspecific(tls_key);
#endif
}

void cmpct_iterate_tagged_memory_areas(cmpct_heap_t *heap, void *user_data, void *tag, tagged_memory_callback_t callback, uint32_t flags)
{
    if ((flags & CMPCTMALLOC_ITERATE_UNLOCKED) == 0) {
        if (heap->lock == NULL) {
            // Might not be the earliest time we can test for the lock, but
            // it should still catch most cases.
            FATAL("Heap lock not set");
        }
        lock(heap);
    }
    bool iterate_heap_structure = (flags & CMPCTMALLOC_ITERATE_UNUSED) != 0;
    page_iterate(heap, user_data, tag, callback, flags);
    arena_t *end = &heap->arenas;
    header_t *to_free = NULL;
    for (arena_t *arena = heap->arenas.next; arena != end; arena = arena->next) {
        if ((flags & CMPCTMALLOC_ITERATE_UNUSED) != 0) {
            // The page starts with one arena and one sentinel header.
            uintptr_t first_possible_allocation = (uintptr_t)(arena + 1) + sizeof(header_t);
            // If this is the arena right after the heap structure, then do the
            // callback for the overhead of the heap structure itself at this
            // moment that the callback sees it while expecting callbacks for
            // the correct page.
            void *start_of_overhead;
            if (arena == heap->end_of_heap_structure) {
                start_of_overhead = heap;
                iterate_heap_structure = false;
            } else {
                start_of_overhead = arena;
            }
            callback(user_data, (void *)CMPCTMALLOC_ITERATE_TAG_HEAP_OVERHEAD, start_of_overhead, first_possible_allocation - (uintptr_t)start_of_overhead);
        }
        header_t *previous = (header_t *)(arena + 1);
        for (header_t *header = previous + 1; true; header = right_header(header)) {
            ASSERT(left_header(header) == previous);
            previous = header;
            if ((flags & CMPCTMALLOC_ITERATE_UNUSED) != 0) {
                callback(user_data, (void *)CMPCTMALLOC_ITERATE_TAG_HEAP_OVERHEAD, header, sizeof(header_t));
            }
            if (is_end_of_page_allocation(header)) break;
            if (is_tagged_as_free(header)) {
                if ((flags & CMPCTMALLOC_ITERATE_UNUSED) != 0) {
                    callback(user_data, (void *)CMPCTMALLOC_ITERATE_TAG_FREE, header + 1, get_size(header) - sizeof(header_t));
                }
            } else {
                if ((flags & CMPCTMALLOC_ITERATE_ALL_ALLOCATIONS) != 0 || header->tag == tag) {
                    if (callback(user_data, header->tag, header + 1, get_size(header) - sizeof(header_t))) {
                        // Callback returned true, so the allocation should be freed.
                        // We free with a delay so that it does not disturb the iteration.
                        if (to_free) {
                            cmpct_free_already_locked(heap, to_free + 1);
                        }
                        to_free = header;
                    }
                }
            }
        }
    }
    if (iterate_heap_structure) {
        callback(user_data, (void *)CMPCTMALLOC_ITERATE_TAG_HEAP_OVERHEAD, heap, (uintptr_t)heap->end_of_heap_structure - (uintptr_t)heap);
    }
    if (to_free) {
        cmpct_free_already_locked(heap, to_free + 1);
    }
    if ((flags & CMPCTMALLOC_ITERATE_UNLOCKED) == 0) {
        unlock(heap);
    }
}

bool cmpct_check_impl(cmpct_heap_t *heap, bool print_errors)
{
    USE(heap);
    USE(print_errors);
    return true;
}

size_t cmpct_reset_minimum_free_bytes_impl(cmpct_heap_t *heap)
{
    USE(heap);
    return 0;
}

void cmpct_restore_minimum_free_bytes_impl(cmpct_heap_t *heap, const size_t new_minimum_free_bytes_value)
{
    USE(heap);
    USE(new_minimum_free_bytes_value);
}

void cmpct_walk_impl(cmpct_heap_t *heap, multi_heap_walker_cb_t walker_func, void *user_data)
{
    ASSERT(heap != NULL);
    lock(heap);
    bool cont = true;
    for (int i = 0; cont && i < heap->number_of_pages; i++) {
        int status = heap->pages[i].status;
        if (status == PAGE_FREE || status == PAGE_IN_USE) {
            int cont_status = (status == PAGE_FREE) ? PAGE_FREE : PAGE_CONTINUED;
            int j = 1;
            while (heap->pages[i + j].status == cont_status) {
                j++;
            }
            cont = walker_func(heap->page_base + i * PAGE_SIZE, j * PAGE_SIZE, status == PAGE_IN_USE ? 1 : 0, user_data);
            i += j - 1;
        }
    }
    arena_t *end = &heap->arenas;
    for (arena_t *arena = heap->arenas.next; cont && arena != end; arena = arena->next) {
        header_t *previous = (header_t *)(arena + 1);
        for (header_t *header = previous + 1; cont && !is_end_of_page_allocation(header); header = right_header(header)) {
            size_t block_size = get_size(header) - sizeof(header_t);
            int used = is_tagged_as_free(header) ? 0 : 1;
            cont = walker_func(header + 1, block_size, used, user_data);
        }
    }
    unlock(heap);
}

void *cmpct_find_containing_block_impl(cmpct_heap_t *heap, void *ptr)
{
    ASSERT(heap != NULL);
    lock(heap);
    if ((char *)ptr >= heap->page_base) {
        size_t page = page_number(heap, (void *)((uintptr_t)ptr & ~(PAGE_SIZE - 1)));
        if (page < (size_t)heap->number_of_pages) {
            while (page > 0 && heap->pages[page].status == PAGE_CONTINUED) {
                page--;
            }
            if (heap->pages[page].status == PAGE_IN_USE) {
                void *result = heap->page_base + page * PAGE_SIZE;
                unlock(heap);
                return result;
            }
        }
    }
    arena_t *end = &heap->arenas;
    for (arena_t *arena = heap->arenas.next; arena != end; arena = arena->next) {
        header_t *previous = (header_t *)(arena + 1);
        for (header_t *header = previous + 1; !is_end_of_page_allocation(header); header = right_header(header)) {
            header_t *next = right_header(header);
            if (!is_tagged_as_free(header) && (uintptr_t)ptr >= (uintptr_t)(header + 1) && (uintptr_t)ptr < (uintptr_t)next) {
                unlock(heap);
                return header + 1;
            }
        }
    }
    unlock(heap);
    FATAL("Containing block not found");
    return NULL;
}

#ifdef TEST_CMPCTMALLOC
/* Install gcc-multilib, then run the tests with:
gcc -m32 -ffreestanding -fsanitize=address -DTEST_CMPCTMALLOC -DDEBUG=1 -g -o test third_party/esp-idf/components/heap/third_party/dartino/cmpctmalloc.c -pthread && ./test
gcc      -ffreestanding -fsanitize=address -DTEST_CMPCTMALLOC -DDEBUG=1 -g -o test third_party/esp-idf/components/heap/third_party/dartino/cmpctmalloc.c -pthread && ./test
 */

void assert_heap_is_empty(cmpct_heap_t *heap)
{
    multi_heap_info_t info;
    cmpct_get_info_impl(heap, &info);
    ASSERT(info.total_allocated_bytes == 0);
    ASSERT(info.allocated_blocks == 0);
}

int main(int argc, char *argv[])
{
    int TEST_HEAP_SIZE = 1500000;
    void *arena = malloc(TEST_HEAP_SIZE);
    cmpct_heap_t *heap = cmpct_register_impl(arena, TEST_HEAP_SIZE);

    bool start_aligned = (size_t)arena == ROUND_DOWN((size_t)arena, PAGE_SIZE);
    // One free area for all the aligned pages and one each for the ends
    // that were used for arena allocation.
    int heap_free_blocks = heap->free_blocks;
    ASSERT(heap_free_blocks == start_aligned ? 2 : 3);
    ssize_t heap_size = heap->size;
    ssize_t heap_remaining = heap->remaining;
    ASSERT(heap_size >= TEST_HEAP_SIZE * 0.98);
    ASSERT(heap_size <= TEST_HEAP_SIZE);
    ASSERT(heap_remaining >= heap->size * 0.98);
    ASSERT(heap_remaining <= heap->size);
    assert_heap_is_empty(heap);
    cmpct_test_get_info(heap);
    cmpct_test_natural_alignment(heap);
    cmpct_test_realloc(heap);
    cmpct_test_get_back_newly_freed(heap);
    cmpct_test_huge_allocations(heap);
    pthread_key_create(&tls_key, NULL);
    cmpct_test_tagged_allocations(heap);
    for (int i = 0; i < 1000; i++) {
        cmpct_test_churn(heap);
    }
    ASSERT(heap->free_blocks == heap_free_blocks);
    ASSERT(heap->size == heap_size);
    ASSERT(heap->remaining == heap_remaining);
    assert_heap_is_empty(heap);

    free(arena);

    for (int size = 0; size < 12000; size++) {
        int first_success = -1;
        void *arena = malloc(size);
        cmpct_heap_t *small_heap = cmpct_register_impl(arena, size);
        if (small_heap == NULL) {
            ASSERT(size < sizeof(cmpct_heap_t) + sizeof(header_t));
            free(arena);
            continue;
        }
        assert_heap_is_empty(small_heap);
        int free_blocks = small_heap->free_blocks;
        ASSERT(1 <= free_blocks && free_blocks <= 3);
        ssize_t small_heap_size = small_heap->size;
        ssize_t small_heap_remaining = small_heap->remaining;
        ASSERT(small_heap_size >= size - 125 * (int)sizeof(size_t));
        ASSERT(small_heap_size <= size);
        ASSERT(small_heap_remaining >= small_heap_size - 20 * (int)sizeof(size_t));
        ASSERT(small_heap_remaining <= small_heap_size);
        for (int allocation = SMALL_ALLOCATION_LIMIT * 2; allocation >= 1; allocation--) {
            void *p = cmpct_malloc_impl(small_heap, allocation);
            if (p) {
                if (first_success == -1 && allocation != ROUND_DOWN(allocation, PAGE_SIZE)) {
                    first_success = allocation;
                }
                // May not match exactly because arena overhead is not part of
                // the heap size and arenas can come and go.
                ASSERT(small_heap->size <= small_heap_size);
                ASSERT(small_heap->remaining < small_heap_remaining);
                memset(p, 0x77, allocation);
            } else {
                if (first_success != -1) {
                    printf("At size %d, allocation failed at size %d, but had succeeded at size %d\n", size, allocation, first_success);
                }
            }
            cmpct_free_impl(small_heap, p);
        }
        // If the area we gave to the allocator was big enough then we would
        // expect an allocation to succeed, but the memory area can be split
        // over two pages, and so we need twice the minimum before we can be
        // sure of any allocations.
        uintptr_t minimum_arena = arena_overhead + 4 * sizeof(header_t);
        ASSERT(ROUND_DOWN(size, (int)sizeof(header_t)) <= sizeof(cmpct_heap_t) + minimum_arena * 2 || first_success != -1);
        ASSERT(free_blocks == small_heap->free_blocks);
        // At this point all arenas should be empty, which means they are
        // destroyed and their overhead becomes part of the heap size again, so
        // it should match the initial size.
        ASSERT(small_heap_size == small_heap->size);
        ASSERT(small_heap_remaining == small_heap->remaining);
        assert_heap_is_empty(small_heap);
        free(arena);
    }
}

#endif  // TEST_CMPCTMALLOC

#ifdef CMPCTMALLOC_ON_LINUX
/*
# Create dynamic malloc library with:
FLAGS="-DCMPCTMALLOC_ON_LINUX -fPIC -ffreestanding -shared"
CFILE=third_party/esp-idf/components/heap/third_party/dartino/cmpctmalloc.c
gcc -m32 $FLAGS -g -o build/debug/bin/cmpctmalloc_32.so $CFILE
gcc      $FLAGS -g -o build/debug64/bin/cmpctmalloc_64.so $CFILE
gcc -m32 $FLAGS -O3 -o build/release/bin/cmpctmalloc_32.so $CFILE
gcc      $FLAGS -O3 -o build/release64/bin/cmpctmalloc_64.so $CFILE
# Then use it with:
LD_PRELOAD=`pwd`/build/debug64/bin/cmpctmalloc_64.so ./build/debug64/bin/toitc hw.toit
# or:
CMPCTMALLOC_DUMP_ON_EXIT=1 LD_PRELOAD=`pwd`/build/debug64/bin/cmpctmalloc_64.so ./build/debug64/bin/toitc hw.toit
 */

static cmpct_heap_t *heap = NULL;

void dump_on_exit()
{
    if (heap != NULL) cmpct_dump(heap);
}

static cmpct_heap_t *initial_heap()
{
    uintptr_t size = 1 << 30;  // 1 Gigabyte.
    void *pages = NULL;
    while (true) {
        pages = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, 0, 0);
        if (pages == NULL) {
            size >>= 1;
        } else {
            break;
        }
    }
    cmpct_heap_t *heap = cmpct_register_impl(pages, size);
    if (getenv("CMPCTMALLOC_DUMP_ON_EXIT") != NULL) atexit(dump_on_exit);
    pthread_key_create(&tls_key, NULL);
    return heap;
}

void *malloc(size_t size)
{
    if (heap == NULL) heap = initial_heap();
    return cmpct_malloc_impl(heap, size);
}

// Count leading zeros.
static int clzs(size_t size)
{
    ASSERT(size != 0);  // __builtin_clz is undefined for zero input.
    if (sizeof(size_t) == sizeof(int)) {
        return __builtin_clz(size);
    } else if (sizeof(size_t) == sizeof(long)) {
        return __builtin_clzl(size);
    } else if (sizeof(size_t) == sizeof(long long)) {
        return __builtin_clzll(size);
    } else {
        FATAL("Strange C compiler");
    }
}

void *calloc(size_t nelem, size_t elsize)
{
    if (heap == NULL) heap = initial_heap();
    size_t size;
    if (__builtin_mul_overflow (elsize, nelem, &size)) return NULL;
    void *ptr = malloc(size);
    if (ptr != NULL) memset(ptr, 0, size);
    return ptr;
}

void free(void *ptr)
{
    ASSERT(heap != NULL);
    return cmpct_free_impl(heap, ptr);
}

void *realloc(void *old, size_t size)
{
    if (heap == NULL) heap = initial_heap();
    return cmpct_realloc_impl(heap, old, size);
}

typedef bool heap_caps_iterate_callback(void *, void *, void *, size_t);
void heap_caps_iterate_tagged_memory_areas(void *user_data, void *tag, heap_caps_iterate_callback callback, uint32_t flags, uint32_t caps)
{
    cmpct_iterate_tagged_memory_areas(heap, user_data, tag, callback, flags);
}

#endif
