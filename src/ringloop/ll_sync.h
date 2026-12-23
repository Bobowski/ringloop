/* Atomic access to the few loop fields that another thread may read or
 * write: the owner and running thread tokens, the stop flag, the "posted"
 * flag of the cross-thread queue, a handle's cancelled flag, and transport
 * snapshot fields.
 *
 * Claiming the loop (compare-and-swap of the owner) acquires; giving it back
 * (store) releases, so the next owner sees everything the last one wrote.
 *
 * NOTE: This header is included by a single translation unit (_core.pyx).
 * ll_thread_token() relies on static storage inside this translation unit.
 */
#ifndef LL_SYNC_H
#define LL_SYNC_H

#include <Python.h>
#include <stdint.h>
#include <string.h>

static inline uint64_t ll_load_u64(uint64_t *p) {
    return __atomic_load_n(p, __ATOMIC_ACQUIRE);
}

static inline uint64_t ll_load_u64_relaxed(uint64_t *p) {
    return __atomic_load_n(p, __ATOMIC_RELAXED);
}

static inline void ll_store_u64(uint64_t *p, uint64_t v) {
    __atomic_store_n(p, v, __ATOMIC_RELEASE);
}

static inline int ll_cas_u64(uint64_t *p, uint64_t expect, uint64_t v) {
    return __atomic_compare_exchange_n(p, &expect, v, 0, __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE);
}

static inline unsigned long ll_load_ulong(unsigned long *p) {
    return __atomic_load_n(p, __ATOMIC_ACQUIRE);
}

static inline int ll_load_int(int *p) {
    return __atomic_load_n(p, __ATOMIC_ACQUIRE);
}

static inline int ll_load_int_relaxed(int *p) {
    return __atomic_load_n(p, __ATOMIC_RELAXED);
}

static inline void ll_store_int(int *p, int v) {
    __atomic_store_n(p, v, __ATOMIC_RELEASE);
}

static inline void ll_store_int_relaxed(int *p, int v) {
    __atomic_store_n(p, v, __ATOMIC_RELAXED);
}

static inline int ll_swap_int(int *p, int v) {
    return __atomic_exchange_n(p, v, __ATOMIC_ACQ_REL);
}

static inline Py_ssize_t ll_load_ssize_relaxed(Py_ssize_t *p) {
    return __atomic_load_n(p, __ATOMIC_RELAXED);
}

static inline void ll_store_ssize_relaxed(Py_ssize_t *p, Py_ssize_t v) {
    __atomic_store_n(p, v, __ATOMIC_RELAXED);
}

/* A counter only used to decide when to clean up: relaxed is enough. */
static inline void ll_add_ulong(unsigned long *p, unsigned long v) {
    __atomic_add_fetch(p, v, __ATOMIC_RELAXED);
}

static inline unsigned long ll_swap_ulong(unsigned long *p, unsigned long v) {
    return __atomic_exchange_n(p, v, __ATOMIC_ACQ_REL);
}

/* The calling thread, as a number no other *running* thread has: the thread
 * pointer, one instruction (CPython's _Py_ThreadId does the same). It is
 * reused after the thread exits, so it fits the owner and running-thread
 * fields, which a thread clears before it can exit. On every transport call,
 * so not ll_thread_token(): a thread-local of a shared library is a function
 * call away. */
static inline uint64_t ll_thread_id(void) {
#if defined(__x86_64__) && defined(__LP64__)
    uint64_t id;
    __asm__("movq %%fs:0, %0" : "=r"(id));
    return id;
#elif defined(__aarch64__) && defined(__linux__)
    uint64_t id;
    __asm__("mrs %0, tpidr_el0" : "=r"(id));
    return id;
#else
    return (uint64_t)PyThread_get_thread_ident();
#endif
}

/* A 64-bit number for the calling thread that no other thread of the process
 * ever gets: pthread_self() values are reused as soon as a thread exits, and
 * kernel thread ids once the pid space wraps around. */
static inline uint64_t ll_thread_token(void) {
    static uint64_t next;
    static __thread uint64_t token;
    if (__builtin_expect(!token, 0))
        token = __atomic_add_fetch(&next, 1, __ATOMIC_RELAXED);
    return token;
}

#endif
