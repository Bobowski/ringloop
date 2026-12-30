# cython: language_level=3, boundscheck=False, wraparound=False, cdivision=True, initializedcheck=False, freethreading_compatible=True, auto_pickle=False
"""ringloop core: scheduling, the I/O turn, stream transports, accept.

`LoopCore` is the event loop's engine: the ready queue, timers, and one
`Core`. `Core.poll()` is one I/O turn:

1. flush every transport that buffered output since the last turn,
2. one `io_uring_enter` (submit + wait; none if callbacks are ready, nothing is
   queued and the kernel has no news), or one `epoll_wait`,
3. run the completions: accepted sockets, received bytes, finished sends.

`add_reader` / `add_writer` registrations and the wake-up eventfd live in an
epoll set the core owns. Under io_uring that epoll fd is watched with a
one-shot poll, re-armed each turn, which keeps those registrations
level-triggered.

Threads. A loop belongs to one thread at a time: the thread running it, or,
while no thread runs it, the thread that is calling into it. That thread
"owns" the loop (`Core.owner`). Transports, listeners, the timer heap, the
ready queue and the ring are touched only by the owner; a call from any other
thread raises RuntimeError. Scheduling (`call_soon`, `call_soon_threadsafe`,
`call_later`, `call_at`, `stop`) works from every thread: a thread that is not
running the loop posts the handle to a small locked queue that the running
thread empties at the start of each turn. `Handle.cancel()` works from every
thread too (a per-handle critical section). This holds on free-threaded
builds, where the extension runs without the GIL.

Nothing here touches asyncio internals: the loop built on this
(`ringloop.loop.Loop`) implements `asyncio.AbstractEventLoop` itself.
"""

cimport cython
from cpython.buffer cimport (
    PyBUF_READ, PyBUF_SIMPLE, PyBUF_WRITABLE, PyBuffer_Release, PyObject_GetBuffer,
)
from cpython.bytearray cimport PyByteArray_AS_STRING, PyByteArray_GET_SIZE
from cpython.list cimport PyList_Append, PyList_GET_SIZE, PyList_SET_ITEM
from cpython.ref cimport Py_DECREF, Py_INCREF, Py_XDECREF, Py_XINCREF, PyObject
from cpython.bytes cimport (
    PyBytes_AS_STRING, PyBytes_CheckExact, PyBytes_FromStringAndSize,
    PyBytes_GET_SIZE,
)
from libc.errno cimport (
    EAGAIN, EBADF, ECONNABORTED, EEXIST, EINTR, EINVAL, EMFILE, ENFILE,
    ENOBUFS, ENOENT, ENOMEM, ENOTSOCK, EOPNOTSUPP, EPERM, errno,
)
from libc.stdint cimport int64_t, uint8_t, uint32_t, uint64_t, uintptr_t
from libc.stdlib cimport calloc, free, malloc, realloc
from libc.string cimport memchr, memcmp, memcpy, memmove, memset, strerror
from posix.types cimport off_t
from posix.unistd cimport getpid

import asyncio
import contextvars
import inspect
import logging
import os
import reprlib
import ssl
import traceback
import socket as _socket
from asyncio.trsock import TransportSocket

cdef extern from "<errno.h>" nogil:
    enum: ECANCELED
    enum: EBADR

cdef extern from "Python.h":
    ctypedef struct PyListObject:
        PyObject **ob_item
    ctypedef struct PyTupleObject:
        PyObject **ob_item  # an array in the struct
    ctypedef struct PyThreadState:
        pass
    ctypedef struct PyFrameObject:
        pass
    PyThreadState *PyThreadState_Get()
    # New reference, or NULL when the thread runs no Python code (no error set).
    PyFrameObject *PyThreadState_GetFrame(PyThreadState *tstate)
    int PyContext_Enter(object ctx) except -1
    int PyContext_Exit(object ctx) except -1
    # The same two, and some bytes macros, on a borrowed pointer (no temporary
    # reference).
    int context_enter "PyContext_Enter"(PyObject *ctx) except -1
    int context_exit "PyContext_Exit"(PyObject *ctx) except -1
    bint is_bytes "PyBytes_CheckExact"(PyObject *o)
    Py_ssize_t bytes_size "PyBytes_GET_SIZE"(PyObject *o)
    char *bytes_data "PyBytes_AS_STRING"(PyObject *o)
    object PyContext_CopyCurrent()
    object PyContext_Copy(object ctx)
    int PyErr_CheckSignals() except -1
    object PyObject_CallNoArgs(object func)
    object PyObject_CallOneArg(object func, object arg)
    object PyObject_Call(object func, object args, void *kwargs)
    Py_ssize_t PyTuple_GET_SIZE(object t)
    PyObject *PyTuple_GET_ITEM(object t, Py_ssize_t i)
    bint PyUnicode_CheckExact(object o)
    bint PyUnicode_IS_ASCII(object o)
    const char *PyUnicode_AsUTF8AndSize(object o, Py_ssize_t *size)
    int PyUnicode_Compare(object left, object right)
    bint PyLong_CheckExact(object o)
    long PyLong_AsLongAndOverflow(object o, int *overflow)
    object PyMemoryView_FromMemory(char *mem, Py_ssize_t size, int flags)
    enum: PY_SSIZE_T_MAX

cdef extern from "<time.h>" nogil:
    struct timespec:
        long tv_sec
        long tv_nsec
    int clock_gettime(int clk, timespec *ts)
    enum: CLOCK_MONOTONIC

cdef extern from "<netinet/in.h>" nogil:
    struct in_addr:
        pass
    struct in6_addr:
        pass
    struct sockaddr_in:
        unsigned short sin_port
        in_addr sin_addr
    struct sockaddr_in6:
        unsigned short sin6_port
        uint32_t sin6_flowinfo
        in6_addr sin6_addr
        uint32_t sin6_scope_id
    enum:
        INET6_ADDRSTRLEN
    unsigned short ntohs(unsigned short v)
    uint32_t ntohl(uint32_t v)
    unsigned short htons(unsigned short v)
    uint32_t htonl(uint32_t v)

cdef extern from "<arpa/inet.h>" nogil:
    const char *inet_ntop(int af, const void *src, char *dst, unsigned int size)
    int inet_pton(int af, const char *src, void *dst)

cdef extern from "<sys/uio.h>" nogil:
    struct iovec:
        void *iov_base
        size_t iov_len

cdef extern from "<sys/socket.h>" nogil:
    struct msghdr:
        void *msg_name
        unsigned int msg_namelen
        iovec *msg_iov
        size_t msg_iovlen
        void *msg_control
        size_t msg_controllen
        int msg_flags
    ssize_t c_send "send"(int fd, const void *buf, size_t n, int flags)
    ssize_t c_sendmsg "sendmsg"(int fd, const msghdr *msg, int flags)
    ssize_t c_recv "recv"(int fd, void *buf, size_t n, int flags)
    ssize_t c_recvfrom "recvfrom"(int fd, void *buf, size_t n, int flags, void *addr, void *addrlen)
    ssize_t c_sendto "sendto"(int fd, const void *buf, size_t n, int flags, const void *addr, unsigned int addrlen)
    int c_accept4 "accept4"(int fd, void *addr, void *addrlen, int flags)
    int c_getpeername "getpeername"(int fd, void *addr, void *addrlen)
    ctypedef unsigned int socklen_t
    struct sockaddr:
        unsigned short sa_family
    struct sockaddr_storage:
        unsigned short ss_family
    enum:
        AF_UNSPEC
        AF_INET
        AF_INET6
        AF_UNIX
    int c_shutdown "shutdown"(int fd, int how)
    int c_setsockopt "setsockopt"(int fd, int level, int name, const void *val, unsigned int len)
    int c_getsockopt "getsockopt"(int fd, int level, int name, void *val, unsigned int *len)
    enum:
        MSG_NOSIGNAL
        MSG_DONTWAIT
        SHUT_WR
        SHUT_RDWR
        SOCK_NONBLOCK
        SOCK_CLOEXEC
        SOL_SOCKET
        SO_ERROR

cdef extern from "<netinet/in.h>" nogil:
    enum: IPPROTO_TCP

cdef extern from "<netinet/tcp.h>" nogil:
    enum: TCP_NODELAY

cdef extern from "<unistd.h>" nogil:
    int usleep(unsigned int usec)
    int c_close "close"(int fd)
    ssize_t c_write "write"(int fd, const void *buf, size_t n)

cdef extern from "<sys/eventfd.h>" nogil:
    int eventfd(unsigned int initval, int flags)
    enum:
        EFD_NONBLOCK
        EFD_CLOEXEC

cdef extern from "<poll.h>" nogil:
    struct pollfd:
        int fd
        short events
        short revents
    int c_poll "poll"(pollfd *fds, unsigned long nfds, int timeout)
    enum:
        POLLIN
        POLLOUT
        POLLRDHUP
        POLLERR
        POLLHUP

cdef extern from "<sys/sendfile.h>" nogil:
    ssize_t c_sendfile "sendfile"(int out_fd, int in_fd, off_t *offset, size_t count)

cdef extern from "<sys/epoll.h>" nogil:
    ctypedef union epoll_data_t:
        int fd
        uint64_t u64
    struct epoll_event:
        uint32_t events
        epoll_data_t data
    int epoll_create1(int flags)
    int epoll_ctl(int epfd, int op, int fd, epoll_event *ev)
    enum:
        EPOLL_CTL_ADD
        EPOLL_CTL_MOD
        EPOLL_CTL_DEL
        EPOLL_CLOEXEC
        EPOLLIN
        EPOLLET
        EPOLLOUT
        EPOLLERR
        EPOLLHUP

cdef extern from "ll_sync.h" nogil:
    uint64_t ll_thread_token()
    uint64_t ll_thread_id()
    void ll_add_ulong(unsigned long *p, unsigned long v)
    unsigned long ll_swap_ulong(unsigned long *p, unsigned long v)
    unsigned long ll_load_ulong(unsigned long *p)
    uint64_t ll_load_u64(uint64_t *p)
    uint64_t ll_load_u64_relaxed(uint64_t *p)
    void ll_store_u64(uint64_t *p, uint64_t v)
    bint ll_cas_u64(uint64_t *p, uint64_t expect, uint64_t v)
    int ll_load_int(int *p)
    int ll_load_int_relaxed(int *p)
    void ll_store_int(int *p, int v)
    void ll_store_int_relaxed(int *p, int v)
    int ll_swap_int(int *p, int v)
    Py_ssize_t ll_load_ssize_relaxed(Py_ssize_t *p)
    void ll_store_ssize_relaxed(Py_ssize_t *p, Py_ssize_t v)

cdef extern from "ll_uring.h" nogil:
    struct ll_cqe:
        uint64_t user_data
        int res
        unsigned flags
    ctypedef struct ll_ring:
        int fd
        unsigned flags
        unsigned features
        unsigned enter_wait_flags
        unsigned seen_wait_flags
        unsigned seen_nowait_flags
        unsigned buf_size
        unsigned spill_n
        unsigned long spilled
        unsigned long enters
        unsigned test_fail_submits
        int broken
    int ll_ring_init(ll_ring *r, unsigned entries, unsigned buf_count, unsigned buf_size)
    void ll_ring_close(ll_ring *r)
    void ll_ring_abandon(ll_ring *r)
    const char *ll_last_init_step()
    int ll_submit(ll_ring *r)
    unsigned ll_submit_all(ll_ring *r)
    unsigned ll_unsubmitted(ll_ring *r)
    int ll_submit_and_wait(ll_ring *r, unsigned wait, int64_t timeout_ns)
    int ll_epoll_wait(int epfd, epoll_event *evs, int maxevents, int64_t ns, int *pwait2)
    void *ll_prep_nop(ll_ring *r, uint64_t ud)
    unsigned ll_cq_head(ll_ring *r)
    unsigned ll_cq_tail(ll_ring *r)
    ll_cqe *ll_cqe_at(ll_ring *r, unsigned head)
    void ll_cq_advance(ll_ring *r, unsigned head)
    void ll_buf_return(ll_ring *r, unsigned bid)
    char *ll_buf_ptr(ll_ring *r, unsigned bid)
    void *ll_prep_recv_multishot(ll_ring *r, int fd, uint64_t ud)
    void *ll_prep_send(ll_ring *r, int fd, const char *p, size_t n, uint64_t ud)
    void *ll_prep_accept(ll_ring *r, int fd, void *addr, void *addrlen, int flags, uint64_t ud)
    void *ll_prep_cancel(ll_ring *r, uint64_t target, uint64_t ud)
    void *ll_prep_cancel_fd(ll_ring *r, int fd, uint64_t ud)
    void *ll_prep_cancel_everything(ll_ring *r, uint64_t ud)
    void *ll_prep_poll(ll_ring *r, int fd, unsigned mask, uint64_t ud)
    enum:
        LL_CQE_F_BUFFER
        LL_CQE_F_MORE
        LL_CQE_BUFFER_SHIFT


# user_data = object pointer | op (objects are at least 8-byte aligned;
# checked once per object, see check_aligned).
DEF OP_IGNORE = 0
DEF OP_RECV = 1
DEF OP_SEND = 2
DEF OP_ACCEPT = 3
DEF OP_EPOLL = 4
DEF OP_WRITABLE = 5
DEF OP_HUP = 6
DEF OP_READABLE = 7
DEF OP_MASK = 7

# On some kernels (6.17, not 6.1-6.13) ring memory is charged to
# RLIMIT_MEMLOCK (8 MiB by default) unless the process has CAP_IPC_LOCK, and
# a process may run one loop per thread: keep a ring small. 1024 requests and
# 4096 completions take about 140 KiB. Neither size limits a turn: a full
# submission queue is handed to the kernel part-way through (see
# ll_get_sqe), and the kernel keeps completions that do not fit.
DEF RING_ENTRIES = 1024
# Provided buffers (a power of two). 256 x 16 KiB is 4 MiB of address space
# per loop, resident only as far as it is used; the kernel would take more
# (it looks a multi-page buffer ring up page by page from 6.1 on), the
# count is a memory choice. Their ring is 16 bytes per buffer.
DEF RECV_BUFS = 256
DEF RECV_BUF_SIZE = 16384
DEF SCRATCH_SIZE = 262144    # read buffer of recv() (one per loop; on uring from the first bulk stream on)
DEF MAX_EVENTS = 1024
DEF OUT_MIN = 1024
DEF OUT_KEEP = 262144        # output buffers above this are freed, not pooled
DEF POOL_MAX = 512           # spare output buffers kept per loop
DEF POOL_BYTES_MAX = 4194304 # 4 MiB cap on idle pooled output buffers per loop
DEF HIGH_WATER = 65536
DEF LOW_WATER = 16384
DEF DIRECT_SEND_THRESHOLD = 16384  # epoll: direct send/sendmsg without copying
DEF DIRECT_READ_MIN = 16384        # smallest protocol buffer that recv() fills directly
DEF DIRECT_READS_MAX = 16          # ... and how many of them per event
DEF BULK_AFTER = 4                 # uring: full receive buffers in a row that make a stream "bulk"
DEF BULK_UNTIL = 16                # ... and reads smaller than such a buffer, in a row, that end it
DEF FD_TABLE_INIT = 256
DEF FD_TABLE_MAX = 65536
DEF FD_KIND_NONE = 0
DEF FD_KIND_TRANSPORT = 1
DEF FD_KIND_LISTENER = 2
DEF ACCEPT_BATCH_MAX = 64
DEF MAX_COMPLETIONS = 4096
DEF MAX_WAIT = 1e6           # seconds; a longer wait is cut into pieces

cdef object BufferedProtocol = asyncio.BufferedProtocol
cdef object copy_context = contextvars.copy_context
cdef object _MISSING = object()
cdef object _STREAM = _socket.SOCK_STREAM, _DGRAM = _socket.SOCK_DGRAM
cdef object _TCP = _socket.IPPROTO_TCP, _UDP = _socket.IPPROTO_UDP

# asyncio's wording (its debug mode raises the same error).
cdef str WRONG_THREAD = "Non-thread-safe operation invoked on an event loop other than the current one"


cdef struct OutBuf:
    char *p
    Py_ssize_t len   # bytes filled
    Py_ssize_t off   # bytes already sent
    Py_ssize_t cap


cdef struct FdSlot:
    PyObject *obj    # borrowed reference (Core.live owns the strong ref)
    uint32_t gen
    uint8_t kind
    uint8_t _pad[3]


cdef struct AcceptBuf:
    sockaddr_storage peer
    socklen_t peer_len


cdef inline uint64_t epoll_tag(int fd, uint32_t gen, bint is_watch) noexcept:
    return ((<uint64_t>gen) << 32) | ((<uint64_t>(1 if is_watch else 0)) << 31) | (<uint64_t><uint32_t>fd)


cdef inline void out_free(OutBuf *b) noexcept:
    if b.p != NULL:
        free(b.p)
    b.p = NULL
    b.len = b.off = b.cap = 0


cdef int out_grow(OutBuf *b, Py_ssize_t n) except -1:
    """Make room for `n` more bytes."""
    cdef Py_ssize_t avail, need, cap
    cdef char *q
    avail = b.len - b.off
    if n > PY_SSIZE_T_MAX - avail:
        raise MemoryError()
    if b.p == NULL or n > b.cap - b.len:
        if b.p != NULL and b.off > 0 and b.off >= avail and avail + n <= b.cap:
            # Compact in place only when at least half is already sent:
            # guarantees amortized O(1) cost and bounds growth under epoll.
            if avail > 0:
                memmove(b.p, b.p + b.off, avail)
            b.len = avail
            b.off = 0
        else:
            need = avail + n
            if b.cap > PY_SSIZE_T_MAX // 2:
                cap = PY_SSIZE_T_MAX
            else:
                cap = b.cap * 2
            if cap < need:
                cap = need
            if cap < OUT_MIN:
                cap = OUT_MIN
            if b.p != NULL and b.off > 0:
                q = <char *>malloc(cap)
                if q == NULL:
                    raise MemoryError()
                if avail > 0:
                    memcpy(q, b.p + b.off, avail)
                free(b.p)
                b.p = q
                b.len = avail
                b.off = 0
                b.cap = cap
            else:
                q = <char *>realloc(b.p, cap)
                if q == NULL:
                    raise MemoryError()
                b.p = q
                b.cap = cap
    return 0


cdef inline int out_append(OutBuf *b, const char *p, Py_ssize_t n) except -1:
    if n == 0:
        return 0
    if n > b.cap - b.len:  # also when there is no buffer: cap and len are 0
        out_grow(b, n)
    memcpy(b.p + b.len, p, n)
    b.len += n
    return 0


cdef inline uint64_t ud_of(object obj, int op) noexcept:
    return (<uint64_t><uintptr_t><void *>obj) | <uint64_t>op


cdef inline int check_aligned(object obj) except -1:
    """The low bits of a request's user_data carry the operation."""
    if (<uintptr_t><void *>obj) & OP_MASK:
        raise SystemError("ringloop: object is not 8-byte aligned")
    return 0


cdef inline object os_error(int err):
    return OSError(err, strerror(err).decode("utf-8", "replace"))


cdef class Core
cdef class Handle
cdef class LoopCore
cdef class SSLTransport


cdef inline bint owned(Core core) noexcept:
    """This thread owns the loop: it is running it, or holds it for a call."""
    if core is None:
        return False
    return ll_load_u64_relaxed(&core.owner) == ll_thread_id()


cdef object address_of(const sockaddr_in6 *a6):
    """An IPv4, IPv6 or unnamed Unix address as the socket module writes it."""
    cdef char text[INET6_ADDRSTRLEN]
    cdef const sockaddr_in *a4 = <const sockaddr_in *><const void *>a6
    cdef int family = (<const sockaddr *><const void *>a6).sa_family
    if family == AF_INET:
        inet_ntop(AF_INET, &a4.sin_addr, text, INET6_ADDRSTRLEN)
        return (text.decode('ascii'), ntohs(a4.sin_port))
    if family == AF_INET6:
        inet_ntop(AF_INET6, &a6.sin6_addr, text, INET6_ADDRSTRLEN)
        return (text.decode('ascii'), ntohs(a6.sin6_port), ntohl(a6.sin6_flowinfo), a6.sin6_scope_id)
    return ''


class _TransportClass(asyncio.Transport):
    """What `transport.__class__` answers for a stream transport.

    An extension type cannot inherit from `asyncio.Transport` (a Python class
    with its own instance layout), and code written for asyncio checks
    `isinstance(transport, asyncio.Transport)`. `isinstance` consults
    `__class__`, so the transport names this class there. `type(transport)`
    is still the extension type."""

    __slots__ = ()

    def __init__(self, *args, **kwargs):
        raise TypeError("ringloop transports are created by the event loop")


_TransportClass.__name__ = _TransportClass.__qualname__ = "Transport"
_TransportClass.__module__ = "ringloop"


cpdef hold_socket(object sock):
    """A program may close the socket it passed as `sock=` while a transport or
    server still uses the descriptor. The number could then go to another
    connection, and the bytes of this one with it. So count ourselves among the
    users of the socket, as `socket.makefile()` does: the program's close()
    takes effect when the last user lets go (`let_go_socket`)."""
    if isinstance(sock, _socket.socket):
        with cython.critical_section(sock):  # several loops may share a listening socket
            sock._io_refs += 1


cpdef let_go_socket(object sock, bint close=True):
    """Undo hold_socket() and close the socket. `close=False`: only if the
    program has closed it meanwhile."""
    if isinstance(sock, _socket.socket):
        with cython.critical_section(sock):
            sock._io_refs -= 1
            close = close or sock._closed
    if close:
        sock.close()


cdef class Transport:
    """Stream transport over one connected socket."""

    cdef object __weakref__
    cdef Core core
    cdef object loop
    cdef object protocol
    cdef object server
    cdef object sock            # socket.socket, or None while we hold a bare fd
    cdef bint sock_held         # `sock` was passed in: see hold_socket()
    cdef dict extra
    cdef object ctx             # contextvars.Context for protocol callbacks
    cdef object p_get_buffer
    cdef object p_buffer_updated
    cdef object p_data_received
    cdef SSLTransport tls_proto # direct hook when protocol is SSLTransport
    cdef bint buffered
    cdef int fd                 # -1 once the socket is closed
    cdef uint32_t epoll_gen     # generation tag in epoll_event.data.u64
    cdef int family             # of an accepted socket (from its listener); -1: ask the kernel
    cdef int socktype
    cdef int proto
    cdef unsigned char peer_len # bytes used in `peer` (0: ask the socket)
    cdef sockaddr_in6 peer      # the other side's address (any family that fits), as accept() or getpeername() gave it
    cdef int closing            # atomic relaxed for cross-thread is_closing()
    cdef int closed             # connection_lost() has run; the socket closes once no request refers to it
    cdef bint lost_scheduled
    cdef int reading            # atomic relaxed for cross-thread is_reading()
    cdef int started
    cdef int pause_early        # pause_reading() came before the first read was armed
    cdef bint send_unsent       # uring: the send SQE was queued on a ring that is being replaced
    cdef unsigned long wgen     # bumped by every write()/writelines()/abort: see writelines
    cdef bint recv_armed        # uring: multishot recv outstanding
    cdef bint bulk              # uring: no multishot recv, but recv() behind a poll (see _on_readable)
    cdef int read_streak        # uring: reads in a row that speak for changing `bulk`
    cdef unsigned long read_turn  # uring: Core.turns when the multishot recv last delivered input
    cdef bint rpoll_armed       # uring: the poll for "readable" of a bulk stream is outstanding
    cdef bint hup_armed         # uring: the poll for "peer closed or reset" is outstanding
    cdef bint cancel_sent
    cdef bint pause_queued      # uring: queued in Core.pending_pauses until next _poll()
    cdef bint send_inflight     # uring: send SQE outstanding
    cdef bint pollout           # epoll: waiting for EPOLLOUT
    cdef bint in_epoll          # epoll: fd is registered
    cdef bint dirty
    cdef bint eof_in
    cdef bint eof_out
    cdef bint eof_out_pending
    cdef bint proto_paused
    cdef bint stash_eof
    cdef bint resuming_stash
    cdef int stash_err          # uring: a read error that arrived while paused (errno), reported after the stash
    cdef bint sendfile_active   # loop.sendfile() has the write side: write() is refused
    cdef bint wpoll_armed       # uring: a poll for "writable" is outstanding
    cdef bint wwaiter_writable  # wwaiter waits for "writable" (else for "output buffer empty")
    cdef object wwaiter         # Future of loop.sendfile(), see _sendfile_wait
    cdef object eof_again       # Handle: the end of input reported again after a resume (resume_reading)
    cdef int ops                # uring: SQEs naming this socket whose final CQE has not arrived
    cdef OutBuf cur             # output being collected
    cdef OutBuf fly             # uring: output owned by the in-flight send
    cdef Py_ssize_t buffered_snap  # relaxed atomic snapshot for cross-thread get_write_buffer_size()
    cdef Py_ssize_t high
    cdef Py_ssize_t low
    cdef list stash             # bytes received while paused
    cdef int fd_refs            # pins fd open during cross-thread _socket_obj / get_extra_info
    cdef bint fd_close_deferred
    cdef int deferred_fd
    cdef object deferred_sock

    def __cinit__(self):
        self.fd = -1
        self.deferred_fd = -1
        self.family = -1
        self.high = HIGH_WATER
        self.low = LOW_WATER

    def __init__(self, *args, **kwargs):
        raise TypeError("ringloop transports are created by the event loop")

    def __dealloc__(self):
        out_free(&self.cur)
        out_free(&self.fly)

    cdef _init(self, Core core, int fd, object sock, object protocol,
               dict extra, object server, object ctx):
        check_aligned(self)
        self.core = core
        self.loop = core.loop
        self.fd = fd
        self.sock = sock
        self.extra = extra
        self.server = server
        self.ctx = ctx
        self._set_protocol(protocol)
        core.live.add(self)
        self.epoll_gen = core._fd_set(fd, self, FD_KIND_TRANSPORT)
        if server is not None:
            server._attach(self)

    cdef inline void _set_peer(self, const void *addr, unsigned int n) noexcept:
        """Keep the peer's address: after a reset the kernel no longer has it
        (ENOTCONN), and connection_lost() is where servers log it."""
        cdef int family
        if n < sizeof(unsigned short) or n > sizeof(self.peer):
            return  # a named Unix peer: asked for when wanted
        family = (<const sockaddr *>addr).sa_family
        if family == AF_INET or family == AF_INET6 or (family == AF_UNIX and n == sizeof(unsigned short)):
            memcpy(&self.peer, addr, n)
            self.peer_len = <unsigned char>n

    cdef object _peername(self):
        """`peer` as socket.getpeername() writes it."""
        return address_of(&self.peer)

    cdef _set_protocol(self, object protocol):
        cdef object old, get_buf = None, buf_upd = None, data_recv = None
        cdef bint is_buf
        cdef SSLTransport tls = None
        if type(protocol) is SSLTransport:
            is_buf = False
            tls = <SSLTransport>protocol
            data_recv = protocol.data_received
        elif isinstance(protocol, BufferedProtocol):
            is_buf = True
            get_buf = protocol.get_buffer
            buf_upd = protocol.buffer_updated
        else:
            is_buf = False
            data_recv = getattr(protocol, "data_received", None)
        with cython.critical_section(self):  # get_protocol() may run on another thread
            old = self.protocol
            self.protocol = protocol
        self.buffered = is_buf
        self.tls_proto = tls
        self.p_get_buffer = get_buf
        self.p_buffer_updated = buf_upd
        self.p_data_received = data_recv

    # -- start ---------------------------------------------------------------

    cdef _connection_made_now(self):
        """Accept path: call connection_made inline, then start reading."""
        self.protocol.connection_made(self)
        self._start_reading()

    def _start_reading(self):
        if self.started or self.closing:
            return
        self._arm_hup()
        if self.pause_early:
            ll_store_int(&self.started, 1)
            return  # paused from connection_made(): resume_reading() arms
        ll_store_int_relaxed(&self.reading, 1)
        ll_store_int(&self.started, 1)
        self._arm_recv()

    # A multishot recv alone can miss the end of a connection. The kernel
    # keeps it parked after a receive that emptied the socket, and wakes it
    # for the next event; but when data and the peer's close (or reset) both
    # arrive before the loop takes the completions, the two wake-ups count as
    # one. The recv then reports the data, finds the socket empty, and waits
    # for a wake-up that has already happened. TCP hides this for an orderly
    # close (a FIN counts as pending input); a reset, and any close of a Unix
    # socket, would leave the connection open for good. So each transport
    # also has one poll for "peer closed or reset". When it fires, the recv is
    # cancelled and armed again: a new recv reads the socket first and so
    # sees what is there, in order.

    cdef _arm_hup(self):
        cdef Core core = self.core
        if core.uring and not self.hup_armed and not self.closed:
            ll_prep_poll(&core.ring, self.fd, POLLRDHUP, ud_of(self, OP_HUP))
            self.hup_armed = True
            self.ops += 1

    cdef _on_hup(self, int res):
        self.ops -= 1
        self.hup_armed = False
        if self.closed:
            self._maybe_release()
            return
        if res < 0:
            return  # cancelled
        if self.eof_in:
            # The protocol kept the connection after the peer's end of input
            # (eof_received() returned true), so nothing reads it any more.
            self._hup_after_eof(res)
        elif self.recv_armed and not self.cancel_sent:
            # Decided when this run of completions is through (_after_hups):
            # after an orderly TCP close the recv usually reports the end
            # itself, a few completions further on.
            self.core.hups.append(self)

    cdef _hup_after_eof(self, int mask):
        """A half-closed connection that is finished or broken is closed, as
        under epoll (which reports errors and hang-ups whatever is asked
        for): both directions shut down, or a reset. Without this nothing
        would ever notice, and the connection would stay until the protocol
        closed it."""
        cdef int err = 0
        cdef unsigned int errlen = sizeof(err)
        if self.closing or self.lost_scheduled:
            return
        if mask & POLLERR:
            c_getsockopt(self.fd, SOL_SOCKET, SO_ERROR, &err, &errlen)
            self._force_close(os_error(err) if err else ConnectionResetError())
        elif mask & POLLHUP:
            self._force_close(None)
        else:
            # Only the peer's end of input so far: wait for the rest. Not
            # with another poll: io_uring ORs POLLRDHUP, POLLERR, POLLHUP and
            # POLLNVAL into every poll mask (IO_POLL_UNMASK in
            # io_uring/poll.c, Linux 6.1 to 6.17), and on a half-closed socket
            # it stays set, so the poll would complete at once, every turn,
            # and the idle loop would spin. In the core's epoll set an
            # empty interest mask reports errors and hang-ups only.
            self._watch_hangup()

    cdef _watch_hangup(self):
        """uring: watch the socket for an error or a hang-up only, in the
        core's epoll set (events 0); `Core._epoll_turn` hands what it
        reports to `_on_epoll`, which closes the connection."""
        cdef epoll_event ev
        cdef int err
        if self.in_epoll or self.closed:
            return
        ev.events = 0
        ev.data.u64 = epoll_tag(self.fd, self.epoll_gen, False)
        if epoll_ctl(self.core.epfd, EPOLL_CTL_ADD, self.fd, &ev) < 0:
            # EEXIST: an add_reader/add_writer registration for this number
            # outlived its file (see _watch_remove); the socket's own takes
            # its place, as under the epoll backend.
            if errno != EEXIST or epoll_ctl(self.core.epfd, EPOLL_CTL_MOD, self.fd, &ev) < 0:
                err = errno
                self._force_close(os_error(err))
                return
        self.in_epoll = True

    cdef _after_hup(self):
        if not self.closed:
            self._cancel_recv()

    cdef _arm_recv(self):
        cdef Core core = self.core
        if self.closed or self.eof_in or self.stash_eof or self.stash_err:
            return  # the end of input (or an error) is known, just not delivered yet
        if self.stash is not None:
            # _resume_stash() arms it once the stash is delivered. Armed now
            # it would add up to 256 buffers each time the protocol pauses and
            # resumes, and memory would grow as long as the peer sends faster.
            return
        if core.uring:
            if self.recv_armed or self.rpoll_armed:
                pass
            elif self.bulk:
                ll_prep_poll(&core.ring, self.fd, POLLIN, ud_of(self, OP_READABLE))
                self.rpoll_armed = True
                self.ops += 1
            else:
                ll_prep_recv_multishot(&core.ring, self.fd, ud_of(self, OP_RECV))
                self.recv_armed = True
                self.cancel_sent = False
                self.ops += 1
        else:
            self._epoll_update()

    cdef _epoll_update(self):
        cdef epoll_event ev
        cdef int err
        if self.closed:
            return
        ev.events = 0
        ev.data.u64 = epoll_tag(self.fd, self.epoll_gen, False)
        if self.reading and not self.eof_in and not self.closing:
            ev.events |= EPOLLIN
        if self.pollout:
            ev.events |= EPOLLOUT
        if self.in_epoll:
            if epoll_ctl(self.core.epfd, EPOLL_CTL_MOD, self.fd, &ev) == 0 or errno != ENOENT:
                return
        if epoll_ctl(self.core.epfd, EPOLL_CTL_ADD, self.fd, &ev) < 0:
            if errno == EEXIST:
                epoll_ctl(self.core.epfd, EPOLL_CTL_MOD, self.fd, &ev)
            else:
                # ENOSPC (fs.epoll.max_user_watches) or ENOMEM: without a
                # registration the connection would hang in silence.
                err = errno
                if not self.lost_scheduled:
                    self._force_close(os_error(err))
                return
        self.in_epoll = True

    cdef inline void _cancel_recv(self) noexcept:
        """uring: end the multishot recv. Its final completion arms a new one
        if the transport still reads then (see _on_recv)."""
        if self.recv_armed and not self.cancel_sent:
            ll_prep_cancel(&self.core.ring, ud_of(self, OP_RECV), OP_IGNORE)
            self.cancel_sent = True

    cdef _stop_reading(self):
        if self.core.uring:
            self._cancel_recv()
        else:
            self._epoll_update()

    # -- read side -----------------------------------------------------------

    cdef _on_recv(self, int res, unsigned flags):
        """One CQE of the multishot recv."""
        cdef Core core = self.core
        cdef bint more = (flags & LL_CQE_F_MORE) != 0
        cdef unsigned bid
        if not more:
            self.recv_armed = False
            self.ops -= 1
        if not self.bulk:
            self.read_streak = self.read_streak + 1 if res == RECV_BUF_SIZE else 0
            if self.read_streak == BULK_AFTER:
                # What the kernel has already put into buffers still arrives
                # here; the recv's final completion arms the poll (_arm_recv).
                self.bulk = True
                self.read_streak = 0
                self._cancel_recv()
        try:
            if flags & LL_CQE_F_BUFFER:
                bid = flags >> LL_CQE_BUFFER_SHIFT
                try:
                    if res > 0 and not self.closing:
                        # Behind stashed data even if reading has been resumed:
                        # the stash is delivered by a scheduled callback, and
                        # this must not overtake it.
                        if self.reading and self.stash is None:
                            self.read_turn = core.turns
                            self._deliver(ll_buf_ptr(&core.ring, bid), res)
                        else:
                            self._stash(ll_buf_ptr(&core.ring, bid), res)
                finally:
                    if not core.closed:
                        ll_buf_return(&core.ring, bid)
            if res == 0:
                if not self.closing:
                    if not self.reading or self.stash is not None:
                        self.stash_eof = True
                    elif self.read_turn == core.turns:
                        # The peer sent its end together with its last input.
                        # Report it behind the callbacks that input made
                        # ready, as when it is read a turn later (epoll,
                        # asyncio): a request is answered from a task, and
                        # eof_received() mostly closes the connection.
                        self.stash_eof = True
                        self.loop.call_soon(self._resume_stash, context=self.ctx)
                    else:
                        self._on_eof()
            elif res == -ENOBUFS:
                core.enobufs_count += 1
                self.bulk = True
                self.read_streak = 0
            elif res < 0 and res != -ECANCELED and res != -EINTR and res != -EAGAIN:
                if self.lost_scheduled:
                    pass
                elif not self.closing and (not self.reading or self.stash is not None):
                    # Paused (the recv stays armed through a pause): the
                    # error waits behind the input that came before it, as
                    # the end of input does. A reset must not cost the
                    # protocol what the peer sent first.
                    self.stash_err = -res
                else:
                    self._fatal_error(os_error(-res), "Fatal read error on socket transport")
        finally:
            # Also when a callback raised (Ctrl-C): a recv that has ended must
            # be armed again, or released.
            if not more:
                if self.closed:
                    self._maybe_release()
                elif self.reading and not self.closing:
                    self._arm_recv()

    # A multishot recv is the cheapest way to take in small messages, and an
    # expensive one for a stream of data: one io_uring_enter hands over up to
    # all 256 receive buffers, so the bytes go through 4 MiB of memory that
    # is no longer in the cache, are copied once more into the protocol's
    # buffer, and pile up in the stash when the protocol pauses. A stream that
    # fills BULK_AFTER buffers in a row is therefore read as under epoll, with
    # recv() when a one-shot poll says so. The order holds because the poll is
    # armed only after the final completion of the multishot recv, and the
    # other way round.

    cdef _on_readable(self):
        """uring: the poll of a bulk stream completed."""
        self.ops -= 1
        self.rpoll_armed = False
        if self.closed:
            self._maybe_release()
            return
        if self.closing or self.eof_in or not self.reading or self.stash is not None:
            return  # resume_reading() or _resume_stash() arms it again
        try:
            if self._read_ready() >= RECV_BUF_SIZE:
                self.read_streak = 0
            else:
                self.read_streak += 1
                if self.read_streak == BULK_UNTIL:
                    self.bulk = False
                    self.read_streak = 0
        finally:
            # Also when a callback raised (Ctrl-C), as in _on_recv.
            if self.reading and not self.closing:
                self._arm_recv()

    cdef _stash(self, const char *p, Py_ssize_t n):
        if self.stash is None:
            self.stash = []
        self.stash.append(PyBytes_FromStringAndSize(p, n))
        # Data arrived while paused: now stop the kernel side too, so TCP
        # backpressure reaches the peer.
        if not self.reading:
            self._stop_reading()

    cdef _deliver(self, const char *p, Py_ssize_t n):
        cdef Py_buffer view
        cdef Py_ssize_t k
        cdef object buf, proto_before
        if self.tls_proto is not None:
            self.tls_proto._feed(p, n)
            return
        try:
            if self.buffered:
                while n > 0:
                    if not self.buffered:
                        # buffer_updated() or get_buffer() handed the connection
                        # to another protocol: the rest of the chunk is its input.
                        if self.tls_proto is not None:
                            self.tls_proto._feed(p, n)
                        elif self.p_data_received is not None:
                            self.p_data_received(PyBytes_FromStringAndSize(p, n))
                        else:
                            self.protocol.data_received(PyBytes_FromStringAndSize(p, n))
                        break
                    proto_before = self.protocol
                    buf = self.p_get_buffer(-1)
                    if self.closed:
                        return  # get_buffer() forked, this is the child: `p` is unmapped
                    if self.closing or not self.reading or self.protocol is not proto_before:
                        if self.closing:
                            break
                        if not self.reading:
                            self._stash(p, n)
                            break
                        continue
                    PyObject_GetBuffer(buf, &view, PyBUF_WRITABLE)
                    if self.closed:
                        PyBuffer_Release(&view)
                        return  # __buffer__ forked, this is the child: `p` is unmapped
                    if self.closing or not self.reading or self.protocol is not proto_before:
                        PyBuffer_Release(&view)
                        if self.closing:
                            break
                        if not self.reading:
                            self._stash(p, n)
                            break
                        continue
                    k = view.len if view.len < n else n
                    if k > 0:
                        memcpy(view.buf, p, k)
                    PyBuffer_Release(&view)
                    if k == 0:
                        raise RuntimeError("get_buffer() returned an empty buffer")
                    self.p_buffer_updated(k)
                    p += k
                    n -= k
                    if n > 0 and (self.closing or not self.reading):
                        if not self.closing:
                            self._stash(p, n)
                        break
            elif self.p_data_received is not None:
                self.p_data_received(PyBytes_FromStringAndSize(p, n))
            else:
                self.protocol.data_received(PyBytes_FromStringAndSize(p, n))
        except (SystemExit, KeyboardInterrupt):
            raise
        except BaseException as exc:
            self._fatal_error(exc, "Fatal error: protocol.data_received() call failed.")

    cdef _on_eof(self):
        cdef object keep_open
        if self.eof_in:
            return
        self.eof_in = True
        try:
            keep_open = self.protocol.eof_received()
        except (SystemExit, KeyboardInterrupt):
            # Not decided what becomes of the connection: if the program runs
            # the loop again, the socket reports its end once more.
            self.eof_in = False
            if self.reading and not self.closing:
                self._arm_recv()
            raise
        except BaseException as exc:
            self._fatal_error(exc, "Fatal error: protocol.eof_received() call failed.")
            return
        if keep_open:
            # Half-closed: keep the write side, stop watching for input.
            if not self.core.uring:
                self._epoll_update()
            elif not self.hup_armed and not self.closing:
                self._hup_after_eof(0)  # watch for the end of the other half
        else:
            self.close()

    def _resume_stash(self):
        cdef list chunks
        cdef bytes chunk
        cdef Py_ssize_t i
        if self.closing or not self.reading or self.resuming_stash:
            return
        self.resuming_stash = True
        try:
            chunks = self.stash
            self.stash = None
            if chunks is not None:
                for i in range(len(chunks)):
                    chunk = chunks[i]
                    try:
                        self._deliver(PyBytes_AS_STRING(chunk), PyBytes_GET_SIZE(chunk))
                    except BaseException:
                        # Ctrl-C in the protocol: the rest is still to deliver if
                        # the program runs the loop again.
                        rest = chunks[i + 1:]
                        if self.stash is not None:
                            rest = self.stash + rest
                        self.stash = rest if rest else None
                        if not self.closing:
                            self.loop.call_soon(self._resume_stash, context=self.ctx)
                        raise
                    if self.closing:
                        return
                    if not self.reading:
                        # Paused again mid-way: keep the rest, in order.
                        rest = chunks[i + 1:]
                        if self.stash is not None:
                            rest = self.stash + rest
                        self.stash = rest if rest else None
                        return
            if self.stash_eof:
                self.stash_eof = False
                self._on_eof()
                return
            if self.stash_err:
                err = self.stash_err
                self.stash_err = 0
                self._fatal_error(os_error(err), "Fatal read error on socket transport")
                return
            if self.reading and not self.closing:
                self._arm_recv()
        finally:
            self.resuming_stash = False

    def pause_reading(self):
        if not owned(self.core):
            return self.core._claimed_call(Transport.pause_reading, (self,))
        if not self.started:
            ll_store_int_relaxed(&self.pause_early, 1)
            return
        if not self.reading:
            return
        ll_store_int_relaxed(&self.reading, 0)
        if self.eof_again is not None:
            (<Handle>self.eof_again).cancel()
            self.eof_again = None
        # io_uring: defer cancellation until the next _poll(). A pause/resume
        # pair within the same turn costs no SQE, while a lasting pause stops
        # multishot recv before the kernel drains the buffer ring into stash.
        if not self.core.uring:
            self._epoll_update()
        elif self.recv_armed and not self.cancel_sent and not self.pause_queued:
            self.pause_queued = True
            self.core.pending_pauses.append(self)

    def resume_reading(self):
        if not owned(self.core):
            return self.core._claimed_call(Transport.resume_reading, (self,))
        if not self.started:
            ll_store_int_relaxed(&self.pause_early, 0)
            return
        if self.reading or self.closing:
            return
        ll_store_int_relaxed(&self.reading, 1)
        if self.resuming_stash:
            return
        if self.stash is not None or self.stash_eof or self.stash_err:
            self.loop.call_soon(self._resume_stash, context=self.ctx)
        else:
            if self.eof_in and not self.lost_scheduled:
                # resume_reading() after the end of input, on a connection
                # the protocol kept open. asyncio's resumed transport reads
                # the socket again, which reports the end again, so the
                # protocol (often a new one: start_tls() pauses, swaps the
                # protocol and resumes) hears eof_received() once more;
                # without it a TLS handshake started on such a connection
                # waits for its timeout. asyncio's reader runs only if the
                # transport is still resumed one whole loop iteration later
                # (a pause in between removes it): two hops here do the
                # same, so a pause/resume pair within a turn reports
                # nothing. The socket is not read and the hang-up watch
                # stays, so a reset is still noticed while paused.
                self._schedule_eof_again(2)
            else:
                self._arm_recv()

    def _eof_again(self, int hops):
        self.eof_again = None
        if not self.eof_in or self.closing or self.lost_scheduled or not self.reading:
            return
        if hops > 1:
            self._schedule_eof_again(hops - 1)
        else:
            self.eof_in = False   # _on_eof reports it again, and decides on keeping
            self._on_eof()

    cdef _schedule_eof_again(self, int hops):
        if self.eof_again is not None:
            (<Handle>self.eof_again).cancel()
        self.eof_again = self.loop.call_soon(self._eof_again, hops, context=self.ctx)

    def is_reading(self):
        if not ll_load_int(&self.started):
            return not ll_load_int_relaxed(&self.pause_early) and not ll_load_int_relaxed(&self.closing)
        return bool(ll_load_int_relaxed(&self.reading) and not ll_load_int_relaxed(&self.closing))

    @property
    def _paused(self):
        """True between pause_reading() and resume_reading() (the name
        asyncio's transports use)."""
        return bool((not self.reading) if self.started else self.pause_early)

    @property
    def _protocol_paused(self):
        """True between pause_writing() and resume_writing() (as asyncio's
        transports have it; `loop.sendfile` reads it)."""
        return self.proto_paused

    # -- write side ----------------------------------------------------------

    cdef inline Py_ssize_t _buffered(self) noexcept:
        return (self.cur.len - self.cur.off) + (self.fly.len - self.fly.off)

    cdef inline void _sync_buffered(self) noexcept:
        ll_store_ssize_relaxed(&self.buffered_snap, self._buffered())

    cdef inline int _append(self, object data) except -1:
        """Copy `data` into the output buffer."""
        cdef Py_buffer view
        if PyBytes_CheckExact(data):
            if self.cur.p == NULL:
                self.core._take(&self.cur)
            out_append(&self.cur, PyBytes_AS_STRING(data), PyBytes_GET_SIZE(data))
            return 0
        PyObject_GetBuffer(data, &view, PyBUF_SIMPLE)
        try:
            if self._write_refused():
                return 0
            if self.cur.p == NULL:
                self.core._take(&self.cur)
            out_append(&self.cur, <const char *>view.buf, view.len)
        finally:
            PyBuffer_Release(&view)
        return 0

    cdef inline Py_ssize_t _bytes_total(self, PyObject **items, Py_ssize_t count) except -2:
        """Total byte length if all `count` items are exact `bytes`, else -1."""
        cdef Py_ssize_t i, n, total = 0
        for i in range(count):
            if not is_bytes(items[i]):
                return -1
            n = bytes_size(items[i])
            if n > PY_SSIZE_T_MAX - total:
                raise MemoryError()
            total += n
        return total

    cdef inline void _copy_bytes(self, PyObject **items, Py_ssize_t count, Py_ssize_t total) except *:
        """Copy `count` pre-validated exact `bytes` pieces totaling `total` bytes."""
        cdef Py_ssize_t i, n
        cdef char *q
        if total == 0:
            return
        if self.cur.p == NULL:
            self.core._take(&self.cur)
        if total > self.cur.cap - self.cur.len:
            out_grow(&self.cur, total)
        q = self.cur.p + self.cur.len
        for i in range(count):
            n = bytes_size(items[i])
            memcpy(q, bytes_data(items[i]), n)
            q += n
        self.cur.len += total

    cdef int _direct_send_bytes_io(self, PyObject **items, Py_ssize_t count) except -1:
        """Zero-copy scatter-gather sendmsg() for up to 15 bytes pieces."""
        cdef Py_ssize_t cur_avail = self.cur.len - self.cur.off
        cdef Py_ssize_t i, j, n, iov_n = 0, rem_total = 0
        cdef ssize_t sent
        cdef iovec iov[16]
        cdef msghdr msg
        cdef char *q
        if cur_avail > 0:
            iov[0].iov_base = <void *>(self.cur.p + self.cur.off)
            iov[0].iov_len = <size_t>cur_avail
            iov_n = 1
        for i in range(count):
            n = bytes_size(items[i])
            if n > 0:
                iov[iov_n].iov_base = <void *>bytes_data(items[i])
                iov[iov_n].iov_len = <size_t>n
                iov_n += 1
        if iov_n == 0:
            return 0
        memset(&msg, 0, sizeof(msg))
        msg.msg_iov = iov
        msg.msg_iovlen = iov_n
        sent = c_sendmsg(self.fd, &msg, MSG_NOSIGNAL | MSG_DONTWAIT)
        if sent < 0:
            if errno != EAGAIN and errno != EINTR:
                self._fatal_error(os_error(errno), "Fatal write error on socket transport")
                return 0
            sent = 0
        if sent > 0 and cur_avail > 0:
            if sent >= cur_avail:
                sent -= cur_avail
                self.core._give(&self.cur)
            else:
                self.cur.off += sent
                sent = 0
        # Skip pieces consumed by `sent`, then copy only the unsent tail into `cur`.
        i = 0
        while i < count:
            n = bytes_size(items[i])
            if sent >= n:
                sent -= n
                i += 1
            else:
                break
        if i < count:
            for j in range(i, count):
                n = bytes_size(items[j])
                if j == i:
                    n -= sent
                if n > PY_SSIZE_T_MAX - rem_total:
                    raise MemoryError()
                rem_total += n
            if rem_total > 0:
                if self.cur.p == NULL:
                    self.core._take(&self.cur)
                if rem_total > self.cur.cap - self.cur.len:
                    out_grow(&self.cur, rem_total)
                q = self.cur.p + self.cur.len
                for j in range(i, count):
                    n = bytes_size(items[j])
                    if j == i and sent > 0:
                        memcpy(q, bytes_data(items[j]) + sent, n - sent)
                        q += n - sent
                    elif n > 0:
                        memcpy(q, bytes_data(items[j]), n)
                        q += n
                self.cur.len += rem_total
        self._sync_buffered()
        if self.cur.len > self.cur.off:
            if not self.core.uring:
                if not self.pollout:
                    self.pollout = True
                    self._epoll_update()
            elif not self.dirty:
                self.dirty = True
                self.core.dirty.append(self)
        return 0

    cdef int _direct_send_io(self, const char *p, Py_ssize_t n) except -1:
        """Stateless zero-copy send I/O: uses c_send when cur is empty or a
        2-iovec sendmsg(..., MSG_NOSIGNAL | MSG_DONTWAIT) when cur has buffered
        bytes, copying only any unsent tail into cur. Caller runs
        _direct_send_finish() after releasing any Python buffer export."""
        cdef Py_ssize_t cur_avail = self.cur.len - self.cur.off
        cdef ssize_t sent
        cdef iovec iov[2]
        cdef msghdr msg
        if cur_avail == 0:
            sent = c_send(self.fd, p, n, MSG_NOSIGNAL | MSG_DONTWAIT)
        else:
            iov[0].iov_base = <void *>(self.cur.p + self.cur.off)
            iov[0].iov_len = <size_t>cur_avail
            iov[1].iov_base = <void *>p
            iov[1].iov_len = <size_t>n
            memset(&msg, 0, sizeof(msg))
            msg.msg_iov = iov
            msg.msg_iovlen = 2
            sent = c_sendmsg(self.fd, &msg, MSG_NOSIGNAL | MSG_DONTWAIT)
        if sent < 0:
            if errno != EAGAIN and errno != EINTR:
                self._fatal_error(os_error(errno), "Fatal write error on socket transport")
                return 0
            sent = 0
        if sent > 0:
            if cur_avail > 0:
                if sent >= cur_avail:
                    sent -= cur_avail
                    self.core._give(&self.cur)
                else:
                    self.cur.off += sent
                    sent = 0
            p += sent
            n -= sent
        if n > 0:
            if self.cur.p == NULL:
                self.core._take(&self.cur)
            out_append(&self.cur, p, n)
        self._sync_buffered()
        if self.cur.len > self.cur.off:
            if not self.core.uring:
                if not self.pollout:
                    self.pollout = True
                    self._epoll_update()
            elif not self.dirty:
                self.dirty = True
                self.core.dirty.append(self)
        return 0

    cdef void _direct_send_finish(self) except *:
        if self.lost_scheduled or self.closed:
            return
        if self.cur.len > self.cur.off:
            self._maybe_pause_protocol()
        elif self.proto_paused:
            self._resume_later()

    cdef _resume_later(self):
        """A write has emptied the buffer of a paused protocol. The flush at the
        end of the turn calls resume_writing(). Not the write itself: what
        resume_writing() writes would land between two write() calls of the
        program, in the middle of a message."""
        if not self.dirty:
            self.dirty = True
            self.core.dirty.append(self)

    cdef inline bint _should_direct_send(self, Py_ssize_t cur_avail, Py_ssize_t n) noexcept:
        cdef bint over_high = cur_avail > self.high or n > self.high - cur_avail
        if not self.core.uring:
            return not self.pollout and (over_high or n >= DIRECT_SEND_THRESHOLD)
        return not self.send_inflight and over_high

    cdef void _write_bytes_c(self, bytes data) except *:
        """Fast path for SSLTransport._flush() (caller already verified ownership)."""
        cdef Py_ssize_t n = PyBytes_GET_SIZE(data)
        cdef const char *p = PyBytes_AS_STRING(data)
        cdef Py_ssize_t cur_avail
        if n == 0 or self._write_refused():
            return
        self.wgen += 1
        cur_avail = self.cur.len - self.cur.off
        if self._should_direct_send(cur_avail, n):
            self._direct_send_io(p, n)
            self._direct_send_finish()
            return
        if self.cur.p == NULL:
            self.core._take(&self.cur)
        try:
            out_append(&self.cur, p, n)
        finally:
            self._after_write()

    cdef bint _write_refused(self) except -1:
        if self.sendfile_active:
            raise RuntimeError("unable to write; sendfile is in progress")
        if self.eof_out or self.eof_out_pending:
            raise RuntimeError("Cannot call write() after write_eof()")
        if self.closing or self.lost_scheduled:
            return True
        return False

    def write(self, data):
        cdef Py_buffer view
        cdef Py_ssize_t n, cur_avail
        cdef const char *p
        cdef bint did_direct = False, need_after = False
        if not owned(self.core):
            return self.core._claimed_call(Transport.write, (self, data))
        if PyBytes_CheckExact(data):
            if self._write_refused():
                return
            self.wgen += 1
            n = PyBytes_GET_SIZE(data)
            if n == 0:
                return
            p = PyBytes_AS_STRING(data)
            cur_avail = self.cur.len - self.cur.off
            if self._should_direct_send(cur_avail, n):
                self._direct_send_io(p, n)
                self._direct_send_finish()
                return
            if self.cur.p == NULL:
                self.core._take(&self.cur)
            try:
                out_append(&self.cur, p, n)
            finally:
                self._after_write()
            return
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError(
                f"data argument must be a bytes-like object, not {type(data).__name__!r}"
            )
        if self._write_refused():
            return
        self.wgen += 1
        PyObject_GetBuffer(data, &view, PyBUF_SIMPLE)
        try:
            if not self._write_refused() and view.len > 0:
                cur_avail = self.cur.len - self.cur.off
                if self._should_direct_send(cur_avail, view.len):
                    self._direct_send_io(<const char *>view.buf, view.len)
                    did_direct = True
                else:
                    if self.cur.p == NULL:
                        self.core._take(&self.cur)
                    need_after = True
                    out_append(&self.cur, <const char *>view.buf, view.len)
        finally:
            # Release the Python buffer export BEFORE any protocol callback
            # (pause_writing / resume_writing) may resize a bytearray.
            PyBuffer_Release(&view)
        if did_direct:
            self._direct_send_finish()
        elif need_after:
            self._after_write()

    def writelines(self, list_of_data):
        cdef object data
        cdef Py_ssize_t mark_buffered, count, i, total, cur_avail
        cdef unsigned long gen
        cdef bint complete = False
        cdef PyObject **items
        cdef PyObject *refs[15]
        cdef Py_ssize_t ref_n = 0
        if not owned(self.core):
            return self.core._claimed_call(Transport.writelines, (self, list_of_data))
        if self._write_refused():
            return
        self.wgen += 1
        gen = self.wgen
        # What servers pass: a tuple or list of bytes. Nothing in it can run
        # Python code, so none of the care below is needed.
        if type(list_of_data) is tuple:
            count = PyTuple_GET_SIZE(list_of_data)
            items = (<PyTupleObject *>list_of_data).ob_item
            total = self._bytes_total(items, count)
            if total >= 0:
                if total == 0:
                    return
                cur_avail = self.cur.len - self.cur.off
                if count <= 15 and self._should_direct_send(cur_avail, total):
                    self._direct_send_bytes_io(items, count)
                    self._direct_send_finish()
                    return
                self._copy_bytes(items, count, total)
                complete = True
        elif type(list_of_data) is list:
            with cython.critical_section(list_of_data):
                count = PyList_GET_SIZE(list_of_data)
                items = (<PyListObject *>list_of_data).ob_item
                total = self._bytes_total(items, count)
                if total >= 0:
                    if total == 0:
                        return
                    cur_avail = self.cur.len - self.cur.off
                    if count <= 15 and self._should_direct_send(cur_avail, total):
                        for i in range(count):
                            refs[i] = items[i]
                            Py_XINCREF(refs[i])
                        ref_n = count
                    else:
                        self._copy_bytes(items, count, total)
                        complete = True
            if ref_n > 0:
                try:
                    self._direct_send_bytes_io(refs, ref_n)
                finally:
                    for i in range(ref_n):
                        Py_XDECREF(refs[i])
                self._direct_send_finish()
                return
        if complete:
            self._after_write()
            return
        mark_buffered = self.cur.len - self.cur.off
        # try/finally with a flag, not try/except: Cython's except saves and
        # restores the exception state on every call, which showed up as
        # ~2% of a request on this path.
        try:
            for data in list_of_data:
                if (self.wgen != gen or self.closing or self.lost_scheduled
                        or self.eof_out or self.eof_out_pending or self.sendfile_active):
                    if self._write_refused():
                        complete = True
                        break
                self._append(data)
            complete = True
        finally:
            if (not complete and self.wgen == gen and self.cur.p != NULL
                    and self.cur.off + mark_buffered <= self.cur.len):
                # All or nothing: drop the pieces already copied, accounting for
                # any in-place compaction that shifted self.cur.off to 0.
                self.cur.len = self.cur.off + mark_buffered
            self._after_write()

    cdef _after_write(self):
        cdef ssize_t n
        if self.lost_scheduled or self.closed:
            self.core._give(&self.cur)
            self._sync_buffered()
            return
        if self.cur.len == self.cur.off:
            # Nothing was written (or a failing writelines() rolled back): an
            # idle transport holds no buffer, and a close()/write_eof() that
            # deferred on the rolled-back bytes must finish now.
            if self.cur.p != NULL and not self.dirty:
                self.core._give(&self.cur)
            self._sync_buffered()
            if self._buffered() == 0:
                if self.closing:
                    self._schedule_lost(None)
                    if not self.core.uring and self.in_epoll:
                        self._epoll_update()
                elif self.eof_out_pending:
                    self.eof_out_pending = False
                    self.eof_out = True
                    c_shutdown(self.fd, SHUT_WR)
                if self.proto_paused and not self.lost_scheduled:
                    self._resume_later()
            return
        cdef Py_ssize_t buffered = self._buffered()
        if buffered > self.high:
            # More than the high-water mark is waiting for the end of the
            # turn: try the socket now, as a plain send, before queuing on
            # core.dirty or pausing the protocol for no reason.
            if not self.send_inflight and not self.pollout:
                n = c_send(self.fd, self.cur.p + self.cur.off,
                           self.cur.len - self.cur.off, MSG_NOSIGNAL | MSG_DONTWAIT)
                if n > 0:
                    self.cur.off += n
                    if self.cur.off == self.cur.len:
                        self.core._give(&self.cur)
                    buffered = self._buffered()
                    if self.proto_paused and buffered <= self.low and not self.lost_scheduled:
                        self._resume_later()
                elif n < 0 and errno != EAGAIN and errno != EINTR:
                    self._sync_buffered()
                    self._fatal_error(os_error(errno), "Fatal write error on socket transport")
                    return
            if buffered > self.high:
                self._sync_buffered()
                if self.cur.len > self.cur.off and not self.dirty and (self.core.uring or not self.pollout):
                    self.dirty = True
                    self.core.dirty.append(self)
                self._maybe_pause_protocol()
                return
        self._sync_buffered()
        if self.cur.len > self.cur.off:
            if not self.dirty and (self.core.uring or not self.pollout):
                self.dirty = True
                self.core.dirty.append(self)
        else:
            if buffered == 0:
                if self.closing:
                    self._schedule_lost(None)
                    if not self.core.uring and self.in_epoll:
                        self._epoll_update()
                elif self.eof_out_pending:
                    self.eof_out_pending = False
                    self.eof_out = True
                    c_shutdown(self.fd, SHUT_WR)
            if self.proto_paused and not self.lost_scheduled:
                self._resume_later()

    cdef _maybe_pause_protocol(self):
        if self._buffered() <= self.high or self.proto_paused:
            return
        self.proto_paused = True
        try:
            self.protocol.pause_writing()
        except (SystemExit, KeyboardInterrupt):
            raise
        except BaseException as exc:
            self.loop.call_exception_handler({
                "message": "protocol.pause_writing() failed",
                "exception": exc,
                "transport": self,
                "protocol": self.protocol,
            })

    cdef _flush(self):
        """Hand buffered output to the kernel (called once per turn)."""
        cdef Core core = self.core
        cdef ssize_t n
        self.dirty = False
        if self.closed or self.lost_scheduled:
            return
        if self.cur.len == self.cur.off:
            if self.proto_paused and self._buffered() <= self.low:
                self._drained()  # see _resume_later
            return
        if core.uring:
            if self.send_inflight:
                return  # the send's completion flushes the rest
            if not core.send_now or self.proto_paused or self.closing:
                self._queue_send()
                return
        elif self.pollout:
            return
        n = c_send(self.fd, self.cur.p + self.cur.off,
                   self.cur.len - self.cur.off, MSG_NOSIGNAL | MSG_DONTWAIT)
        if n < 0:
            if errno != EAGAIN and errno != EINTR:
                self._fatal_error(os_error(errno), "Fatal write error on socket transport")
                return
            n = 0
        self.cur.off += n
        self._sync_buffered()
        if self.cur.off == self.cur.len:
            self.core._give(&self.cur)
            self._sync_buffered()
            self._drained()
        elif core.uring:
            self._queue_send()
        else:
            self.pollout = True
            self._epoll_update()
            if n > 0 and not self.lost_scheduled and self.proto_paused and self._buffered() <= self.low:
                self._drained()

    cdef _flush_in_context(self):
        """_flush() outside a completion or an event of this connection."""
        cdef object ctx = self.ctx
        PyContext_Enter(ctx)
        try:
            self._flush()
        finally:
            PyContext_Exit(ctx)

    @cython.final
    cdef inline void _queue_send(self) noexcept:
        """uring: queue a send of what `cur` holds."""
        cdef OutBuf tmp = self.fly
        self.fly = self.cur
        self.cur = tmp
        ll_prep_send(&self.core.ring, self.fd, self.fly.p + self.fly.off,
                      self.fly.len - self.fly.off, ud_of(self, OP_SEND))
        self.send_inflight = True
        self.send_unsent = self.core.moving
        self.ops += 1

    cdef _on_send(self, int res):
        cdef Core core = self.core
        self.ops -= 1
        self.send_inflight = False
        if self.closed or self.lost_scheduled:
            self.core._give(&self.fly)
            self._sync_buffered()
            if self.closed:
                self._maybe_release()
            return
        if res < 0:
            if res == -EAGAIN or res == -EINTR:
                res = 0
            else:
                self.core._give(&self.fly)
                self._sync_buffered()
                if not self.lost_scheduled:
                    self._fatal_error(os_error(-res), "Fatal write error on socket transport")
                return
        self.fly.off += res
        self._sync_buffered()
        if self.fly.off < self.fly.len:
            ll_prep_send(&core.ring, self.fd, self.fly.p + self.fly.off,
                          self.fly.len - self.fly.off, ud_of(self, OP_SEND))
            self.send_inflight = True
            self.send_unsent = core.moving
            self.ops += 1
            if res > 0 and not self.lost_scheduled and self.proto_paused and self._buffered() <= self.low:
                self._drained()
            return
        self.core._give(&self.fly)
        self._sync_buffered()
        if not self.lost_scheduled:
            if self.cur.len > self.cur.off:
                self._flush()
            self._drained()

    cdef Py_ssize_t _recv_into_protocol(self) except -2:
        """recv() into the protocol's own buffer. Returns the bytes read, or
        -1 when that buffer is too small to be worth a system call each."""
        cdef Py_buffer view
        cdef Py_ssize_t size, total = 0
        cdef ssize_t n
        cdef int err, i
        cdef object buf, proto_before
        for i in range(DIRECT_READS_MAX):
            proto_before = self.protocol
            try:
                buf = self.p_get_buffer(-1)
                if self.closing or self.closed or not self.reading or self.protocol is not proto_before:
                    return total
                PyObject_GetBuffer(buf, &view, PyBUF_WRITABLE)
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                self._fatal_error(exc, "Fatal error: protocol.get_buffer() call failed.")
                return total
            if self.closing or self.closed or not self.reading or self.protocol is not proto_before:
                PyBuffer_Release(&view)
                return total
            size = view.len
            if size == 0:
                PyBuffer_Release(&view)
                self._fatal_error(
                    RuntimeError("get_buffer() returned an empty buffer"),
                    "Fatal error: protocol.get_buffer() call failed.",
                )
                return total
            if size < DIRECT_READ_MIN:
                PyBuffer_Release(&view)
                return total if i > 0 else -1  # after a direct read: the rest next turn
            n = c_recv(self.fd, view.buf, size, MSG_DONTWAIT)
            err = errno
            PyBuffer_Release(&view)
            if n == 0:
                if total == 0:
                    self._on_eof()
                # else the next event reports the end, behind the callbacks that
                # this input made ready (see _on_recv)
                return total
            if n < 0:
                if err != EAGAIN and err != EINTR:
                    self._fatal_error(os_error(err), "Fatal read error on socket transport")
                return total
            total += n
            try:
                self.p_buffer_updated(n)
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                self._fatal_error(exc, "Fatal error: protocol.buffer_updated() call failed.")
                return total
            if (n < size or self.closing or self.closed or not self.reading
                    or not self.buffered or self.protocol is not proto_before):
                return total
        return total

    cdef _on_epoll(self, uint32_t events):
        cdef int err
        cdef unsigned int errlen
        if self.closed:
            return
        if (events & (EPOLLOUT | EPOLLERR | EPOLLHUP)) and self.pollout:
            self.pollout = False
            try:
                self._flush()
            finally:
                if not self.pollout and not self.closed:
                    self._epoll_update()
            if not self.pollout and not self.closed:
                if not self.lost_scheduled and self.wwaiter is not None and self.wwaiter_writable:
                    self._wake_wwaiter()
            if self.closed:
                return
        if events & (EPOLLIN | EPOLLERR | EPOLLHUP):
            if not self.reading or self.closing or self.eof_in or self.stash is not None:
                # Nothing to read for now (paused, or resumed with stashed
                # input that a scheduled callback delivers first), but epoll
                # reports ERR/HUP whatever the interest mask is.
                if self.lost_scheduled:
                    return
                if self.closing or self.eof_in:
                    # Nothing more will be read: an error or the end of the
                    # other half ends the connection.
                    if events & EPOLLERR:
                        err = 0
                        errlen = sizeof(err)
                        c_getsockopt(self.fd, SOL_SOCKET, SO_ERROR, &err, &errlen)
                        if self.closing:
                            self._force_close(None)
                        else:
                            self._force_close(os_error(err) if err else ConnectionResetError())
                    elif events & EPOLLHUP:
                        self._force_close(None)
                elif events & (EPOLLERR | EPOLLHUP):
                    # Paused, perhaps with unread input in the socket and a
                    # reset behind it: park the fd until resume_reading()
                    # registers it again — unless pollout is still active.
                    if not self.pollout:
                        epoll_ctl(self.core.epfd, EPOLL_CTL_DEL, self.fd, NULL)
                        self.in_epoll = False
                    if self.wwaiter is not None and self.wwaiter_writable:
                        # sendfile waits for "writable": let it meet the
                        # error itself.
                        self.pollout = False
                        self._wake_wwaiter()
                return
            self._read_ready()

    @cython.final
    cdef Py_ssize_t _read_ready(self) except -1:
        """The socket has input: read it with recv(). Returns how much."""
        cdef Py_ssize_t n
        # A BufferedProtocol with a buffer of a useful size: read straight
        # into it, and again as long as it comes back full (another turn
        # of the loop per buffer costs more than the read), but not so
        # often that one busy connection holds up the others.
        if self.buffered and self.tls_proto is None:
            n = self._recv_into_protocol()
            if n >= 0:
                return n
            # Small protocol buffer (< 16 KiB): read up to SCRATCH_SIZE in
            # one recv and hand it over in pieces.
        if self.core.scratch == NULL:
            self.core._scratch()
        # MSG_DONTWAIT: never block the loop, even if someone made the
        # socket blocking behind the transport's back.
        n = c_recv(self.fd, self.core.scratch, SCRATCH_SIZE, MSG_DONTWAIT)
        if n > 0:
            self._deliver(self.core.scratch, n)
            return n
        if n == 0:
            self._on_eof()
        elif errno != EAGAIN and errno != EINTR:
            self._fatal_error(os_error(errno), "Fatal read error on socket transport")
        return 0

    cdef _drained(self):
        """Some output left the buffer: finish a close, resume the protocol."""
        if self.lost_scheduled:
            return
        cdef bint resume = self.proto_paused and self._buffered() <= self.low
        # What a close or write_eof() waits for comes first: it only
        # schedules, so resume_writing() below is still the first call the
        # protocol sees, and an exception from it (Ctrl-C) loses nothing.
        if self._buffered() == 0:
            if self.wwaiter is not None and not self.wwaiter_writable:
                self._wake_wwaiter()
            if self.closing:
                self._schedule_lost(None)
            elif self.eof_out_pending:
                self.eof_out_pending = False
                self.eof_out = True
                c_shutdown(self.fd, SHUT_WR)
        if resume:
            self.proto_paused = False
            try:
                self.protocol.resume_writing()
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                self.loop.call_exception_handler({
                    "message": "protocol.resume_writing() failed",
                    "exception": exc,
                    "transport": self,
                    "protocol": self.protocol,
                })

    # -- sendfile -------------------------------------------------------------
    #
    # `loop.sendfile()` (extras.py) drives these: it takes the write side
    # (write() raises meanwhile), waits until buffered output has gone, then
    # calls sendfile(2) on the socket until the file is through, waiting for
    # the socket to be writable in between.

    def _sendfile_begin(self):
        if not owned(self.core):
            return self.core._claimed_call(Transport._sendfile_begin, (self,))
        if self.sendfile_active:
            raise RuntimeError("sendfile is in progress")
        if self.closing or self.eof_out or self.eof_out_pending:
            raise RuntimeError("Transport is closing")
        self.sendfile_active = True

    def _sendfile_end(self):
        cdef object waiter
        if not owned(self.core):
            return self.core._claimed_call(Transport._sendfile_end, (self,))
        self.sendfile_active = False
        waiter, self.wwaiter = self.wwaiter, None
        if waiter is not None and not waiter.done():
            waiter.cancel()
        # A poll still armed under io_uring completes (or is cancelled at
        # close) and finds no waiter. Under epoll, stop asking for EPOLLOUT.
        if not self.core.uring and self.pollout and self.cur.len == self.cur.off and not self.closed:
            self.pollout = False
            self._epoll_update()

    def _sendfile_wait(self, waiter, bint writable):
        """Resolve `waiter` when the output buffer is empty (`writable`
        false) or when the socket can take more (true). If the connection is
        lost first, the waiter gets the error."""
        cdef Core core = self.core
        if not owned(core):
            return core._claimed_call(Transport._sendfile_wait, (self, waiter, writable))
        if self.closing or self.lost_scheduled:
            waiter.set_exception(ConnectionError("Connection closed by peer"))
            return
        if not writable and self._buffered() == 0:
            waiter.set_result(None)
            return
        self.wwaiter = waiter
        self.wwaiter_writable = writable
        if not writable:
            return  # _drained() wakes it
        if core.uring:
            if not self.wpoll_armed:
                ll_prep_poll(&core.ring, self.fd, POLLOUT, ud_of(self, OP_WRITABLE))
                self.wpoll_armed = True
                self.ops += 1
        else:
            self.pollout = True
            self._epoll_update()

    def _sendfile_send(self, int in_fd, offset, count):
        """One sendfile(2) call on the socket. Returns the bytes sent (0 at
        the end of the file), or -1 if the socket takes no more for now."""
        cdef off_t off = offset
        cdef size_t n = 0x7ffff000   # what one sendfile(2) call moves at most
        cdef ssize_t sent
        cdef int fd = self.fd
        cdef int err
        if not owned(self.core):
            return self.core._claimed_call(Transport._sendfile_send, (self, in_fd, offset, count))
        if self.closing or fd < 0:
            raise ConnectionError("Connection closed by peer")
        if self._buffered():
            raise RuntimeError("sendfile: the output buffer is not empty")
        if count < n:
            n = count
        with nogil:  # reading the file can block on the disk
            sent = c_sendfile(fd, in_fd, &off, n)
            err = errno
        if sent < 0:
            if err == EAGAIN or err == EINTR:
                return -1
            raise os_error(err)
        return sent

    cdef _wake_wwaiter(self):
        cdef object waiter
        waiter, self.wwaiter = self.wwaiter, None
        if waiter is not None and not waiter.done():
            waiter.set_result(None)

    cdef _on_writable(self):
        """uring: the poll for "writable" completed (also on error or hang-up:
        the next sendfile call reports it)."""
        self.ops -= 1
        self.wpoll_armed = False
        if self.closed:
            self._maybe_release()
        elif self.wwaiter is not None and self.wwaiter_writable:
            self._wake_wwaiter()

    def write_eof(self):
        if not owned(self.core):
            return self.core._claimed_call(Transport.write_eof, (self,))
        if self.sendfile_active:
            raise RuntimeError("unable to write; sendfile is in progress")
        if self.closing or self.eof_out or self.eof_out_pending:
            return
        if self._buffered() == 0:
            self.eof_out = True
            c_shutdown(self.fd, SHUT_WR)
        else:
            self.eof_out_pending = True

    def can_write_eof(self):
        return True

    def get_write_buffer_size(self):
        return ll_load_ssize_relaxed(&self.buffered_snap)

    def get_write_buffer_limits(self):
        with cython.critical_section(self):
            return (self.low, self.high)

    def set_write_buffer_limits(self, high=None, low=None):
        if not owned(self.core):
            return self.core._claimed_call(Transport.set_write_buffer_limits, (self, high, low))
        if high is None:
            high = HIGH_WATER if low is None else 4 * low
        if low is None:
            low = high // 4
        if not high >= low >= 0:
            raise ValueError(f"high ({high!r}) must be >= low ({low!r}) must be >= 0")
        with cython.critical_section(self):
            self.high = high
            self.low = low
        # As asyncio: the new mark may already be exceeded.
        if not self.closing:
            self._maybe_pause_protocol()

    # -- close ---------------------------------------------------------------

    def is_closing(self):
        return bool(ll_load_int_relaxed(&self.closing))

    def close(self):
        if not owned(self.core):
            # Not an error, unlike the other calls from a wrong thread: the
            # garbage collector runs finalizers (StreamWriter.__del__ and its
            # like) on whichever thread it happens to be, and a refused
            # close() would leave the connection open for good.
            if self.core is None:
                return
            return self.core.run_owned_or_schedule(self.close)
        if self.closing:
            return
        ll_store_int_relaxed(&self.closing, 1)
        if self._buffered() == 0:
            self._schedule_lost(None)  # which cancels what is outstanding
        elif self.core.uring or self.pollout:
            self._stop_reading()       # no more input while the output drains
        # else (epoll) the flush at the end of this turn sends the output, and
        # if the socket does not take all of it, asks for "writable" only.

    def abort(self):
        if not owned(self.core):
            if self.core is None:
                return
            return self.core.run_owned_or_schedule(self.abort)
        self._force_close(None)

    def _force_close(self, exc):
        if not owned(self.core):
            return self.core._claimed_call(Transport._force_close, (self, exc))
        if self.lost_scheduled:
            return
        self.cur.len = self.cur.off = 0
        self._sync_buffered()
        self.wgen += 1
        ll_store_int_relaxed(&self.closing, 1)
        self._schedule_lost(exc)

    cdef _fatal_error(self, exc, message):
        if not isinstance(exc, OSError):
            self.loop.call_exception_handler({
                "message": message,
                "exception": exc,
                "transport": self,
                "protocol": self.protocol,
            })
        self._force_close(exc)

    cdef _schedule_lost(self, exc):
        if self.lost_scheduled:
            return
        self.lost_scheduled = True
        self.loop.call_soon(self._call_connection_lost, exc, context=self.ctx)

    def _call_connection_lost(self, exc):
        cdef Core core = self.core
        cdef bint still_owner
        try:
            if self.protocol is not None:
                self.protocol.connection_lost(exc)
        finally:
            still_owner = (core._fd_get(self.fd) is self)
            if core.uring and not core.closed:
                # Cancel what is outstanding on the socket (the recv, the
                # polls, a send). When another transport has already taken
                # over the descriptor (sock.detach()), cancel only our own
                # user_data requests so its ops stay untouched.
                if self.ops > 0:
                    if still_owner:
                        ll_prep_cancel_fd(&core.ring, self.fd, OP_IGNORE)
                    else:
                        if self.recv_armed:
                            ll_prep_cancel(&core.ring, ud_of(self, OP_RECV), OP_IGNORE)
                        if self.hup_armed:
                            ll_prep_cancel(&core.ring, ud_of(self, OP_HUP), OP_IGNORE)
                        if self.rpoll_armed:
                            ll_prep_cancel(&core.ring, ud_of(self, OP_READABLE), OP_IGNORE)
                        if self.wpoll_armed:
                            ll_prep_cancel(&core.ring, ud_of(self, OP_WRITABLE), OP_IGNORE)
                        if self.send_inflight:
                            ll_prep_cancel(&core.ring, ud_of(self, OP_SEND), OP_IGNORE)
                    self.cancel_sent = True
                if self.in_epoll:
                    # The hang-up watch of a half-closed connection
                    # (_watch_hangup): a hang-up is level-triggered and
                    # would wake the loop every turn until the socket closes.
                    self.in_epoll = False
                    if still_owner:
                        epoll_ctl(core.epfd, EPOLL_CTL_DEL, self.fd, NULL)
            ll_store_int_relaxed(&self.closed, 1)
            if core.closed:
                out_free(&self.cur)
            else:
                core._give(&self.cur)
            self._sync_buffered()
            self.sendfile_active = False
            if self.eof_again is not None:
                (<Handle>self.eof_again).cancel()
                self.eof_again = None
            waiter, self.wwaiter = self.wwaiter, None
            if waiter is not None and not waiter.done():
                waiter.set_exception(exc if exc is not None else ConnectionError("Connection closed by peer"))
            waiter = None
            with cython.critical_section(self):
                protocol = self.protocol
                self.protocol = None
            protocol = None
            self.tls_proto = None
            self.p_get_buffer = self.p_buffer_updated = self.p_data_received = None
            self.stash = None
            server = self.server
            if server is not None:
                self.server = None
                server._detach(self)
            self._maybe_release()

    cdef _maybe_release(self):
        if self.closed and (self.ops == 0 or self.core.closed):
            self._close_fd()
            self.core.live.discard(self)

    cdef void _finish_fd_close(self, int fd, object sock) noexcept:
        if sock is not None:
            try:
                if self.sock_held:
                    self.sock_held = False
                    let_go_socket(sock)
                else:
                    sock.close()
            except OSError:
                pass
        elif fd >= 0:
            c_close(fd)

    cdef _close_fd(self):
        cdef Core core = self.core
        cdef int fd = self.fd
        cdef object sock
        cdef bint defer = False, still_owner
        if fd < 0:
            return
        still_owner = (core._fd_get(fd) is self)
        core._fd_del(fd, self)
        if self.in_epoll:
            # Explicitly: a duplicate of the descriptor would otherwise keep
            # the registration (and its events) alive under this number.
            # Skip if another transport has taken over the descriptor.
            self.in_epoll = False
            if still_owner and core.epfd >= 0:
                epoll_ctl(core.epfd, EPOLL_CTL_DEL, fd, NULL)
        with cython.critical_section(self):  # get_extra_info() may run on another thread
            sock = self.sock
            self.sock = None
            self.fd = -1
            if self.fd_refs > 0:
                # Another thread is mid-syscall on this fd: defer the close
                # until it finishes so the kernel cannot reuse fd meanwhile.
                self.fd_close_deferred = True
                self.deferred_fd = fd
                self.deferred_sock = sock
                defer = True
        if not defer:
            self._finish_fd_close(fd, sock)

    cdef _abandon_fd(self):
        """Forked child only: close this process's copies of any open or
        deferred descriptors without touching critical_section."""
        cdef int fd = self.fd
        cdef object sock = self.sock
        cdef int def_fd = self.deferred_fd
        cdef object def_sock = self.deferred_sock
        self.fd = -1
        self.sock = None
        self.fd_refs = 0
        self.fd_close_deferred = False
        self.deferred_fd = -1
        self.deferred_sock = None
        self.in_epoll = False
        self._finish_fd_close(fd, sock)
        if def_fd >= 0 or def_sock is not None:
            self._finish_fd_close(def_fd, def_sock)

    cdef void _release_fd_ref(self) noexcept:
        cdef int fd = -1
        cdef object sock = None
        with cython.critical_section(self):
            self.fd_refs -= 1
            if self.fd_refs == 0 and self.fd_close_deferred:
                self.fd_close_deferred = False
                fd = self.deferred_fd
                sock = self.deferred_sock
                self.deferred_fd = -1
                self.deferred_sock = None
        if fd >= 0 or sock is not None:
            self._finish_fd_close(fd, sock)

    # -- info ----------------------------------------------------------------

    # get_extra_info() and get_protocol() may be called from any thread. The
    # fields they read (protocol, sock, fd, extra) are written under the
    # transport's critical section. A critical section is given up whenever
    # the thread blocks, so nothing that can block (a system call, such as
    # creating a socket object) runs inside one; `fd_refs` pins the fd open
    # across the syscall so `_close_fd()` cannot free it for reuse meanwhile.

    cdef object _socket_obj(self):
        """The socket object over our descriptor, created on first use."""
        cdef int fd
        cdef object sock, existing
        with cython.critical_section(self):
            if self.sock is not None:
                return self.sock
            if self.fd < 0:
                return None
            fd = self.fd
            self.fd_refs += 1
        try:
            try:
                if self.family >= 0:
                    sock = _socket.socket(self.family, self.socktype, self.proto, fileno=fd)
                else:
                    sock = _socket.socket(fileno=fd)
            except OSError:
                return None
            with cython.critical_section(self):
                existing = self.sock
                if existing is None and self.fd == fd:
                    # From here on the socket object owns the descriptor.
                    self.sock = sock
                    return sock
            # Another thread was first, or the transport closed meanwhile. Ours
            # must not close the descriptor when it is collected.
            sock.detach()
            return existing
        finally:
            self._release_fd_ref()

    def get_extra_info(self, name, default=None):
        cdef object sock, value
        cdef dict extra
        cdef bint pinned = False
        with cython.critical_section(self):
            extra = self.extra
            if extra is not None:
                value = extra.get(name, _MISSING)
                if value is not _MISSING:
                    return value
        if name == "socket":
            sock = self._socket_obj()
            if sock is None:
                return default
            value = TransportSocket(sock)
        elif name == "peername" and self.peer_len:
            value = self._peername()
        elif name == "peername" or name == "sockname":
            sock = self._socket_obj()
            if sock is None:
                return default
            with cython.critical_section(self):
                if self.fd < 0:
                    return default
                self.fd_refs += 1
                pinned = True
            try:
                try:
                    value = sock.getpeername() if name == "peername" else sock.getsockname()
                except OSError:
                    return default
            finally:
                if pinned:
                    self._release_fd_ref()
        else:
            return default
        with cython.critical_section(self):
            if self.extra is None:
                self.extra = {}
            return self.extra.setdefault(name, value)

    @property
    def __class__(self):
        return _TransportClass  # isinstance(transport, asyncio.Transport): see there

    def get_protocol(self):
        with cython.critical_section(self):
            return self.protocol

    def set_protocol(self, protocol):
        if not owned(self.core):
            return self.core._claimed_call(Transport.set_protocol, (self, protocol))
        self._set_protocol(protocol)

    @property
    def _start_tls_compatible(self):
        return True

    @property
    def _sendfile_compatible(self):
        return True

    def __repr__(self):
        cdef int fd
        with cython.critical_section(self):
            fd = self.fd
        state = ("closed" if ll_load_int_relaxed(&self.closed)
                 else "closing" if ll_load_int_relaxed(&self.closing) else "open")
        return f"<ringloop.Transport fd={fd} {state}>"


cdef class Listener:
    """One listening socket."""

    cdef Core core
    cdef object factory
    cdef object sock
    cdef object sslcontext
    cdef object server
    cdef object ctx
    cdef object handshake_timeout
    cdef object shutdown_timeout
    cdef int fd
    cdef uint32_t epoll_gen
    cdef int backlog
    cdef int family             # what accepted sockets are, for their socket objects
    cdef int socktype
    cdef int proto
    cdef bint armed             # an accept is outstanding (uring) / registered (epoll)
    cdef bint paused            # backing off after running out of descriptors
    cdef bint closed
    cdef bint sock_held         # see hold_socket()
    cdef bint close_late        # closed, but the socket stays open until _release()
    cdef AcceptBuf *accept_buf  # uring: heap-allocated for OP_ACCEPT; detached if un-reaped at close/move
    cdef bint accept_unsent     # uring: OP_ACCEPT SQE queued on a ring being replaced (never submitted)
    cdef unsigned long last_turn  # uring: Core.turns when an accept last completed

    def __init__(self, *args, **kwargs):
        raise TypeError("ringloop listeners are created by the event loop")

    def __dealloc__(self):
        if self.accept_buf != NULL:
            free(self.accept_buf)
            self.accept_buf = NULL

    cdef _arm(self):
        cdef Core core = self.core
        cdef epoll_event ev
        if self.closed or self.armed or self.paused:
            return
        if core.uring:
            if self.accept_buf == NULL:
                self.accept_buf = <AcceptBuf *>malloc(sizeof(AcceptBuf))
                if self.accept_buf == NULL:
                    raise MemoryError()
            self.armed = True
            self.accept_unsent = core.moving
            self.accept_buf.peer_len = sizeof(self.accept_buf.peer)
            ll_prep_accept(&core.ring, self.fd, &self.accept_buf.peer, &self.accept_buf.peer_len,
                           SOCK_NONBLOCK | SOCK_CLOEXEC, ud_of(self, OP_ACCEPT))
        else:
            self.armed = True
            ev.events = EPOLLIN
            ev.data.u64 = epoll_tag(self.fd, self.epoll_gen, False)
            if epoll_ctl(core.epfd, EPOLL_CTL_ADD, self.fd, &ev) < 0:
                self.armed = False
                raise os_error(errno)

    def _rearm(self):
        self.paused = False
        try:
            self._arm()
        except OSError as exc:
            # No epoll registration to be had either: try again later, or
            # the server would never accept again.
            self.paused = True
            self.core.loop.call_exception_handler({
                "message": "could not start accepting again", "exception": exc, "socket": self.sock})
            self.core.loop.call_later(1.0, self._rearm, context=self.ctx)

    cdef _accept_error(self, int err):
        cdef Core core = self.core
        if err in (EAGAIN, EINTR, ECONNABORTED, ECANCELED):
            return
        if self.ctx is not None:
            PyContext_Enter(self.ctx)
        try:
            core.loop.call_exception_handler({
                "message": "socket.accept() out of system resource" if err in (EMFILE, ENFILE, ENOBUFS, ENOMEM) else "socket.accept() failed",
                "exception": os_error(err),
                "socket": self.sock,
            })
        finally:
            if self.ctx is not None:
                PyContext_Exit(self.ctx)
        if err in (EBADF, EINVAL, ENOTSOCK, EOPNOTSUPP):
            # Fatal descriptor error: stop accepting permanently to prevent
            # a 100% CPU busy loop.
            self.paused = True
            if not core.uring and self.armed and core.epfd >= 0:
                epoll_ctl(core.epfd, EPOLL_CTL_DEL, self.fd, NULL)
                self.armed = False
            return
        if not self.paused:
            # Same policy as asyncio: stop accepting for a second on resource
            # or persistent errors.
            self.paused = True
            if not core.uring and self.armed and core.epfd >= 0:
                epoll_ctl(core.epfd, EPOLL_CTL_DEL, self.fd, NULL)
                self.armed = False
            core.loop.call_later(1.0, self._rearm, context=self.ctx)

    cdef _on_accept_cqe(self, int res, unsigned flags):
        cdef bint more = (flags & LL_CQE_F_MORE) != 0
        cdef bint in_a_row
        if not more:
            self.armed = False
            self.accept_unsent = False
        try:
            if res >= 0:
                if self.closed:
                    c_close(res)
                else:
                    in_a_row = self.core.turns - self.last_turn <= 1
                    self.last_turn = self.core.turns
                    self.core._accepted(self, res, &self.accept_buf.peer, self.accept_buf.peer_len)
                    if in_a_row and not self.closed and not self.core.closed:
                        # Connections come faster than turns: take all that
                        # wait. Before the next accept is queued, which uses
                        # `accept_buf` too.
                        self._accept_waiting(1)
            else:
                self._accept_error(-res)
        finally:
            # Also when a callback raised (Ctrl-C): an accept that has ended
            # must be armed again, or the listener released.
            if self.closed:
                if not self.armed:
                    self._release()
            elif not more:
                self._arm()  # unless backing off (paused)

    cdef _on_epoll(self):
        self._accept_waiting(0)

    cdef _accept_waiting(self, int taken):
        """Accept the connections that wait, `taken` of which this turn already
        has: a turn can be long, and each of them would wait for its own."""
        cdef int i, fd, err, limit
        cdef pollfd more
        cdef sockaddr_storage peer
        cdef socklen_t peer_len
        if self.backlog <= 0:
            limit = 1
        elif self.backlog > ACCEPT_BATCH_MAX:
            limit = ACCEPT_BATCH_MAX
        else:
            limit = self.backlog
        for i in range(taken, limit):
            if i == 1:
                # Mostly one connection waits. Ask before the second accept4():
                # on an empty queue it costs three times as much, because the
                # kernel makes a socket and a file before it looks.
                more.fd = self.fd
                more.events = POLLIN
                if c_poll(&more, 1, 0) == 0:
                    return
            peer_len = sizeof(peer)
            fd = c_accept4(self.fd, <sockaddr *>&peer, &peer_len, SOCK_NONBLOCK | SOCK_CLOEXEC)
            if fd < 0:
                err = errno
                if err == ECONNABORTED or err == EINTR:
                    continue
                self._accept_error(err)
                return
            self.core._accepted(self, fd, &peer, peer_len)
            if self.closed or self.core.closed:
                return

    cdef _close(self):
        """Stop accepting and close the listening socket."""
        cdef Core core = self.core
        if self.closed:
            return
        self.closed = True
        self.factory = None
        self.server = None
        core._fd_del(self.fd, self)
        if core.uring and self.armed and not core.closed:
            ll_prep_cancel(&core.ring, ud_of(self, OP_ACCEPT), OP_IGNORE)
            # The armed accept holds the listening socket open: hand the
            # cancel (and everything queued before it) to the kernel now, so
            # the address is free as soon as the socket is closed.
            if ll_submit_all(&core.ring) == 0:
                self._let_go(True)
            else:
                # The kernel has not taken every queued request (this is not
                # the ring's thread, or completions overflowed), and one may
                # name this descriptor: keep it open until the accept's final
                # completion, or until the ring goes.
                self.close_late = True
            return  # released at the accept's final completion
        if not core.uring and self.armed and core.epfd >= 0:
            epoll_ctl(core.epfd, EPOLL_CTL_DEL, self.fd, NULL)
        self.armed = False
        self.accept_unsent = False
        self._let_go(True)
        self._release()

    cdef _abandon(self):
        """Forked child only: forget the listener without touching Core.live."""
        self.closed = True
        self.armed = False
        self.accept_unsent = False
        self._let_go(self.close_late)
        self.sock = None
        self.ctx = None

    cdef _let_go(self, bint close):
        if self.sock_held:
            self.sock_held = False
            try:
                let_go_socket(self.sock, close)
            except OSError:
                pass

    cdef _release(self):
        """No request names the descriptor any more: forget the listener."""
        self._let_go(self.close_late)
        self.sock = None
        self.ctx = None
        self.core.live.discard(self)


cdef int numeric_host(object host, int family, void *binary) except -1:
    """The family of a numeric address and the address itself (up to 16
    bytes), or 0: it is a name, or has a scope ("%"), or is no address."""
    cdef bytes text
    cdef const char *s
    cdef Py_ssize_t slen = 0
    if PyUnicode_CheckExact(host):
        if not PyUnicode_IS_ASCII(host):
            return 0
        s = PyUnicode_AsUTF8AndSize(host, &slen)
        if s == NULL or slen == 0 or slen >= INET6_ADDRSTRLEN or memchr(s, 0, <size_t>slen) != NULL:
            return 0
        if (family == AF_UNSPEC or family == AF_INET) and inet_pton(AF_INET, s, binary) == 1:
            return AF_INET
        if (family == AF_UNSPEC or family == AF_INET6) and inet_pton(AF_INET6, s, binary) == 1:
            return AF_INET6
        return 0
    try:
        text = host.encode()
    except (AttributeError, UnicodeError):
        return 0
    if b"\0" in text:
        return 0
    if (family == AF_UNSPEC or family == AF_INET) and inet_pton(AF_INET, text, binary) == 1:
        return AF_INET
    if (family == AF_UNSPEC or family == AF_INET6) and inet_pton(AF_INET6, text, binary) == 1:
        return AF_INET6
    return 0


cdef inline bint _same_addr(object a, object b) noexcept:
    """Exact-type tuple equality against a previously validated address tuple
    (no Python __eq__, no float/bool coercion)."""
    cdef Py_ssize_t n, i
    cdef object a0, b0, ai, bi
    cdef long va, vb
    cdef int ov, ov2
    if b is None or type(a) is not tuple:
        return False
    n = PyTuple_GET_SIZE(a)
    if n != PyTuple_GET_SIZE(b) or n < 2:
        return False
    a0 = <object>PyTuple_GET_ITEM(a, 0)
    b0 = <object>PyTuple_GET_ITEM(b, 0)
    if not PyUnicode_CheckExact(a0) or not PyUnicode_CheckExact(b0):
        return False
    if PyUnicode_Compare(a0, b0) != 0:
        return False
    for i in range(1, n):
        ai = <object>PyTuple_GET_ITEM(a, i)
        bi = <object>PyTuple_GET_ITEM(b, i)
        if not PyLong_CheckExact(ai) or not PyLong_CheckExact(bi):
            return False
        ov = 0
        ov2 = 0
        va = PyLong_AsLongAndOverflow(ai, &ov)
        vb = PyLong_AsLongAndOverflow(bi, &ov2)
        if ov != 0 or ov2 != 0 or va != vb:
            return False
    return True


def numeric_addrinfo(host, port, family, type, proto):
    """What getaddrinfo would answer for a numeric address, or None.

    Saves the trip through the thread pool when there is nothing to look up
    (asyncio does the same)."""
    cdef char binary[16]
    cdef int af
    if (isinstance(host, str) and "\0" in host) or (isinstance(host, bytes) and b"\0" in host):
        # getaddrinfo() would take the part before the NUL: another host than
        # the one the program has looked at.
        raise ValueError("embedded null character")
    if host is None or proto not in (0, _TCP, _UDP):
        return None
    if type == _STREAM:
        if proto not in (0, _TCP):
            return None
        proto = _TCP
    elif type == _DGRAM:
        if proto not in (0, _UDP):
            return None
        proto = _UDP
    else:
        return None
    if isinstance(host, bytes):
        try:
            host = host.decode("idna")
        except UnicodeError:
            return None
    af = numeric_host(host, family, binary)
    if af == 0:
        return None
    if port is None or port == "" or port == b"":
        port = 0
    elif isinstance(port, bool) or not isinstance(port, (int, str, bytes)):
        return None
    else:
        if isinstance(port, (str, bytes)) and port.strip() != port:
            return None
        try:
            port = int(port)
        except (TypeError, ValueError):
            return None  # a service name
    if af == AF_INET6:
        return _socket.AF_INET6, type, proto, "", (host, port, 0, 0)
    return _socket.AF_INET, type, proto, "", (host, port)


cdef class DatagramIO:
    """The common case of `extras.DatagramTransport`'s two system calls, for
    an IPv4 or IPv6 socket. What is not common stays there, in Python."""

    cdef Core core
    cdef int fd
    cdef int family
    cdef bint connected
    # The address used last, as an object and for the kernel: most sockets talk
    # to one peer many times in a row. One pair for each direction. What
    # recvfrom() reports must be our own spelling, never the one a program
    # passed to sendto() ("0::1"): programs look peers up by it.
    cdef object from_addr
    cdef sockaddr_in6 from_raw
    cdef socklen_t from_len
    cdef object to_addr
    cdef sockaddr_in6 to_raw
    cdef socklen_t to_len

    def __cinit__(self, Core core not None, int fd, int family, bint connected):
        self.core = core
        self.fd = fd
        self.family = family
        self.connected = connected

    def recvfrom(self):
        """`(data, address)`, or None if there is nothing to read."""
        cdef sockaddr_in6 raw
        cdef socklen_t raw_len = sizeof(raw)
        cdef char *buf
        cdef ssize_t n
        cdef int family
        if not owned(self.core):
            return self.core._claimed_call(DatagramIO.recvfrom, (self,))
        buf = self.core._scratch()
        memset(&raw, 0, sizeof(raw))
        n = c_recvfrom(self.fd, buf, SCRATCH_SIZE, MSG_DONTWAIT, <sockaddr *>&raw, &raw_len)
        if n < 0:
            if errno == EAGAIN or errno == EINTR:
                return None
            raise os_error(errno)
        if raw_len > sizeof(raw):
            raw_len = sizeof(raw)
        if self.from_addr is None or raw_len != self.from_len or (raw_len > 0 and memcmp(&raw, &self.from_raw, raw_len)):
            if raw_len < sizeof(unsigned short):
                self.from_addr = ''
            else:
                family = (<sockaddr *><void *>&raw).sa_family
                if (family == AF_INET and raw_len < sizeof(sockaddr_in)) or (family == AF_INET6 and raw_len < sizeof(sockaddr_in6)):
                    self.from_addr = ''
                else:
                    self.from_addr = address_of(&raw)
            memset(&self.from_raw, 0, sizeof(self.from_raw))
            if raw_len > 0:
                memcpy(&self.from_raw, &raw, raw_len)
            self.from_len = raw_len
        return PyBytes_FromStringAndSize(buf, n), self.from_addr

    def sendto(self, data, addr):
        """Send one datagram. False, and nothing done, if this is not the
        common case or the socket takes no more for now."""
        cdef ssize_t n
        cdef const sockaddr_in6 *raw = &self.to_raw
        cdef socklen_t raw_len
        if not PyBytes_CheckExact(data) or not owned(self.core):
            return False
        if self.connected:
            if addr is not None:
                return False
            n = c_send(self.fd, PyBytes_AS_STRING(data), PyBytes_GET_SIZE(data), MSG_NOSIGNAL | MSG_DONTWAIT)
        else:
            if addr is None:
                return False
            if addr is self.from_addr or _same_addr(addr, self.from_addr):  # an answer
                raw = &self.from_raw
                raw_len = self.from_len
            elif addr is self.to_addr or _same_addr(addr, self.to_addr) or self._parse(addr):
                raw_len = self.to_len
            else:
                return False
            n = c_sendto(self.fd, PyBytes_AS_STRING(data), PyBytes_GET_SIZE(data), MSG_NOSIGNAL | MSG_DONTWAIT,
                         <const sockaddr *>raw, raw_len)
        if n < 0:
            if errno == EAGAIN or errno == EINTR:
                return False
            raise os_error(errno)
        return True

    cdef bint _parse(self, addr) except -1:
        """Take over a numeric address, as datagram_received() gets it:
        `(host, port)`, for IPv6 with flow info and scope. Everything else
        (names, left out fields, mistakes) is for the socket module."""
        cdef sockaddr_in6 raw
        cdef sockaddr_in *a4 = <sockaddr_in *><void *>&raw
        cdef bint six = self.family == AF_INET6
        cdef object item
        cdef long port, flow = 0, scope = 0
        cdef int ov = 0
        if type(addr) is not tuple or PyTuple_GET_SIZE(addr) != (4 if six else 2):
            return False
        item = <object>PyTuple_GET_ITEM(addr, 1)
        if not PyLong_CheckExact(item):
            return False
        port = PyLong_AsLongAndOverflow(item, &ov)
        if ov != 0 or not 0 <= port <= 65535:
            return False
        if six:
            item = <object>PyTuple_GET_ITEM(addr, 2)
            if not PyLong_CheckExact(item):
                return False
            flow = PyLong_AsLongAndOverflow(item, &ov)
            if ov != 0 or not 0 <= flow <= 65535:
                return False
            item = <object>PyTuple_GET_ITEM(addr, 3)
            if not PyLong_CheckExact(item):
                return False
            scope = PyLong_AsLongAndOverflow(item, &ov)
            if ov != 0 or not 0 <= scope <= 65535:
                return False
        memset(&raw, 0, sizeof(raw))
        if not numeric_host(<object>PyTuple_GET_ITEM(addr, 0), self.family, &raw.sin6_addr if six else <void *>&a4.sin_addr):
            return False
        # The port is in the same place in both.
        (<sockaddr *><void *>&raw).sa_family = self.family
        raw.sin6_port = htons(<unsigned short>port)
        if six:
            raw.sin6_flowinfo = htonl(<uint32_t>flow)
            raw.sin6_scope_id = <uint32_t>scope
        self.to_raw = raw
        self.to_len = sizeof(raw) if six else sizeof(sockaddr_in)
        self.to_addr = addr
        return True


cdef inline double monotonic() noexcept nogil:
    cdef timespec ts
    clock_gettime(CLOCK_MONOTONIC, &ts)
    return <double>ts.tv_sec + <double>ts.tv_nsec * 1e-9


cdef int uring_available = -1


cdef int _ring_options(ll_ring *ring) except -1:
    """Settings read when a ring is set up. RINGLOOP_IOWAIT=1: the loop's
    waits are counted as I/O wait, as before Linux 6.15 (the kernel's
    iowait accounting also drives the CPU frequency boost after a wait)."""
    if os.environ.get("RINGLOOP_IOWAIT") == "1":
        ring.enter_wait_flags = 0
    return 0


cdef bint _uring_available():
    """Whether this process can create a ring at all (asked once)."""
    cdef ll_ring probe
    cdef int avail = ll_load_int_relaxed(&uring_available)
    if avail < 0:
        if ll_ring_init(&probe, 8, 8, 4096) == 0:
            ll_ring_close(&probe)
            avail = 1
        else:
            avail = 0
        ll_store_int_relaxed(&uring_available, avail)
    return avail == 1


def uring_probe():
    """Try to set up a ring like a loop's, and drop it again. Returns None
    if that works, else `(errno, step)`: why loops on this system (as this
    user, with these limits) use epoll."""
    cdef ll_ring probe
    cdef int rc = ll_ring_init(&probe, RING_ENTRIES, RECV_BUFS, RECV_BUF_SIZE)
    if rc == 0:
        ll_ring_close(&probe)
        return None
    return -rc, ll_last_init_step().decode()


cdef int warned_no_ring_memory = 0


cdef _warn_no_ring_memory():
    if ll_swap_int(&warned_no_ring_memory, 1):
        return
    logging.getLogger("ringloop").warning(
        "io_uring_setup failed with ENOMEM (on some kernels ring memory counts against "
        "RLIMIT_MEMLOCK unless the process has CAP_IPC_LOCK); this loop uses epoll instead")


def _made_then_read(Transport t, waiter):
    if not waiter.done():
        waiter.set_result(None)  # schedules the awaiting task's step
    t.loop.call_soon(t._start_reading, context=t.ctx)  # behind that step


cdef class Core:
    cdef ll_ring ring
    cdef readonly bint uring
    cdef int ready             # backend chosen and set up (read atomically by other threads)
    cdef bint closed
    cdef uint64_t owner        # ll_thread_id() that owns the loop now (0: none); see owned()
    cdef int epfd              # add_reader/add_writer fds, wake fd; epoll backend: everything
    cdef int wakefd
    cdef uint64_t wake_tag     # ev.data.u64 for wakefd (gen == 0)
    cdef readonly object loop
    cdef dict watch            # fd -> [reader Handle | None, writer Handle | None, uint32 gen]
    cdef list dirty
    cdef list dirty_spare
    cdef bint send_now         # uring: _flush() calls send() instead of queueing a request (see _flush_dirty)
    cdef list hups             # transports whose "peer closed" poll fired in this run of completions
    cdef list pending_pauses   # uring: transports paused since the last _poll()
    cdef set live
    cdef FdSlot *fd_table      # flat C lookup for fd < FD_TABLE_MAX
    cdef int fd_table_cap
    cdef dict fds_high         # fallback dict for fd >= FD_TABLE_MAX: fd -> (obj, gen)
    cdef uint32_t next_gen
    cdef bint epoll_armed
    cdef bint epoll_ready
    cdef int pwait2            # epoll_pwait2 is usable
    cdef int pid               # the process that created the loop
    cdef uint64_t ring_thread  # ll_thread_token() of the thread that owns the ring
    cdef bint moving           # _bind_thread is draining the old ring: nothing queued now is submitted
    cdef char *scratch
    cdef bytearray tls_buf     # reusable scratch buffer for non-buffered TLS reads
    cdef object tls_mv
    cdef str want
    cdef epoll_event events[MAX_EVENTS]
    cdef OutBuf *pool          # lazily allocated POOL_MAX slots
    cdef int pool_n
    cdef size_t pool_bytes
    cdef readonly unsigned long turns
    cdef readonly unsigned long completions
    cdef readonly unsigned long enobufs_count

    cdef inline uint32_t _alloc_gen(self) noexcept:
        self.next_gen += 1
        if self.next_gen == 0:
            self.next_gen = 1
        return self.next_gen

    cdef uint32_t _fd_set(self, int fd, object obj, uint8_t kind) except 0:
        cdef uint32_t gen = self._alloc_gen()
        cdef int new_cap
        cdef FdSlot *new_tbl
        if fd >= 0 and fd < FD_TABLE_MAX:
            if fd >= self.fd_table_cap:
                new_cap = self.fd_table_cap if self.fd_table_cap > 0 else FD_TABLE_INIT
                while new_cap <= fd:
                    new_cap *= 2
                if new_cap > FD_TABLE_MAX:
                    new_cap = FD_TABLE_MAX
                new_tbl = <FdSlot *>calloc(new_cap, sizeof(FdSlot))
                if new_tbl == NULL:
                    raise MemoryError()
                if self.fd_table != NULL:
                    memcpy(new_tbl, self.fd_table, self.fd_table_cap * sizeof(FdSlot))
                    free(self.fd_table)
                self.fd_table = new_tbl
                self.fd_table_cap = new_cap
            self.fd_table[fd].obj = <PyObject *>obj
            self.fd_table[fd].gen = gen
            self.fd_table[fd].kind = kind
        else:
            self.fds_high[fd] = (obj, gen)
        return gen

    cdef inline object _fd_get(self, int fd):
        cdef PyObject *p
        cdef tuple entry
        if fd >= 0 and fd < self.fd_table_cap:
            p = self.fd_table[fd].obj
            if p != NULL:
                return <object>p
            return None
        if self.fds_high:
            entry = self.fds_high.get(fd)
            if entry is not None:
                return entry[0]
        return None

    cdef inline void _fd_del(self, int fd, object obj) noexcept:
        cdef tuple entry
        if fd >= 0 and fd < self.fd_table_cap:
            if self.fd_table[fd].obj == <PyObject *>obj:
                self.fd_table[fd].obj = NULL
                self.fd_table[fd].gen = 0
                self.fd_table[fd].kind = FD_KIND_NONE
        elif self.fds_high:
            entry = self.fds_high.get(fd)
            if entry is not None and entry[0] is obj:
                del self.fds_high[fd]

    cdef inline void _give(self, OutBuf *b) noexcept:
        """An output buffer has been sent: keep it for the next writer."""
        b.len = b.off = 0
        if b.p == NULL:
            return
        if self.pool == NULL:
            self.pool = <OutBuf *>malloc(POOL_MAX * sizeof(OutBuf))
        if (self.pool == NULL or b.cap > OUT_KEEP or self.pool_n >= POOL_MAX
                or self.pool_bytes + <size_t>b.cap > POOL_BYTES_MAX):
            free(b.p)
        else:
            self.pool[self.pool_n] = b[0]
            self.pool_n += 1
            self.pool_bytes += <size_t>b.cap
        b.p = NULL
        b.cap = 0

    cdef inline void _take(self, OutBuf *b) noexcept:
        """Give an empty transport a pooled output buffer if one is free
        (otherwise leave b.p NULL so out_grow allocates the exact needed size)."""
        if self.pool_n > 0:
            self.pool_n -= 1
            b[0] = self.pool[self.pool_n]
            self.pool_bytes -= <size_t>b.cap

    def __cinit__(self, backend=None):
        cdef epoll_event ev
        self.epfd = -1
        self.wakefd = -1
        self.ring.fd = -1
        self.pwait2 = 0 if os.environ.get("RINGLOOP_EPOLL_PWAIT2") == "0" else 1
        self.pid = getpid()
        self.watch = {}
        self.dirty = []
        self.dirty_spare = []
        self.hups = []
        self.pending_pauses = []
        self.live = set()
        self.fds_high = {}
        cdef object want = (os.environ.get("RINGLOOP_BACKEND") or "auto") if (backend is None or backend == "") else backend
        if not isinstance(want, str) or want not in ("auto", "uring", "epoll"):
            raise ValueError(f"unknown ringloop backend {want!r} (expected 'uring', 'epoll', or 'auto')")
        self.want = <str>want
        self.epfd = epoll_create1(EPOLL_CLOEXEC)
        if self.epfd < 0:
            raise os_error(errno)
        self.wakefd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)
        if self.wakefd < 0:
            raise os_error(errno)
        self.wake_tag = epoll_tag(self.wakefd, 0, False)
        # Edge-triggered: each write wakes the loop once, and nobody has to
        # read the counter back.
        ev.events = EPOLLIN | EPOLLET
        ev.data.u64 = self.wake_tag
        if epoll_ctl(self.epfd, EPOLL_CTL_ADD, self.wakefd, &ev) < 0:
            raise os_error(errno)

    def __dealloc__(self):
        if self.ring.fd >= 0:
            ll_ring_close(&self.ring)
        if self.scratch != NULL:
            free(self.scratch)
        if self.fd_table != NULL:
            free(self.fd_table)
        if self.pool != NULL:
            while self.pool_n > 0:
                self.pool_n -= 1
                free(self.pool[self.pool_n].p)
            free(self.pool)
        if self.epfd >= 0:
            c_close(self.epfd)
        if self.wakefd >= 0:
            c_close(self.wakefd)

    def on_owner_thread(self):
        """This thread owns the loop: it runs it, or holds it for a call."""
        return owned(self)

    def run_owned(self, func, *args):
        """Run `func(*args)` as the loop's owner: directly on the owning
        thread, else holding the loop for the call. For Python code that
        changes several things the loop owns, so that a call from the wrong
        thread fails before it has changed anything."""
        if owned(self):
            return func(*args)
        return self._claimed_call(func, args)

    def run_owned_or_schedule(self, func):
        """For close() and abort() from a thread that does not own the loop:
        run `func()` holding the loop if nobody runs it, else let the loop's
        thread run it soon."""
        cdef uint64_t me = ll_thread_id()
        if owned(self):
            return func()
        if ll_cas_u64(&self.owner, 0, me):
            try:
                return func()
            finally:
                ll_store_u64(&self.owner, 0)
        try:
            self.loop.call_soon_threadsafe(func)
        except RuntimeError:
            pass  # the loop was closed meanwhile, and everything with it

    cdef object _claimed_call(self, object func, tuple args):
        """Run `func(*args)` holding the loop, for a thread that does not own
        it: allowed only while no other thread does (the loop is not running,
        and no other call is in progress)."""
        cdef uint64_t me = ll_thread_id()
        if not ll_cas_u64(&self.owner, 0, me):
            raise RuntimeError(WRONG_THREAD)
        try:
            return func(*args)
        finally:
            ll_store_u64(&self.owner, 0)

    cdef int _ensure(self) except -1:
        """Pick the backend when the first socket (or a question about the
        backend) needs it, on the thread that owns the loop then."""
        cdef int rc
        if self.ready:
            return 0
        if self.closed:
            raise RuntimeError("Event loop is closed")
        if self.want != "epoll":
            rc = ll_ring_init(&self.ring, RING_ENTRIES, RECV_BUFS, RECV_BUF_SIZE)
            if rc == 0:
                _ring_options(&self.ring)
                self.uring = True
                self.ring_thread = ll_thread_token()
            elif self.want == "uring":
                step = ll_last_init_step().decode("utf-8", "replace")
                raise OSError(-rc, f"{step}: {strerror(-rc).decode('utf-8', 'replace')}")
            elif rc == -ENOMEM:
                # Not "the kernel has no io_uring" but "this process may not
                # have another ring": worth saying, once.
                _warn_no_ring_memory()
        if not self.uring:
            self.scratch = <char *>malloc(SCRATCH_SIZE)
            if self.scratch == NULL:
                raise MemoryError()
        ll_store_int(&self.ready, 1)
        return 0

    cdef char *_scratch(self) except NULL:
        """The read buffer all recv() calls of the loop share, made on first use."""
        if self.scratch == NULL:
            self.scratch = <char *>malloc(SCRATCH_SIZE)
            if self.scratch == NULL:
                raise MemoryError()
        return self.scratch

    def _choose_backend(self):
        self._ensure()

    @property
    def backend(self):
        if not ll_load_int(&self.ready):
            if owned(self):
                self._ensure()
            else:
                try:
                    self._claimed_call(Core._choose_backend, (self,))
                except RuntimeError:
                    # Another thread runs the loop and it has opened no
                    # socket yet (the ring belongs to that thread, so it
                    # cannot be made here): say what it will be.
                    if self.want == "epoll":
                        return "epoll"
                    return "uring" if self.want == "uring" or _uring_available() else "epoll"
        return "uring" if self.uring else "epoll"

    def live_count(self):
        """Transports and listeners the core still holds (0 when idle)."""
        return len(self.live)

    def _ring_flags(self):
        """Tests: `(features, waiting, not waiting)` of the ring: the
        IORING_FEAT_* bits the kernel reported, and every io_uring_enter
        flag the loop's own waits and non-waiting turns have passed so far.
        None without a ring."""
        if not self.uring or self.ring.fd < 0:
            return None
        return self.ring.features, self.ring.seen_wait_flags, self.ring.seen_nowait_flags

    def _ring_enters(self):
        """Tests: how many io_uring_enter calls the ring has made."""
        return self.ring.enters

    cdef inline void _submit_now(self) noexcept:
        """Hand queued requests to the kernel without waiting for the turn
        (the kernel refuses if this is not the ring's thread)."""
        if self.uring and self.ring.fd >= 0:
            ll_submit_all(&self.ring)

    cdef _settle(self):
        """The loop is stopping. Send what the last turn wrote and finish
        what it closed, as if the loop took one more look at its sockets:
        under asyncio a write reaches the socket and a closed transport's
        socket is closed without another iteration, and the loop may not run
        again for a while (or ever)."""
        if self.closed or not self.ready:
            return
        self._flush_dirty()
        if self.uring and not self.closed:  # closed: resume_writing() forked, this is the child
            # The cancels of closed transports go to the kernel, their
            # completions come back, and the sockets close (_maybe_release).
            ll_submit_all(&self.ring)
            self._run_completions()

    cdef int _bind_thread(self) except -1:
        """Called when the loop starts running. An io_uring ring belongs to
        the thread that created it (SINGLE_ISSUER); if the loop now runs on
        another thread, replace the ring and arm everything again on it."""
        cdef Transport t
        cdef Listener l
        cdef int rc
        cdef list moved
        cdef ll_ring fresh
        if not self.uring or self.closed:
            return 0
        if ll_thread_token() == self.ring_thread:
            return 0
        # Completions the old thread left unread (a submit in the middle of
        # its last turn can post some): their input is already off the
        # sockets, so run them before the ring goes. Reading the completion
        # queue is not tied to a thread; what the handlers queue on the old
        # ring is dropped and armed again below.
        self.moving = True
        try:
            self._run_completions()
        except BaseException:
            # The move is off (Ctrl-C in a callback): what the drain queued
            # on the old ring may yet be submitted by its own thread.
            self._forget_unsent()
            raise
        finally:
            self.moving = False
        if self.closed:
            return 0
        moved = list(self.live)
        for obj in moved:
            t = <Transport>obj if type(obj) is Transport else None
            if t is not None and t.send_inflight and not t.send_unsent:
                # How much of that send the kernel has done is only known to
                # the old ring, and freeing t.fly while the old ring tears
                # down asynchronously would cause a kernel use-after-free.
                self._forget_unsent()
                raise RuntimeError(
                    "this loop was last run on another thread and still has output in "
                    "flight there; it cannot move to this thread yet")
        # The new ring first: if it cannot be had, the loop keeps the old one
        # (and its thread) instead of being left without a ring.
        rc = ll_ring_init(&fresh, RING_ENTRIES, RECV_BUFS, RECV_BUF_SIZE)
        if rc < 0:
            self._forget_unsent()
            step = ll_last_init_step().decode("utf-8", "replace")
            raise OSError(-rc, f"{step}: {strerror(-rc).decode('utf-8', 'replace')}")
        # Nothing queued on the old ring will be submitted: from here on no
        # request names any descriptor, so held ones can be closed.
        ll_ring_close(&self.ring)
        self.ring = fresh
        _ring_options(&self.ring)
        self.ring_thread = ll_thread_token()
        self.epoll_armed = False
        self.epoll_ready = False
        for obj in moved:
            if type(obj) is Transport:
                t = <Transport>obj
                t.ops = 0
                t.recv_armed = False
                t.rpoll_armed = False
                t.cancel_sent = False
                t.wpoll_armed = False
                t.hup_armed = False
                if t.send_inflight and (t.closed or not t.send_unsent):
                    # The old ring is torn down in the background and its
                    # send may still read this buffer: freed, never reused.
                    t.send_inflight = False
                    out_free(&t.fly)
                if t.closed:
                    t._maybe_release()
                    continue
                if t.send_inflight:
                    # Queued while the old ring was being drained and never
                    # handed to the kernel: queue it again here.
                    t.send_unsent = False
                    ll_prep_send(&self.ring, t.fd, t.fly.p + t.fly.off,
                                 t.fly.len - t.fly.off, ud_of(t, OP_SEND))
                    t.ops += 1
                if t.started and not t.closing:
                    if t.eof_in:
                        t._hup_after_eof(0)  # half-closed: watch the other half again
                    else:
                        t._arm_hup()
                if t.started and t.reading and not t.closing:
                    t._arm_recv()
                if t.wwaiter is not None and t.wwaiter_writable:
                    ll_prep_poll(&self.ring, t.fd, POLLOUT, ud_of(t, OP_WRITABLE))
                    t.wpoll_armed = True
                    t.ops += 1
            else:
                l = <Listener>obj
                if l.armed and not l.accept_unsent:
                    # An OP_ACCEPT was submitted to the old ring, which tears down
                    # asynchronously: detach its buffer without free() to prevent kernel UAF.
                    l.accept_buf = NULL
                l.armed = False
                l.accept_unsent = False
                if l.closed:
                    l._release()
                else:
                    l._arm()
        return 0

    cdef _forget_unsent(self):
        for obj in self.live:
            if type(obj) is Transport:
                (<Transport>obj).send_unsent = False
            else:
                (<Listener>obj).accept_unsent = False

    def _test_spill(self, unsigned sqes, unsigned fail_submits):
        """Tests only: queue `sqes` no-op requests while the kernel "refuses"
        the next `fail_submits` mid-turn submits. Returns how many requests
        have ever taken the spill path."""
        cdef unsigned i
        if not owned(self):
            return self._claimed_call(Core._test_spill, (self, sqes, fail_submits))
        self._ensure()
        if not self.uring:
            return 0
        self.ring.test_fail_submits = fail_submits
        for i in range(sqes):
            ll_prep_nop(&self.ring, OP_IGNORE)
        return self.ring.spilled

    cdef inline void _wake(self) noexcept:
        """Interrupt a blocked poll(). The caller holds the loop's queue lock,
        which keeps the eventfd open (see LoopCore._post)."""
        cdef uint64_t one = 1
        if self.wakefd >= 0:
            if c_write(self.wakefd, &one, sizeof(one)) < 0:
                pass  # EAGAIN: the counter is at its maximum, the loop will wake

    cdef _close(self):
        """Close everything (the loop owns the core; see LoopCore._close_core)."""
        cdef Transport t
        cdef Listener l
        cdef int inflight_ops = 0
        if self.closed:
            return
        self.closed = True
        if self.uring and self.ring.fd >= 0:
            if self.ring_thread == ll_thread_token():
                # Cancel everything and let the kernel finish it now. A request
                # holds its socket open: without this a listening address stays
                # taken, and peers see no end, until the kernel has torn the ring
                # down in the background (tens of milliseconds).
                ll_prep_cancel_everything(&self.ring, OP_IGNORE)
                ll_submit_all(&self.ring)
                for obj in self.live:
                    if type(obj) is Transport:
                        if (<Transport>obj).send_inflight and not (<Transport>obj).send_unsent:
                            inflight_ops += 1
                    elif (<Listener>obj).armed and not (<Listener>obj).accept_unsent:
                        inflight_ops += 1
            self._close_reap(&inflight_ops)
        for obj in list(self.live):
            if type(obj) is Transport:
                t = <Transport>obj
                ll_store_int_relaxed(&t.closed, 1)
                ll_store_int_relaxed(&t.closing, 1)
                t.lost_scheduled = True
                t.sendfile_active = False
                if t.eof_again is not None:
                    (<Handle>t.eof_again).cancel()
                    t.eof_again = None
                # get_protocol() and get_extra_info() may run on another thread.
                with cython.critical_section(t):
                    protocol, t.protocol = t.protocol, None
                    extra, t.extra = t.extra, None
                protocol = extra = None
                t.tls_proto = None
                t.p_get_buffer = t.p_buffer_updated = t.p_data_received = None
                t.server = None
                t.wwaiter = None
                t.stash = None
                t.ctx = None
                out_free(&t.cur)
                if t.send_inflight and not t.send_unsent:
                    # An OP_SEND was not reaped (cross-thread close or reap
                    # timeout): detach t.fly without free() to prevent kernel UAF.
                    t.fly.p = NULL
                    t.fly.len = t.fly.off = t.fly.cap = 0
                    t.send_inflight = False
                else:
                    out_free(&t.fly)
                t._sync_buffered()
                t._close_fd()
            else:
                l = <Listener>obj
                if l.armed and not l.accept_unsent:
                    # An OP_ACCEPT was not reaped (cross-thread close or reap
                    # timeout): detach accept_buf without free() to prevent kernel UAF.
                    l.accept_buf = NULL
                if not l.closed:
                    l.closed = True
                    l.factory = None
                    l.server = None
                    l.ctx = None
                    l.armed = False
                    l.accept_unsent = False
                    self._fd_del(l.fd, l)
                    if l.sock is not None:
                        try:
                            l.sock.close()
                        except OSError:
                            pass
                l._release()
        if self.ring.fd >= 0:
            ll_ring_close(&self.ring)
        self._forget_everything()
        if not ll_load_int(&self.ready):
            self.uring = (self.want == "uring")
            ll_store_int(&self.ready, 1)

    cdef void _close_reap(self, int *inflight_ops) noexcept:
        """Closing on the ring's thread: close any last-moment accepted fds
        and wait briefly for in-flight OP_SEND and OP_ACCEPT requests to finish
        before freeing their buffers."""
        cdef ll_ring *ring = &self.ring
        cdef unsigned head, tail
        cdef ll_cqe *cqe
        cdef int op, rc
        cdef double deadline = monotonic() + 0.1
        cdef double rem
        cdef Transport t
        cdef Listener l
        while True:
            head = ll_cq_head(ring)
            tail = ll_cq_tail(ring)
            while head != tail:
                cqe = ll_cqe_at(ring, head)
                op = <int>(cqe.user_data & OP_MASK)
                if op == OP_ACCEPT:
                    l = <Listener><void *><uintptr_t>(cqe.user_data & ~<uint64_t>OP_MASK)
                    if cqe.res >= 0:
                        c_close(cqe.res)
                    if l.armed and not (cqe.flags & LL_CQE_F_MORE):
                        l.armed = False
                        if not l.accept_unsent and inflight_ops[0] > 0:
                            inflight_ops[0] -= 1
                elif op == OP_SEND:
                    t = <Transport><void *><uintptr_t>(cqe.user_data & ~<uint64_t>OP_MASK)
                    if t.send_inflight:
                        t.send_inflight = False
                        if not t.send_unsent and inflight_ops[0] > 0:
                            inflight_ops[0] -= 1
                head += 1
            ll_cq_advance(ring, head)
            if inflight_ops[0] <= 0 or ll_unsubmitted(ring) != 0:
                break
            rem = deadline - monotonic()
            if rem <= 0:
                break
            with nogil:
                rc = ll_submit_and_wait(ring, 1, <int64_t>(rem * 1e9))
            if rc < 0:
                break
            if rc == 0 and ll_cq_head(ring) == ll_cq_tail(ring):
                break

    cdef void _forget_everything(self) noexcept:
        self.live.clear()
        if self.fd_table != NULL:
            memset(self.fd_table, 0, self.fd_table_cap * sizeof(FdSlot))
        self.fds_high.clear()
        self.dirty.clear()
        self.dirty_spare.clear()
        self.hups.clear()
        self.pending_pauses.clear()
        self.watch.clear()
        self.tls_mv = None
        self.tls_buf = None
        if not ll_load_int(&self.ready):
            self.uring = (self.want == "uring")
            ll_store_int(&self.ready, 1)
        if self.epfd >= 0:
            c_close(self.epfd)
            self.epfd = -1
        if self.wakefd >= 0:
            c_close(self.wakefd)
            self.wakefd = -1

    cdef _abandon(self):
        """In a forked child: the ring and the epoll set are the parent's.
        Drop this process's references to them without a word to the kernel
        (a request queued here would land in the parent's submission queue,
        an epoll_ctl would change the parent's set), close this process's
        copies of the connections, and leave the loop closed. Listening
        sockets stay with their owners: a child may serve on them with a
        loop of its own."""
        cdef Transport t
        cdef Listener l
        if self.closed:
            return
        self.closed = True
        ll_store_u64(&self.owner, 0)
        if self.ring.fd >= 0:
            ll_ring_abandon(&self.ring)  # drop fd; skip munmap for MADV_DONTFORK regions
        if self.epfd >= 0:
            c_close(self.epfd)
            self.epfd = -1
        if self.wakefd >= 0:
            c_close(self.wakefd)
            self.wakefd = -1
        for obj in list(self.live):
            if type(obj) is Transport:
                t = <Transport>obj
                ll_store_int_relaxed(&t.closed, 1)
                ll_store_int_relaxed(&t.closing, 1)
                t.lost_scheduled = True
                t._abandon_fd()
            else:
                l = <Listener>obj
                l._abandon()
        if self.fd_table != NULL:
            memset(self.fd_table, 0, self.fd_table_cap * sizeof(FdSlot))
        # Rebind containers instead of .clear() (on 3.14t a dead parent thread
        # may have held a container's ob_mutex at fork()).
        self.live = set()
        self.fds_high = {}
        self.dirty = []
        self.dirty_spare = []
        self.hups = []
        self.pending_pauses = []
        self.watch = {}
        self.tls_mv = None
        self.tls_buf = None
        if not ll_load_int(&self.ready):
            self.uring = (self.want == "uring")
            ll_store_int(&self.ready, 1)

    # -- add_reader / add_writer ----------------------------------------------

    cdef int _watch_sync(self, int fd, uint32_t gen, bint reading, bint writing,
                         bint known, bint allow_add) except -1:
        """Make the epoll registration of `fd` match. `known`: it is
        registered already (MOD), else it is new (ADD)."""
        cdef epoll_event ev
        cdef int err
        ev.events = 0
        ev.data.u64 = epoll_tag(fd, gen, True)
        if reading:
            ev.events |= EPOLLIN
        if writing:
            ev.events |= EPOLLOUT
        if ev.events == 0:
            epoll_ctl(self.epfd, EPOLL_CTL_DEL, fd, NULL)  # EBADF: closed by its owner already
            return 0
        if known:
            if epoll_ctl(self.epfd, EPOLL_CTL_MOD, fd, &ev) == 0:
                return 0
            err = errno
            if allow_add:
                # ENOENT: the descriptor was closed (dropping its registration)
                # and the number reused.
                if err == ENOENT and epoll_ctl(self.epfd, EPOLL_CTL_ADD, fd, &ev) == 0:
                    return 0
                err = errno
            elif err == EBADF or err == ENOENT or err == EPERM:
                # Removing one half of a watch on a closed or reused fd:
                # never ADD a stale watch onto an unrelated file.
                return 0
            raise os_error(err)
        else:
            if epoll_ctl(self.epfd, EPOLL_CTL_ADD, fd, &ev) == 0:
                return 0
            if errno == EEXIST and epoll_ctl(self.epfd, EPOLL_CTL_MOD, fd, &ev) == 0:
                return 0
            raise os_error(errno)

    def _watch_handle(self, int fd, int slot):
        ent = self.watch.get(fd)
        return ent[slot] if ent is not None else None

    cdef _watch_add(self, int fd, int slot, Handle handle):
        cdef list ent = self.watch.get(fd)
        cdef Handle old
        cdef uint32_t gen
        if self.closed:
            raise RuntimeError("Event loop is closed")
        if fd == self.wakefd or fd == self.epfd or (self.uring and fd == self.ring.fd):
            raise RuntimeError(f"File descriptor {fd} is used internally by the event loop")
        holder = self._fd_get(fd)
        if holder is not None:
            # Its own I/O would compete with the callback (and, under epoll,
            # its registration would be overwritten).
            raise RuntimeError(f"File descriptor {fd} is used by a transport or a server ({holder!r})")
        if ent is None:
            gen = self._alloc_gen()
            self._watch_sync(fd, gen, slot == 0, slot == 1, False, True)
            ent = [None, None, gen]
            ent[slot] = handle
            self.watch[fd] = ent
            return
        old = ent[slot]
        gen = self._alloc_gen()
        # Also when a handle is replaced: the descriptor may have been closed
        # under it (which drops its registration) and the number given to a
        # new file since, which is then not registered at all.
        self._watch_sync(fd, gen, slot == 0 or ent[0] is not None, slot == 1 or ent[1] is not None, True, True)
        ent[slot] = handle
        ent[2] = gen
        if old is not None:
            old.cancel()

    cdef bint _watch_remove(self, int fd, int slot) except -1:
        cdef list ent
        cdef Handle old
        cdef uint32_t gen
        if fd == self.wakefd or fd == self.epfd or (self.uring and fd == self.ring.fd):
            return False
        ent = self.watch.get(fd)
        if ent is None or ent[slot] is None:
            return False
        old = ent[slot]
        ent[slot] = None
        gen = <uint32_t>ent[2]
        if ent[0] is None and ent[1] is None:
            del self.watch[fd]
        # Under epoll a transport or listener keeps its own registration in
        # this set, and a watch on a number one of them holds is stale (the
        # descriptor it was for was closed and the number reused) or was
        # overwritten when the transport took the socket: the registration is
        # the transport's, leave it alone. Under io_uring transports have
        # none here, so the registration is the watch's own and must go
        # (left behind, a level-triggered event would fire every turn),
        # unless a half-closed connection's hang-up watch has taken it over
        # (Transport._watch_hangup).
        holder = self._fd_get(fd)
        if not self.closed and (holder is None or (
                self.uring and not (type(holder) is Transport and (<Transport>holder).in_epoll))):
            self._watch_sync(fd, gen, ent[0] is not None, ent[1] is not None, True, False)
        old.cancel()  # last: a finalizer may add or remove watches of this descriptor
        return True

    # -- factories -----------------------------------------------------------

    def make_transport(self, sock, protocol, waiter, extra, server, bint passed=True):
        """A transport over a connected socket. `connection_made`, then the
        first read, then the waiter: the order asyncio uses. `passed`: the
        program knows the socket and might close it (see hold_socket)."""
        cdef Transport t
        cdef int fd
        cdef int one = 1
        cdef sockaddr_storage peer
        cdef socklen_t peer_len = sizeof(peer)
        if not owned(self):
            return self._claimed_call(Core.make_transport, (self, sock, protocol, waiter, extra, server, passed))
        if self.closed:
            raise RuntimeError("Event loop is closed")
        fd = sock.fileno()
        if fd < 0:
            raise ValueError("the socket is closed")
        holder = self._fd_get(fd)
        if holder is not None and not (type(holder) is Transport and (<Transport>holder).closing):
            # As asyncio. The descriptor of a transport that is closing may be
            # taken over (after sock.detach()).
            raise RuntimeError(f"File descriptor {fd} is used by a transport or a server ({holder!r})")
        self._ensure()
        t = Transport.__new__(Transport)
        peer.ss_family = AF_UNSPEC
        if c_getpeername(fd, <sockaddr *>&peer, &peer_len) == 0:
            t._set_peer(&peer, peer_len)
        if peer.ss_family != AF_UNIX:
            # As asyncio, for TCP; other sockets refuse it. (Asking the socket
            # object for its family and type costs more than the call.)
            c_setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one))
        ctx = copy_context()
        made = protocol.connection_made  # asked first: a failure must leave nothing behind
        t._init(self, fd, sock, protocol, dict(extra) if extra else None, server, ctx)
        if passed:
            hold_socket(sock)
            t.sock_held = True
        loop = self.loop
        loop.call_soon(made, t, context=ctx)
        if waiter is None:
            loop.call_soon(t._start_reading, context=ctx)
        else:
            # Whoever awaits the waiter (`create_connection`) resumes before
            # the first data_received(), as under asyncio. Input is delivered
            # from inside the I/O turn, ahead of the callbacks of that turn,
            # so reading starts one turn later: after the waiter's task has
            # had its step.
            loop.call_soon(_made_then_read, t, waiter, context=ctx)
        return t

    def listen(self, factory, sock, sslcontext, server, backlog,
               handshake_timeout, shutdown_timeout):
        cdef Listener l
        cdef int one = 1
        if not owned(self):
            return self._claimed_call(Core.listen, (self, factory, sock, sslcontext, server,
                                                    backlog, handshake_timeout, shutdown_timeout))
        if self.closed:
            raise RuntimeError("Event loop is closed")
        holder = self._fd_get(sock.fileno())
        if holder is not None:
            raise RuntimeError(f"File descriptor {sock.fileno()} is used by a transport or a server ({holder!r})")
        self._ensure()
        l = Listener.__new__(Listener)
        check_aligned(l)
        l.core = self
        l.factory = factory
        l.sock = sock
        l.sslcontext = sslcontext
        l.server = server
        l.backlog = backlog
        l.handshake_timeout = handshake_timeout
        l.shutdown_timeout = shutdown_timeout
        l.fd = sock.fileno()
        l.family = sock.family
        l.socktype = sock.type
        l.proto = sock.proto
        if sock.family in (_socket.AF_INET, _socket.AF_INET6) and sock.type == _socket.SOCK_STREAM:
            # As asyncio sets it on every connection; accepted sockets
            # inherit it from the listening socket, one call for all.
            c_setsockopt(l.fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one))
        l.ctx = copy_context()
        self.live.add(l)
        l.epoll_gen = self._fd_set(l.fd, l, FD_KIND_LISTENER)
        try:
            l._arm()
        except BaseException:
            self._fd_del(l.fd, l)
            self.live.discard(l)
            raise
        hold_socket(sock)
        l.sock_held = True

    def _fd_owned(self, sock):
        """True if `sock`'s descriptor is currently held by a transport or listener."""
        cdef int fd = sock.fileno()
        return fd >= 0 and self._fd_get(fd) is not None

    def unlisten(self, sock, server):
        """Stop accepting on `sock` for `server` and close it (now, or as soon
        as no queued request names its descriptor)."""
        if not owned(self):
            return self._claimed_call(Core.unlisten, (self, sock, server))
        holder = self._fd_get(sock.fileno())
        if type(holder) is Listener and (<Listener>holder).server is server:
            (<Listener>holder)._close()
        elif holder is None:
            sock.close()

    cdef _accepted(self, Listener l, int fd, const void *peer, socklen_t peer_len):
        cdef Transport t = None
        cdef SSLTransport tls
        cdef bint owned_fd = False
        cdef object ctx
        try:
            # Each connection gets its own copy of the server's context, as
            # under asyncio: a variable set by one connection's callbacks is
            # not seen by the next connection.
            ctx = PyContext_Copy(l.ctx)
            PyContext_Enter(ctx)
            try:
                protocol = l.factory()
                if self.closed or l.closed:
                    # The factory forked, and this is the child; or it closed
                    # the server: the connection goes, as under asyncio.
                    c_close(fd)
                    return
                if l.sslcontext is not None:
                    tls = SSLTransport(
                        self.loop, protocol, l.sslcontext, None, True, None,
                        l.handshake_timeout, l.shutdown_timeout, True,
                    )
                    protocol = tls
                t = Transport.__new__(Transport)
                t.family = l.family
                t.socktype = l.socktype
                t.proto = l.proto
                t._set_peer(peer, peer_len)
                t._init(self, fd, None, protocol, None, l.server, ctx)
                owned_fd = True
                t._connection_made_now()
            finally:
                PyContext_Exit(ctx)
        except BaseException as exc:
            if not owned_fd:
                if t is not None:
                    # The transport was not set up (a factory that returned
                    # no protocol): it must not close the descriptor as well.
                    t.fd = -1
                    self.live.discard(t)
                    self._fd_del(fd, t)
                c_close(fd)
            elif t is not None:
                # Also on Ctrl-C in connection_made(): no half-made transport
                # stays behind, open and never read.
                t._force_close(None if isinstance(exc, (SystemExit, KeyboardInterrupt)) else exc)
            if isinstance(exc, (SystemExit, KeyboardInterrupt)):
                raise
            if l.ctx is not None:
                PyContext_Enter(l.ctx)
            try:
                self.loop.call_exception_handler({
                    "message": "Error on transport creation for incoming connection",
                    "exception": exc,
                })
            finally:
                if l.ctx is not None:
                    PyContext_Exit(l.ctx)

    # -- the turn ------------------------------------------------------------

    cdef _flush_dirty(self):
        cdef list dirty = self.dirty
        cdef Transport t
        cdef Py_ssize_t i, n = PyList_GET_SIZE(dirty)
        if n == 0:
            return
        self.dirty = self.dirty_spare
        self.dirty_spare = dirty
        # io_uring: the completion of a queued send ends the wait that
        # follows, for nothing: the loop then enters the kernel a second time
        # to wait for input. When there is only one send and the loop is about
        # to sleep, a plain send() saves that turn. (Not on a connection that
        # closes after it: that turn is needed anyway.)
        self.send_now = self.uring and n == 1 and not PyList_GET_SIZE((<LoopCore>self.loop).ready)
        i = 0
        try:
            while i < n:
                t = <Transport>(<PyListObject *>dirty).ob_item[i]
                i += 1
                if t.proto_paused:
                    t._flush_in_context()  # this may call resume_writing()
                else:
                    t._flush()
        finally:
            self.send_now = False
            if i < n:
                # A callback raised (Ctrl-C in resume_writing): the rest
                # still have output waiting and stay queued.
                self.dirty[0:0] = dirty[i:]
            dirty.clear()

    cdef _cancel_paused(self):
        cdef list paused = self.pending_pauses
        cdef Transport t
        cdef Py_ssize_t i, n = PyList_GET_SIZE(paused)
        try:
            for i in range(n):
                t = <Transport>(<PyListObject *>paused).ob_item[i]
                t.pause_queued = False
                if not t.closed and not t.closing and not t.reading and t.recv_armed and not t.cancel_sent:
                    t._cancel_recv()
        finally:
            paused.clear()

    cdef _poll(self, double timeout):
        """One I/O turn. timeout < 0 waits without limit, 0 does not wait."""
        cdef int64_t ns = -1
        cdef unsigned wait = 1
        cdef int rc
        if self.closed:
            return
        if timeout == 0:
            wait = 0
            ns = 0
        elif timeout > 0:
            if timeout > MAX_WAIT:
                timeout = MAX_WAIT
            ns = <int64_t>(timeout * 1e9) + 1
        self.turns += 1
        if not self.uring:
            # The epoll backend, or no backend yet: a loop that has no socket
            # of its own so far (only callbacks, timers, add_reader/add_writer
            # and the wake-up fd, which live in the epoll set either way)
            # waits here and creates no ring.
            if wait or self.watch or self.live:
                self._epoll_turn(ns)
            # else only the wake-up fd is in the set, and it is for ending a wait.
            return
        if PyList_GET_SIZE(self.pending_pauses):
            self._cancel_paused()
        if not self.epoll_armed:
            ll_prep_poll(&self.ring, self.epfd, POLLIN, OP_EPOLL)
            self.epoll_armed = True
        if wait:
            with nogil:
                rc = ll_submit_and_wait(&self.ring, 1, ns)
        else:
            rc = ll_submit_and_wait(&self.ring, 0, -1)
        if rc < 0:
            if self.ring.broken:
                raise RuntimeError(
                    "io_uring lost a queued submission (out of memory growing the spill buffer); "
                    "this loop cannot continue: close it and create a new one")
            if rc == -EBADR:
                # The kernel had no memory to keep completions the queue
                # had no room for, and dropped them: requests whose end the
                # loop will never see (a send never finishes, a socket is
                # never released). Nothing can recover them.
                raise RuntimeError(
                    "io_uring dropped completions (the kernel ran out of memory); "
                    "this loop cannot continue: close it and create a new one")
            raise os_error(-rc)
        if rc > 0 or wait:
            # A signal may have ended a blocking wait (when SQEs were also
            # submitted, io_uring_enter returns submitted > 0 instead of EINTR):
            # let Python run pending handlers (Ctrl-C raises KeyboardInterrupt).
            PyErr_CheckSignals()
        self._run_completions(MAX_COMPLETIONS)
        if not self.closed and self.epoll_ready:
            self.epoll_ready = False
            self._epoll_turn(0)

    cdef inline bint _has_completions(self) noexcept:
        return self.uring and not self.closed and ll_cq_head(&self.ring) != ll_cq_tail(&self.ring)

    cdef _run_completions(self, unsigned limit=0):
        cdef ll_ring *ring = &self.ring
        cdef unsigned head = ll_cq_head(ring)
        cdef unsigned tail = ll_cq_tail(ring)
        cdef unsigned count = 0
        cdef ll_cqe *cqe
        cdef uint64_t ud
        cdef int res, op
        cdef unsigned flags
        cdef Transport t
        cdef Listener l
        cdef PyObject *ctx
        cdef PyObject *prev
        cdef PyObject *entered = NULL   # context we are inside; we own a reference
        cdef bint debug = ll_load_int_relaxed(&(<LoopCore>self.loop)._debug_flag)
        cdef double t0 = 0.0, dt
        # Consecutive completions that share a context (those of one
        # connection) run inside a single Enter/Exit.
        try:
            while head != tail:
                cqe = ll_cqe_at(ring, head)
                ud = cqe.user_data
                res = cqe.res
                flags = cqe.flags
                head += 1
                ll_cq_advance(ring, head)
                self.completions += 1
                count += 1
                op = <int>(ud & OP_MASK)
                if op == OP_RECV or op == OP_SEND or op == OP_WRITABLE or op == OP_HUP or op == OP_READABLE:
                    t = <Transport><void *><uintptr_t>(ud & ~<uint64_t>OP_MASK)
                    ctx = <PyObject *>t.ctx if t.ctx is not None else NULL
                    if op == OP_RECV or op == OP_READABLE or (op == OP_SEND and t.proto_paused):
                        if ctx != entered:
                            if entered != NULL:
                                prev = entered
                                entered = NULL
                                try:
                                    context_exit(prev)
                                finally:
                                    Py_DECREF(<object>prev)
                            if ctx != NULL:
                                context_enter(ctx)
                                Py_INCREF(<object>ctx)
                                entered = ctx
                    elif entered != NULL and ctx != entered:
                        prev = entered
                        entered = NULL
                        try:
                            context_exit(prev)
                        finally:
                            Py_DECREF(<object>prev)
                    if debug:
                        t0 = monotonic()
                    if op == OP_RECV:
                        t._on_recv(res, flags)
                    elif op == OP_SEND:
                        t._on_send(res)
                    elif op == OP_HUP:
                        t._on_hup(res)
                    elif op == OP_READABLE:
                        t._on_readable()
                    else:
                        t._on_writable()
                    if debug:
                        dt = monotonic() - t0
                        if dt >= (<LoopCore>self.loop).slow_callback_duration:
                            logging.getLogger("asyncio").warning(
                                "Executing %r took %.3f seconds", t, dt)
                elif op == OP_ACCEPT:
                    if entered != NULL:
                        prev = entered
                        entered = NULL
                        try:
                            context_exit(prev)
                        finally:
                            Py_DECREF(<object>prev)
                    l = <Listener><void *><uintptr_t>(ud & ~<uint64_t>OP_MASK)
                    if debug:
                        t0 = monotonic()
                    l._on_accept_cqe(res, flags)
                    if debug:
                        dt = monotonic() - t0
                        if dt >= (<LoopCore>self.loop).slow_callback_duration:
                            logging.getLogger("asyncio").warning(
                                "Executing accept on %r took %.3f seconds", l.sock, dt)
                elif op == OP_EPOLL:
                    self.epoll_armed = False
                    self.epoll_ready = True
                if self.closed:
                    break
                if limit > 0 and count >= limit:
                    break
                if head == tail:
                    tail = ll_cq_tail(ring)
        finally:
            if entered != NULL:
                ctx, entered = entered, NULL
                try:
                    context_exit(ctx)
                finally:
                    Py_DECREF(<object>ctx)
            if not self.closed and PyList_GET_SIZE(self.hups):
                self._after_hups()

    cdef _after_hups(self):
        cdef list hups = self.hups
        cdef Py_ssize_t i, n = PyList_GET_SIZE(hups)
        try:
            for i in range(n):
                (<Transport>(<PyListObject *>hups).ob_item[i])._after_hup()
        finally:
            hups.clear()

    cdef _epoll_turn(self, int64_t ns):
        """epoll_wait on the core's set: native sockets (epoll backend) run
        here; reader/writer callbacks go onto the loop's ready queue."""
        cdef int n, i, fd
        cdef uint32_t ev, gen
        cdef uint64_t ev_u64
        cdef bint is_watch
        cdef object obj
        cdef tuple high_entry
        cdef PyObject *ctx
        cdef PyObject *prev
        cdef PyObject *entered = NULL   # as in _run_completions
        cdef list ent
        cdef Handle h
        cdef dict watch = self.watch
        cdef bint native = not self.uring
        cdef bint debug = ll_load_int_relaxed(&(<LoopCore>self.loop)._debug_flag)
        cdef double t0 = 0.0, dt
        cdef Transport t
        cdef Listener l
        cdef uint8_t kind
        if ns != 0:
            with nogil:
                n = ll_epoll_wait(self.epfd, self.events, MAX_EVENTS, ns, &self.pwait2)
        else:
            n = ll_epoll_wait(self.epfd, self.events, MAX_EVENTS, 0, &self.pwait2)
        if n < 0:
            if errno != EINTR:
                raise os_error(errno)
            # A signal ended the wait: let Python run its handler.
            PyErr_CheckSignals()
            return
        # As in _run_completions: one Enter/Exit for a run of events that
        # share a context.
        try:
            for i in range(n):
                if self.closed:
                    break
                ev_u64 = self.events[i].data.u64
                ev = self.events[i].events
                if ev_u64 == self.wake_tag:
                    continue  # it only had to end the wait
                fd = <int>(ev_u64 & 0x7FFFFFFF)
                is_watch = ((ev_u64 >> 31) & 1) != 0
                gen = <uint32_t>(ev_u64 >> 32)
                if not is_watch:
                    obj = None
                    kind = FD_KIND_NONE
                    if fd >= 0 and fd < self.fd_table_cap:
                        if self.fd_table[fd].gen == gen and self.fd_table[fd].obj != NULL:
                            obj = <object>self.fd_table[fd].obj
                            kind = self.fd_table[fd].kind
                    elif self.fds_high:
                        high_entry = self.fds_high.get(fd)
                        if high_entry is not None and <uint32_t>high_entry[1] == gen:
                            obj = high_entry[0]
                            kind = FD_KIND_TRANSPORT if type(obj) is Transport else FD_KIND_LISTENER
                    if obj is None:
                        continue
                    if not native:
                        # io_uring: a transport is in this set only for its
                        # hang-up watch (_watch_hangup), and then reports only
                        # errors and hang-ups.
                        if kind == FD_KIND_TRANSPORT and (<Transport>obj).in_epoll and (ev & (EPOLLERR | EPOLLHUP)):
                            ev &= EPOLLERR | EPOLLHUP
                        else:
                            continue
                    if kind == FD_KIND_TRANSPORT:
                        t = <Transport>obj
                        ctx = <PyObject *>t.ctx if t.ctx is not None else NULL
                        if ctx != entered:
                            if entered != NULL:
                                prev = entered
                                entered = NULL
                                try:
                                    context_exit(prev)
                                finally:
                                    Py_DECREF(<object>prev)
                            if ctx != NULL:
                                context_enter(ctx)
                                Py_INCREF(<object>ctx)
                                entered = ctx
                        if debug:
                            t0 = monotonic()
                        t._on_epoll(ev)
                        if debug:
                            dt = monotonic() - t0
                            if dt >= (<LoopCore>self.loop).slow_callback_duration:
                                logging.getLogger("asyncio").warning(
                                    "Executing %r took %.3f seconds", t, dt)
                    else:
                        if entered != NULL:
                            prev = entered
                            entered = NULL
                            try:
                                context_exit(prev)
                            finally:
                                Py_DECREF(<object>prev)
                        l = <Listener>obj
                        if debug:
                            t0 = monotonic()
                        l._on_epoll()
                        if debug:
                            dt = monotonic() - t0
                            if dt >= (<LoopCore>self.loop).slow_callback_duration:
                                logging.getLogger("asyncio").warning(
                                    "Executing accept on %r took %.3f seconds", l.sock, dt)
                    continue
                if entered != NULL:
                    prev = entered
                    entered = NULL
                    try:
                        context_exit(prev)
                    finally:
                        Py_DECREF(<object>prev)
                ent = watch.get(fd)
                if ent is None or <uint32_t>ent[2] != gen:
                    continue
                if ev & ~<uint32_t>EPOLLOUT:
                    h = ent[0]
                    if h is not None:
                        if h.cancelled_c():
                            self._watch_remove(fd, 0)
                        else:
                            PyList_Append((<LoopCore>self.loop).ready, h)
                if ev & ~<uint32_t>EPOLLIN:
                    h = ent[1]
                    if h is not None:
                        if h.cancelled_c():
                            self._watch_remove(fd, 1)
                        else:
                            PyList_Append((<LoopCore>self.loop).ready, h)
        finally:
            if entered != NULL:
                ctx, entered = entered, NULL
                try:
                    context_exit(ctx)
                finally:
                    Py_DECREF(<object>ctx)


# -- scheduling ----------------------------------------------------------------

def format_callback(callback, args):
    """`name(arg, ...)` for a handle's repr and error messages. Arguments go
    through reprlib, as in asyncio: bounded in size, and a repr that raises
    cannot break the error report."""
    name = getattr(callback, "__qualname__", None) or getattr(callback, "__name__", None) or reprlib.repr(callback)
    return "{}({})".format(name, ", ".join(reprlib.repr(a) for a in args or ()))


def _extract_stack():
    """The Python stack of the caller, innermost frame last, without source
    lines (they are looked up only if the traceback is printed)."""
    # The innermost Python frame of this thread (this file is Cython and
    # pushes none of its own). There is none when the call comes from a thread
    # that runs no Python code (call_soon_threadsafe passed to
    # start_new_thread, a C library's thread). sys._getframe() cannot be
    # asked then: it raises ValueError up to 3.14, and on 3.15 it raises
    # SystemError or crashes the process.
    cdef PyObject *f = <PyObject *>PyThreadState_GetFrame(PyThreadState_Get())
    if f == NULL:
        return traceback.StackSummary()
    frame = <object>f
    Py_DECREF(frame)  # <object> took its own reference
    stack = traceback.StackSummary.extract(
        traceback.walk_stack(frame), limit=10, lookup_lines=False)
    stack.reverse()
    return stack


def _format_handle(Handle h):
    cb = h._callback
    task = getattr(cb, "__self__", None)
    if isinstance(task, asyncio.Task):
        return repr(task)  # a task step: the task says more than the handle
    return repr(h)


class _HandleClass(asyncio.Handle):
    """Presented as `Handle.__class__` so `isinstance(h, asyncio.Handle)` is True."""

    __slots__ = ()

    def __init__(self, *args, **kwargs):
        raise TypeError("ringloop handles are created by the event loop")


_HandleClass.__name__ = _HandleClass.__qualname__ = "Handle"
_HandleClass.__module__ = "ringloop._core"


class _TimerHandleClass(asyncio.TimerHandle):
    """Presented as `TimerHandle.__class__` so `isinstance(th, asyncio.TimerHandle)` is True."""

    __slots__ = ()

    def __init__(self, *args, **kwargs):
        raise TypeError("ringloop handles are created by the event loop")


_TimerHandleClass.__name__ = _TimerHandleClass.__qualname__ = "TimerHandle"
_TimerHandleClass.__module__ = "ringloop._core"


@cython.freelist(512)
cdef class Handle:
    """What `call_soon` and `call_soon_threadsafe` return.

    The underscore attributes mirror `asyncio.Handle` for tools that look at
    them; they are read-only because the loop runs handles without checking
    them again. `cancel()` may be called from any thread."""

    @property
    def __class__(self):
        return _HandleClass

    cdef object __weakref__
    cdef object callback        # cleared by cancel(): read under the handle's critical section
    cdef tuple args             # likewise
    cdef object context
    cdef object loop
    cdef object source_traceback  # debug mode: where the handle was created
    cdef int cancelled_flag     # atomic

    def __init__(self, *args, **kwargs):
        raise TypeError("ringloop handles are created by the event loop")

    cdef inline bint cancelled_c(self) noexcept:
        return ll_load_int(&self.cancelled_flag) != 0

    cdef bint _cancel_c(self):
        """Mark cancelled and drop the callback. False if it already was."""
        cdef object cb
        cdef tuple args
        with cython.critical_section(self):
            if self.cancelled_flag:
                return False
            ll_store_int(&self.cancelled_flag, 1)
            cb = self.callback
            args = self.args
            self.callback = None
            self.args = None
        return True  # cb and args are released here, outside the section

    @property
    def _callback(self):
        with cython.critical_section(self):
            return self.callback

    @property
    def _args(self):
        with cython.critical_section(self):
            return self.args

    @property
    def _context(self):
        return self.context

    @property
    def _loop(self):
        return self.loop

    @property
    def _cancelled(self):
        return self.cancelled_c()

    @property
    def _source_traceback(self):
        return self.source_traceback

    def get_context(self):
        return self.context

    def cancel(self):
        self._cancel_c()

    def cancelled(self):
        return self.cancelled_c()

    def _repr_info(self):
        cdef object cb
        cdef tuple args
        with cython.critical_section(self):
            cb = self.callback
            args = self.args
        info = [type(self).__name__]
        if self.cancelled_c():
            info.append("cancelled")
        if cb is not None:
            info.append(format_callback(cb, args))
        if self.source_traceback:
            frame = self.source_traceback[len(self.source_traceback) - 1]
            info.append(f"created at {frame[0]}:{frame[1]}")
        return info

    def __repr__(self):
        return "<{}>".format(" ".join(self._repr_info()))

    def _run(self):
        self._run_c()

    cdef _report_exception(self, object exc, object cb, tuple args):
        context = {
            "message": f"Exception in callback {format_callback(cb, args)}",
            "exception": exc,
            "handle": self,
        }
        if self.source_traceback:
            context["source_traceback"] = self.source_traceback
        self.loop.call_exception_handler(context)

    cdef _run_c(self):
        cdef object cb
        cdef tuple args
        cdef object ctx = self.context
        cdef Py_ssize_t n
        if self.loop is None or self.cancelled_c():
            return
        with cython.critical_section(self):
            if self.cancelled_flag:
                return
            cb = self.callback
            args = self.args
        try:
            PyContext_Enter(ctx)
            try:
                n = PyTuple_GET_SIZE(args)
                if n == 1:
                    PyObject_CallOneArg(cb, <object>PyTuple_GET_ITEM(args, 0))
                elif n == 0:
                    PyObject_CallNoArgs(cb)
                else:
                    PyObject_Call(cb, args, NULL)
            finally:
                PyContext_Exit(ctx)
        except (SystemExit, KeyboardInterrupt):
            raise
        except BaseException as exc:
            self._report_exception(exc, cb, args)


cdef class TimerHandle(Handle):
    """What `call_later` and `call_at` return."""

    cdef readonly double _when
    cdef uint64_t seq           # order among timers due at the same time
    cdef Py_ssize_t heap_pos    # 1-based index in LoopCore.timers (0 = not in heap)

    @property
    def __class__(self):
        return _TimerHandleClass

    def when(self):
        return self._when

    def cancel(self):
        cdef LoopCore loop
        cdef Py_ssize_t pos
        if self.loop is None:
            self._cancel_c()
            return
        loop = <LoopCore>self.loop
        if not self._cancel_c():
            return
        # On the loop's own thread, delete directly from the intrusive 4-ary
        # heap in O(log4 N) (reading heap_pos AFTER _cancel_c in case dropping
        # cb/args triggered a re-entrant __del__ that mutated the heap).
        if ll_load_u64_relaxed(&loop.thread_id) == ll_thread_id():
            pos = self.heap_pos
            if pos > 0:
                timers_remove(loop.timers, pos - 1)
        else:
            ll_add_ulong(&loop.cancelled_elsewhere, 1)

    def _repr_info(self):
        info = Handle._repr_info(self)
        info.insert(2 if self.cancelled_c() else 1, f"when={self._when}")
        return info

    def __hash__(self):
        return hash(self._when)

    def __lt__(self, other):
        if type(other) is TimerHandle:
            return self._when < (<TimerHandle>other)._when
        if isinstance(other, asyncio.TimerHandle):
            return self._when < other._when
        return NotImplemented

    def __le__(self, other):
        if type(other) is TimerHandle:
            return self._when < (<TimerHandle>other)._when or self.__eq__(other)
        if isinstance(other, asyncio.TimerHandle):
            return self._when < other._when or self.__eq__(other)
        return NotImplemented

    def __gt__(self, other):
        if type(other) is TimerHandle:
            return self._when > (<TimerHandle>other)._when
        if isinstance(other, asyncio.TimerHandle):
            return self._when > other._when
        return NotImplemented

    def __ge__(self, other):
        if type(other) is TimerHandle:
            return self._when > (<TimerHandle>other)._when or self.__eq__(other)
        if isinstance(other, asyncio.TimerHandle):
            return self._when > other._when or self.__eq__(other)
        return NotImplemented

    def __eq__(self, other):
        cdef object cb1, cb2
        cdef tuple args1, args2
        cdef bint c1, c2
        cdef double w1, w2
        cdef TimerHandle o
        if self is other:
            return True
        if type(other) is TimerHandle:
            o = <TimerHandle>other
            w1 = self._when
            w2 = o._when
            if w1 != w2:
                return False
            with cython.critical_section(self):
                cb1 = self.callback
                args1 = self.args
                c1 = ll_load_int(&self.cancelled_flag) != 0
            with cython.critical_section(o):
                cb2 = o.callback
                args2 = o.args
                c2 = ll_load_int(&o.cancelled_flag) != 0
            return c1 == c2 and cb1 == cb2 and args1 == args2
        if isinstance(other, asyncio.TimerHandle):
            if self._when != other._when:
                return False
            with cython.critical_section(self):
                cb1 = self.callback
                args1 = self.args
                c1 = ll_load_int(&self.cancelled_flag) != 0
            return (c1 == other._cancelled and cb1 == other._callback and args1 == other._args)
        return NotImplemented


# Intrusive 4-ary min-heap of TimerHandle ordered by (when, seq). Each
# TimerHandle stores its 1-based position in `heap_pos` (0 = not in heap),
# enabling O(log4 N) same-thread cancellation with zero tombstones and fewer
# cache misses than a binary heap. Only the loop's thread touches it.

cdef inline bint timer_before(PyObject *a, PyObject *b) noexcept:
    cdef double wa = (<TimerHandle>a)._when
    cdef double wb = (<TimerHandle>b)._when
    return wa < wb or (wa == wb and (<TimerHandle>a).seq < (<TimerHandle>b).seq)


cdef inline void timers_sift_up(PyObject **items, Py_ssize_t pos) noexcept:
    cdef PyObject *item = items[pos]
    cdef Py_ssize_t parent
    while pos > 0:
        parent = (pos - 1) >> 2
        if not timer_before(item, items[parent]):
            break
        items[pos] = items[parent]
        (<TimerHandle>items[pos]).heap_pos = pos + 1
        pos = parent
    items[pos] = item
    (<TimerHandle>item).heap_pos = pos + 1


cdef inline void timers_sift_down(PyObject **items, Py_ssize_t pos, Py_ssize_t n) noexcept:
    cdef PyObject *item = items[pos]
    cdef Py_ssize_t first, end, best, c
    while True:
        first = (pos << 2) + 1
        if first >= n:
            break
        best = first
        end = first + 4
        if end > n:
            end = n
        c = first + 1
        while c < end:
            if timer_before(items[c], items[best]):
                best = c
            c += 1
        if not timer_before(items[best], item):
            break
        items[pos] = items[best]
        (<TimerHandle>items[pos]).heap_pos = pos + 1
        pos = best
    items[pos] = item
    (<TimerHandle>item).heap_pos = pos + 1


cdef inline int timers_push(list heap, TimerHandle h) except -1:
    PyList_Append(heap, h)
    timers_sift_up((<PyListObject *>heap).ob_item, PyList_GET_SIZE(heap) - 1)
    return 0


cdef inline TimerHandle timers_top(list heap):
    return <TimerHandle>(<PyListObject *>heap).ob_item[0]


cdef inline TimerHandle timers_pop(list heap):
    """Remove and return the earliest timer. The heap must not be empty."""
    cdef PyObject **items = (<PyListObject *>heap).ob_item
    cdef Py_ssize_t n = PyList_GET_SIZE(heap) - 1
    cdef PyObject *top = items[0]
    cdef TimerHandle h
    items[0] = items[n]
    items[n] = top
    h = <TimerHandle>heap.pop()
    h.heap_pos = 0
    if n > 0:
        items = (<PyListObject *>heap).ob_item
        (<TimerHandle>items[0]).heap_pos = 1
        if n > 1:
            timers_sift_down(items, 0, n)
    return h


cdef inline void timers_remove(list heap, Py_ssize_t idx) except *:
    """Remove the timer at 0-based index `idx` in O(log4 N)."""
    cdef PyObject **items = (<PyListObject *>heap).ob_item
    cdef Py_ssize_t n = PyList_GET_SIZE(heap) - 1
    cdef PyObject *target = items[idx]
    (<TimerHandle>target).heap_pos = 0
    if idx == n:
        heap.pop()
        return
    items[idx] = items[n]
    items[n] = target
    heap.pop()
    items = (<PyListObject *>heap).ob_item
    (<TimerHandle>items[idx]).heap_pos = idx + 1
    if idx > 0 and timer_before(items[idx], items[(idx - 1) >> 2]):
        timers_sift_up(items, idx)
    else:
        timers_sift_down(items, idx, n)


cdef inline void timers_heapify(list heap) noexcept:
    cdef Py_ssize_t n = PyList_GET_SIZE(heap)
    cdef PyObject **items = (<PyListObject *>heap).ob_item
    cdef Py_ssize_t i
    for i in range(n):
        (<TimerHandle>items[i]).heap_pos = i + 1
    if n <= 1:
        return
    i = (n - 2) >> 2
    while i >= 0:
        timers_sift_down(items, i, n)
        i -= 1


cdef class LoopCore:
    """The engine under `ringloop.loop.Loop`: ready queue, timers, I/O turn.

    `ready`, `batch` and `timers` belong to the thread running the loop.
    Other threads post handles to `inbox` under `lock`; the running thread
    moves them over at the start of each turn (`_drain_inbox`)."""

    cdef object __weakref__
    cdef readonly Core _core
    cdef list ready                  # handles to run on the next turn
    cdef list batch                  # handles of the turn in progress (empty otherwise)
    cdef list timers                 # 4-ary heap of TimerHandle, see timers_push
    cdef uint64_t timer_seq
    cdef unsigned long cancelled_elsewhere  # atomic: timers cancelled on other threads
    cdef int _closed                 # atomic, written under `lock`
    cdef int _stopping               # atomic
    cdef uint64_t run_gen            # atomic, incremented under `lock` on each _run_turns()
    cdef uint64_t thread_id          # ll_thread_id() running the loop, else 0; atomic, written under `lock`
    cdef cython.pymutex lock         # guards inbox and the writes of thread_id and _closed
    cdef list inbox                  # handles posted by other threads
    cdef list inbox_spare            # the other list of the pair (empty between drains)
    cdef int posted                  # atomic: inbox is not empty
    cdef bint draining               # _drain_inbox is running (a finalizer may schedule meanwhile)
    cdef int _debug_flag             # atomic relaxed for cross-thread get_debug()/set_debug()
    cdef public double slow_callback_duration  # debug mode: log callbacks that take longer (seconds)
    cdef readonly Handle _current_handle       # debug mode: the handle being run
    cdef object _task_factory

    @property
    def _debug(self):
        return bool(ll_load_int_relaxed(&self._debug_flag))

    @_debug.setter
    def _debug(self, value):
        ll_store_int_relaxed(&self._debug_flag, 1 if value else 0)

    def __cinit__(self, *args, **kwargs):
        self.ready = []
        self.batch = []
        self.timers = []
        self.inbox = []
        self.inbox_spare = []
        self.slow_callback_duration = 0.1

    def _init_core(self, backend=None):
        self._core = Core(backend)
        self._core.loop = self

    @property
    def backend(self):
        """`"uring"` or `"epoll"` (decided on first use)."""
        return self._core.backend

    def _check_closed(self):
        if ll_load_int(&self._closed):
            raise RuntimeError("Event loop is closed")

    def create_future(self):
        return asyncio.Future(loop=self)

    def create_task(self, coro, **kwargs):
        # asyncio.Task is looked up on every call: programs and test suites
        # replace the class (nest_asyncio, CPython's pure-Python task tests).
        cdef object factory = self._task_factory
        if ll_load_int(&self._closed):
            raise RuntimeError("Event loop is closed")
        if factory is not None:
            return factory(self, coro, **kwargs)
        if kwargs:
            return asyncio.Task(coro, loop=self, **kwargs)
        return asyncio.Task(coro, loop=self)

    def set_task_factory(self, factory):
        if factory is not None and not callable(factory):
            raise TypeError("A task factory must be a callable or None")
        self._task_factory = factory

    def get_task_factory(self):
        return self._task_factory

    # -- callbacks -----------------------------------------------------------

    cdef inline Handle _handle(self, object callback, tuple args, object context):
        cdef Handle h = Handle.__new__(Handle)
        h.callback = callback
        h.args = args
        h.context = PyContext_CopyCurrent() if context is None else context
        h.loop = self
        return h

    cdef _debug_check(self, Handle h, object callback, str method):
        """Debug mode: refuse what cannot be a callback, as asyncio does, and
        remember where the handle was created."""
        if asyncio.iscoroutine(callback) or inspect.iscoroutinefunction(callback):
            raise TypeError(f"coroutines cannot be used with {method}()")
        if not callable(callback):
            raise TypeError(f"a callable object was expected by {method}(), got {callback!r}")
        h.source_traceback = _extract_stack()

    cdef _run_debug(self, Handle h):
        """Debug mode: run one handle and log it if it was slow."""
        cdef double t0 = monotonic()
        cdef double dt
        self._current_handle = h
        try:
            h._run_c()
        finally:
            self._current_handle = None
        dt = monotonic() - t0
        if dt >= self.slow_callback_duration:
            logging.getLogger("asyncio").warning(
                "Executing %s took %.3f seconds", _format_handle(h), dt)

    cdef inline bint _on_loop_thread(self) noexcept:
        return ll_load_u64_relaxed(&self.thread_id) == ll_thread_id()

    cdef _post(self, Handle h):
        """Queue a handle from a thread that is not running the loop (or
        while nobody runs it). Wakes the running thread, if there is one."""
        cdef bint closed
        # Nothing in here runs Python code or drops a last reference (the
        # append may only resize the list): a finalizer run from inside could
        # post again and deadlock.
        with self.lock:
            closed = self._closed
            if not closed:
                PyList_Append(self.inbox, h)
                if not self.posted:
                    # The first handle since the loop last emptied the inbox
                    # wakes it; until it has emptied it again (which it does
                    # before it sleeps) that wake-up stands for the others.
                    ll_store_int(&self.posted, 1)
                    if ll_load_u64(&self.thread_id) != 0:
                        self._core._wake()
        if closed:
            raise RuntimeError("Event loop is closed")

    cdef _drain_inbox(self):
        """Move posted handles to the ready queue and the timer heap (the
        running thread only)."""
        cdef list items
        cdef object obj
        cdef TimerHandle th
        if self.draining:
            # Scheduling from a finalizer run by this very drain: swapping
            # the lists again now would hand other threads the list being
            # emptied. What was posted meanwhile waits for the next drain.
            return
        self.draining = True
        with self.lock:
            items = self.inbox
            self.inbox = self.inbox_spare
            self.inbox_spare = items
            ll_store_int(&self.posted, 0)
        try:
            for obj in items:
                if type(obj) is TimerHandle:
                    th = <TimerHandle>obj
                    if not th.cancelled_c():
                        self._push_timer(th)
                else:
                    PyList_Append(self.ready, obj)
        finally:
            items.clear()
            self.draining = False

    cdef _push_timer(self, TimerHandle h):
        self.timer_seq += 1
        h.seq = self.timer_seq
        timers_push(self.timers, h)

    cdef inline _schedule(self, Handle h):
        if self._on_loop_thread():
            if ll_load_int(&self.posted):
                # Handles posted earlier by other threads go first, as with
                # a single queue.
                self._drain_inbox()
            PyList_Append(self.ready, h)
        else:
            self._post(h)

    # A closed loop is never running, so the "Event loop is closed" check
    # happens in _post, under the lock.

    def call_soon(self, callback, *args, context=None):
        cdef Handle h = self._handle(callback, args, context)
        if ll_load_int_relaxed(&self._debug_flag):
            self._debug_check(h, callback, "call_soon")
        self._schedule(h)
        return h

    def call_soon_threadsafe(self, callback, *args, context=None):
        cdef Handle h = self._handle(callback, args, context)
        if ll_load_int_relaxed(&self._debug_flag):
            self._debug_check(h, callback, "call_soon_threadsafe")
        self._schedule(h)
        return h

    def time(self):
        return monotonic()

    def call_later(self, delay, callback, *args, context=None):
        if delay is None:
            raise TypeError("delay must not be None")
        return self._call_at(monotonic() + <double>delay, callback, args, context, "call_later")

    def call_at(self, when, callback, *args, context=None):
        if when is None:
            raise TypeError("when cannot be None")
        return self._call_at(<double>when, callback, args, context, "call_at")

    cdef _call_at(self, double when, object callback, tuple args, object context, str method):
        cdef TimerHandle h
        if when != when:
            raise ValueError("a timer cannot be due at NaN")
        h = TimerHandle.__new__(TimerHandle)
        h.callback = callback
        h.args = args
        h.context = PyContext_CopyCurrent() if context is None else context
        h.loop = self
        h._when = when
        if ll_load_int_relaxed(&self._debug_flag):
            self._debug_check(h, callback, method)
        if self._on_loop_thread():
            if ll_load_int(&self.posted):
                self._drain_inbox()  # as in _schedule: earlier posts first
            self._push_timer(h)
        else:
            self._post(h)
        return h

    def _timer_handle_cancelled(self, handle):
        pass

    # -- fd callbacks --------------------------------------------------------

    cdef inline int _fileno(self, object fileobj) except -1:
        cdef int fd
        if isinstance(fileobj, int):
            fd = fileobj
        else:
            try:
                fd = fileobj.fileno()
            except (AttributeError, TypeError, ValueError):
                raise ValueError(f"Invalid file object: {fileobj!r}") from None
        if fd < 0:
            raise ValueError(f"Invalid file descriptor: {fd}")
        return fd

    def add_reader(self, fd, callback, *args):
        cdef Handle h
        if self._core is None:
            raise RuntimeError("Event loop is not initialized")
        if not owned(self._core):
            return self._core._claimed_call(LoopCore.add_reader, (self, fd, callback) + args)
        h = self._handle(callback, args, None)
        if ll_load_int_relaxed(&self._debug_flag):
            self._debug_check(h, callback, "add_reader")
        self._core._watch_add(self._fileno(fd), 0, h)
        return None

    def remove_reader(self, fd):
        if self._core is None:
            raise RuntimeError("Event loop is not initialized")
        if not owned(self._core):
            return self._core._claimed_call(LoopCore.remove_reader, (self, fd))
        return self._core._watch_remove(self._fileno(fd), 0)

    def add_writer(self, fd, callback, *args):
        cdef Handle h
        if self._core is None:
            raise RuntimeError("Event loop is not initialized")
        if not owned(self._core):
            return self._core._claimed_call(LoopCore.add_writer, (self, fd, callback) + args)
        h = self._handle(callback, args, None)
        if ll_load_int_relaxed(&self._debug_flag):
            self._debug_check(h, callback, "add_writer")
        self._core._watch_add(self._fileno(fd), 1, h)
        return None

    def remove_writer(self, fd):
        if self._core is None:
            raise RuntimeError("Event loop is not initialized")
        if not owned(self._core):
            return self._core._claimed_call(LoopCore.remove_writer, (self, fd))
        return self._core._watch_remove(self._fileno(fd), 1)

    # -- running -------------------------------------------------------------

    def is_running(self):
        return ll_load_u64(&self.thread_id) != 0

    def is_closed(self):
        return ll_load_int(&self._closed) != 0

    def _stop_run(self, uint64_t gen):
        if ll_load_u64_relaxed(&self.run_gen) == gen:
            ll_store_int(&self._stopping, 1)

    def stop(self):
        cdef uint64_t running, gen
        cdef Handle h
        if self._on_loop_thread():
            ll_store_int(&self._stopping, 1)
            return
        while True:
            gen = ll_load_u64(&self.run_gen)
            h = self._handle(self._stop_run, (gen,), None) if gen != 0 else None
            with self.lock:
                running = ll_load_u64(&self.thread_id)
                if running == 0 or ll_load_int(&self._stopping):
                    # Idle (stop after one turn on next run) or already stopping
                    # on the current run (do not post a stale handle into inbox).
                    ll_store_int(&self._stopping, 1)
                    return
                if self.run_gen != gen:
                    continue  # a new run started while we built the handle
                if not self._closed:
                    # Queue after any earlier call_soon_threadsafe() in inbox so
                    # those callbacks run before the loop stops. Carrying `gen`
                    # guarantees a handle left in inbox after this run ends cannot
                    # stop a later run.
                    PyList_Append(self.inbox, h)
                    if not self.posted:
                        ll_store_int(&self.posted, 1)
                        if self._core is not None:
                            self._core._wake()
                return

    def get_debug(self):
        return bool(ll_load_int_relaxed(&self._debug_flag))

    def set_debug(self, enabled):
        ll_store_int_relaxed(&self._debug_flag, 1 if enabled else 0)

    def _run_turns(self):
        """Run until stop(). The caller has set the running loop."""
        cdef Core core = self._core
        cdef uint64_t me = ll_thread_id()
        if core is None:
            raise RuntimeError("Event loop is not initialized")
        if getpid() != core.pid:
            # A forked child shares the parent's ring and epoll set: their
            # completions and events would go to whichever process asks first.
            raise RuntimeError("this event loop was created in another process (before fork()); "
                               "create a new loop in this process")
        cdef int tries = 0
        while not ll_cas_u64(&core.owner, 0, me):
            if ll_load_u64(&self.thread_id) != 0:
                raise RuntimeError("This event loop is already running")
            # Another thread holds the idle loop for one call (a finalizer
            # that closes a transport, say): that takes microseconds.
            tries += 1
            if tries > 2000:
                raise RuntimeError("This event loop is in use by another thread")
            with nogil:
                usleep(100)
        try:
            if self._closed:
                raise RuntimeError("Event loop is closed")
            with self.lock:
                ll_store_u64(&self.run_gen, self.run_gen + 1)
                ll_store_u64(&self.thread_id, me)
            try:
                core._bind_thread()
                while True:
                    self._turn()
                    if ll_load_int(&self._stopping):
                        break
                core._settle()  # not when an exception ends the run
            finally:
                with self.lock:
                    ll_store_int(&self._stopping, 0)
                    ll_store_u64(&self.thread_id, 0)
                # Leave nothing queued but unsubmitted on this thread's ring:
                # the loop may next run on another thread (see _bind_thread).
                core._submit_now()
        finally:
            ll_store_u64(&core.owner, 0)

    def _lock_for_fork(self):
        self.lock.acquire()

    def _unlock_after_fork(self):
        self.lock.release()

    def _abandon_after_fork(self, bint lock_held=False):
        """Called in a forked child (see Core._abandon): the loop is closed
        there, and what it had scheduled does not run."""
        cdef bint was_me = self._on_loop_thread()
        if lock_held:
            self.lock.release()
        ll_store_int(&self._closed, 1)
        ll_store_int(&self._stopping, 1)  # if the fork came from a callback, the run ends
        ll_store_u64(&self.thread_id, 0)  # and scheduling says "closed" from here on
        if was_me:
            for obj in self.batch:
                if obj is not None:
                    (<Handle>obj)._cancel_c()
        else:
            self.batch = []
        # Rebind containers instead of .clear() (a dead parent thread on 3.14t
        # may have held a list's ob_mutex at fork()).
        self.ready = []
        self.timers = []
        self.inbox = []
        self.inbox_spare = []
        if self._core is not None:
            self._core._abandon()

    def _close_core(self):
        cdef Core core = self._core
        cdef uint64_t me = ll_thread_id()
        cdef bint claimed = False
        cdef TimerHandle th
        if core is None:
            with self.lock:
                ll_store_int(&self._closed, 1)
            return
        if ll_load_u64(&core.owner) != me:
            if not ll_cas_u64(&core.owner, 0, me):
                raise RuntimeError("Cannot close a running event loop")
            claimed = True
        try:
            with self.lock:
                ll_store_int(&self._closed, 1)
            # From here no thread posts (it sees _closed under the lock) or
            # writes to the wake-up eventfd, so the core may close it.
            for th in self.timers:
                th.heap_pos = 0
            self.ready.clear()
            self.batch.clear()
            self.timers.clear()
            self.inbox.clear()
            self.inbox_spare.clear()
            core._close()
        finally:
            if claimed:
                ll_store_u64(&core.owner, 0)

    cdef _turn(self):
        cdef list timers
        cdef list batch
        cdef double timeout = -1
        cdef double now
        cdef Py_ssize_t n, i
        cdef Handle h
        cdef TimerHandle th
        cdef Py_ssize_t cancelled
        if ll_load_int(&self.posted):
            self._drain_inbox()
        # Output written in the last turn goes to the kernel now (io_uring:
        # is queued for the wait below). This comes before the timeout is
        # worked out: under epoll a send that empties a buffer calls
        # resume_writing() or schedules connection_lost(), and what those
        # make ready or set a timer for must not be slept over.
        self._core._flush_dirty()
        timers = self.timers
        if PyList_GET_SIZE(timers):
            cancelled = <Py_ssize_t>ll_load_ulong(&self.cancelled_elsewhere)
            if cancelled > 64 and cancelled * 2 > PyList_GET_SIZE(timers):
                # Mostly cancelled from other threads: rebuild the heap without them.
                ll_swap_ulong(&self.cancelled_elsewhere, 0)
                kept = []
                for th in timers:
                    if th.cancelled_c():
                        th.heap_pos = 0
                    else:
                        kept.append(th)
                timers_heapify(kept)
                self.timers = timers = kept
            else:
                while PyList_GET_SIZE(timers):
                    th = timers_top(timers)
                    if not th.cancelled_c():
                        break
                    timers_pop(timers)
                    # Dropped before the next look at the heap: a finalizer may
                    # set a timer that comes first, or fork().
                    th = None
                    if self.timers is not timers:
                        timers = self.timers
                        break
                th = None
        if not PyList_GET_SIZE(self.ready) and not ll_load_int(&self._stopping):
            # About to sleep: run pending Python signal handlers first. They
            # only run when asked from here (this is not bytecode), and one of
            # them may raise (Ctrl-C) or schedule a callback.
            PyErr_CheckSignals()
        if (PyList_GET_SIZE(self.ready) or ll_load_int(&self._stopping)
                or PyList_GET_SIZE(self._core.dirty)
                or self._core._has_completions()):
            # dirty: the flush above can call resume_writing(), and what that
            # writes waits for the next turn's flush; there is nothing to wake
            # the loop for it.
            timeout = 0
        elif PyList_GET_SIZE(timers):
            timeout = timers_top(timers)._when - monotonic()
            if timeout < 0:
                timeout = 0

        self._core._poll(timeout)
        timers = self.timers  # a callback may have forked: the child has none

        if ll_load_int(&self.posted):
            # What another thread posted while the loop slept (that is what
            # woke it) runs in this turn, as under asyncio, not one turn and
            # one more system call later.
            self._drain_inbox()

        if PyList_GET_SIZE(timers):
            now = monotonic()
            while PyList_GET_SIZE(timers):
                th = timers_top(timers)
                if th._when > now:
                    break
                timers_pop(timers)
                if not th.cancelled_c():
                    PyList_Append(self.ready, th)
                th = None  # here, for the same reason
                if self.timers is not timers:
                    break
            th = None

        # Run what is ready now; what these callbacks schedule waits for the
        # next turn (it goes to the other list).
        batch = self.ready
        n = PyList_GET_SIZE(batch)
        if n == 0:
            return
        self.ready = self.batch
        self.batch = batch
        i = 0
        cdef PyObject *ctx
        cdef PyObject *prev
        cdef PyObject *entered = NULL
        cdef object cb
        cdef tuple hargs
        cdef Py_ssize_t nargs
        try:
            if ll_load_int_relaxed(&self._debug_flag):
                while i < n:
                    h = <Handle>(<PyListObject *>batch).ob_item[i]
                    Py_INCREF(None)
                    PyList_SET_ITEM(batch, i, None)
                    Py_DECREF(h)
                    i += 1
                    self._run_debug(h)
            else:
                while i < n:
                    h = <Handle>(<PyListObject *>batch).ob_item[i]
                    # Give up the queue's reference now, so the handle (and what
                    # it holds) is released as soon as it has run.
                    Py_INCREF(None)
                    PyList_SET_ITEM(batch, i, None)
                    Py_DECREF(h)
                    i += 1
                    if h.loop is None or h.cancelled_c():
                        continue
                    with cython.critical_section(h):
                        if h.cancelled_flag:
                            continue
                        cb = h.callback
                        hargs = h.args
                    ctx = <PyObject *>h.context if h.context is not None else NULL
                    if ctx != entered and entered != NULL:
                        prev = entered
                        entered = NULL
                        try:
                            context_exit(prev)
                        finally:
                            Py_DECREF(<object>prev)
                    try:
                        if entered == NULL and ctx != NULL:
                            context_enter(ctx)
                            Py_INCREF(<object>ctx)
                            entered = ctx
                        nargs = PyTuple_GET_SIZE(hargs)
                        if nargs == 1:
                            PyObject_CallOneArg(cb, <object>PyTuple_GET_ITEM(hargs, 0))
                        elif nargs == 0:
                            PyObject_CallNoArgs(cb)
                        else:
                            PyObject_Call(cb, hargs, NULL)
                    except (SystemExit, KeyboardInterrupt):
                        raise
                    except BaseException as exc:
                        # Exit the handle's context BEFORE call_exception_handler(),
                        # which enters handle.get_context() itself.
                        if entered != NULL:
                            prev = entered
                            entered = NULL
                            try:
                                context_exit(prev)
                            finally:
                                Py_DECREF(<object>prev)
                        h._report_exception(exc, cb, hargs)
        except BaseException:
            # SystemExit / KeyboardInterrupt: keep what has not run, ahead of
            # anything scheduled meanwhile.
            self.ready[0:0] = batch[i:]
            raise
        finally:
            if entered != NULL:
                prev = entered
                entered = NULL
                try:
                    context_exit(prev)
                finally:
                    Py_DECREF(<object>prev)
            cb = None
            hargs = None
            h = None
            batch.clear()


include "_tls.pxi"
