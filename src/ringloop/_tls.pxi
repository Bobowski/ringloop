# TLS over a ringloop transport, included into _core.pyx so Transport and
# SSLTransport call each other directly without Python wrapper overhead or
# intermediate ciphertext bytes allocations.

HANDSHAKE_TIMEOUT = 60.0
SHUTDOWN_TIMEOUT = 30.0
cdef Py_ssize_t _TLS_READ_SIZE = 16384
cdef Py_ssize_t _TLS_SCRATCH_SIZE = 65536
cdef Py_ssize_t _TLS_WRITE_CHUNK = 262144

cdef int _TLS_HANDSHAKE = 1
cdef int _TLS_OPEN = 2
cdef int _TLS_SHUTDOWN = 3
cdef int _TLS_CLOSED = 4

_TLS_WANT = (ssl.SSLWantReadError, ssl.SSLWantWriteError)
_TLS_SHUTDOWN_SKIP = (ssl.SSLWantReadError, ssl.SSLWantWriteError, ssl.SSLZeroReturnError)


class _SSLTransportClass(asyncio.Transport):
    pass


_SSLTransportClass.__name__ = "SSLTransport"
_SSLTransportClass.__qualname__ = "SSLTransport"
_SSLTransportClass.__module__ = "ringloop.tls"


cdef class SSLTransport:
    cdef object __weakref__
    cdef object _loop
    cdef Core _core
    cdef object _raw
    cdef object _app
    cdef object _app_get_buffer
    cdef object _app_buffer_updated
    cdef object _app_data_received
    cdef object _waiter
    cdef readonly object _incoming
    cdef object _outgoing
    cdef object _sslobj
    cdef object _timer
    cdef object _handshake_exc
    cdef object _close_exc
    cdef object _backlog
    cdef dict _extra
    cdef double _handshake_timeout
    cdef double _shutdown_timeout
    cdef Py_ssize_t _backlog_size
    cdef Py_ssize_t _outgoing_snap   # relaxed atomic snapshot of _outgoing.pending
    cdef Py_ssize_t _own_output      # see _flush_own()
    cdef Py_ssize_t _high
    cdef Py_ssize_t _low
    cdef bint _limits_set
    cdef int _state
    cdef int _closing
    cdef int _app_paused
    cdef bint _server_side
    cdef bint _call_connection_made
    cdef bint _app_made
    cdef bint _app_lost
    cdef bint _eof_seen
    cdef bint _eof_pending
    cdef bint _defer_read
    cdef bint _defer_pause
    cdef bint _pause_deferred
    cdef bint _app_paused_writing
    cdef bint _own_held              # the raw transport does not read, because of _own_output

    def __init__(self, loop, app_protocol, sslcontext, waiter=None,
                 bint server_side=False, server_hostname=None,
                 handshake_timeout=None, shutdown_timeout=None,
                 bint call_connection_made=True):
        cdef double ht, st
        if handshake_timeout is None:
            ht = HANDSHAKE_TIMEOUT
        else:
            ht = <double>handshake_timeout
            if ht <= 0:
                raise ValueError(
                    f"ssl_handshake_timeout should be a positive number, got {handshake_timeout}"
                )
        if shutdown_timeout is None:
            st = SHUTDOWN_TIMEOUT
        else:
            st = <double>shutdown_timeout
            if st <= 0:
                raise ValueError(
                    f"ssl_shutdown_timeout should be a positive number, got {shutdown_timeout}"
                )
        self._loop = loop
        self._core = (<LoopCore>loop)._core if isinstance(loop, LoopCore) else None
        self._waiter = waiter
        self._server_side = server_side
        self._handshake_timeout = ht
        self._shutdown_timeout = st
        self._call_connection_made = call_connection_made
        self._incoming = ssl.MemoryBIO()
        self._outgoing = ssl.MemoryBIO()
        self._sslobj = sslcontext.wrap_bio(
            self._incoming, self._outgoing, server_side=server_side,
            server_hostname=server_hostname if server_hostname and not server_side else None,
        )
        self._extra = {"sslcontext": sslcontext}
        self._raw = None
        self._state = _TLS_HANDSHAKE
        self._timer = None
        self._closing = 0
        self._app_made = not call_connection_made
        self._handshake_exc = None
        self._close_exc = None
        self._app_paused = 0
        self._app_lost = False
        self._eof_seen = False
        self._eof_pending = False
        self._defer_read = False
        self._defer_pause = False
        self._pause_deferred = False
        self._app_paused_writing = False
        self._backlog = None
        self._backlog_size = 0
        self._outgoing_snap = 0
        self._own_output = 0
        self._own_held = False
        self._high = HIGH_WATER
        self._low = LOW_WATER
        self._limits_set = False
        self._set_app_protocol(app_protocol)

    cdef inline void _sync_outgoing(self) except *:
        ll_store_ssize_relaxed(&self._outgoing_snap, self._outgoing.pending)

    @property
    def __class__(self):
        return _SSLTransportClass

    cdef void _set_app_protocol(self, object protocol) except *:
        cdef object get_buf = None, buf_upd = None, data_recv = None
        if isinstance(protocol, BufferedProtocol):
            get_buf = protocol.get_buffer
            buf_upd = protocol.buffer_updated
        else:
            data_recv = getattr(protocol, "data_received", None)
        with cython.critical_section(self):
            self._app = protocol
            self._app_get_buffer = get_buf
            self._app_buffer_updated = buf_upd
            self._app_data_received = data_recv

    cdef inline void _cancel_timer(self) except *:
        cdef object t = self._timer
        if t is not None:
            self._timer = None
            t.cancel()

    # -- protocol side: called by the raw transport ---------------------------

    def connection_made(self, transport):
        cdef tuple lims
        with cython.critical_section(self):
            self._raw = transport
        if self._limits_set:
            transport.set_write_buffer_limits(self._high, self._low)
        elif type(transport) is Transport:
            with cython.critical_section(self):
                self._low = (<Transport>transport).low
                self._high = (<Transport>transport).high
        else:
            lims = transport.get_write_buffer_limits()
            with cython.critical_section(self):
                self._low = <Py_ssize_t>lims[0]
                self._high = <Py_ssize_t>lims[1]
        if ll_load_int_relaxed(&self._closing):
            self._state = _TLS_CLOSED
            self._cancel_timer()
            if hasattr(transport, "_force_close"):
                transport._force_close(self._close_exc)
            else:
                transport.abort()
            return
        self._timer = self._loop.call_later(
            self._handshake_timeout, self._handshake_timed_out
        )
        self._do_handshake()

    cdef void _feed(self, const char *p, Py_ssize_t n) except *:
        cdef object mv = PyMemoryView_FromMemory(<char *>p, n, PyBUF_READ)
        try:
            self._incoming.write(mv)
        finally:
            mv.release()
        self._on_incoming()

    def data_received(self, data):
        self._incoming.write(data)
        self._on_incoming()

    cdef inline void _on_incoming(self) except *:
        cdef int state = self._state
        if state == _TLS_OPEN:
            if not self._defer_read:
                self._read_app()
        elif state == _TLS_HANDSHAKE:
            self._do_handshake()
        elif state == _TLS_SHUTDOWN:
            self._do_shutdown()

    def eof_received(self):
        cdef int state = self._state
        if state == _TLS_HANDSHAKE:
            self._fail_handshake(ConnectionResetError("SSL handshake was interrupted"))
        elif state == _TLS_OPEN:
            if self._defer_read:
                self._eof_pending = True
                return type(self._raw) is Transport
            self._read_app()
            if self._state == _TLS_OPEN:
                if ll_load_int_relaxed(&self._app_paused):
                    self._eof_pending = True
                    return type(self._raw) is Transport
                self._deliver_eof()
        return False

    def connection_lost(self, exc):
        cdef object waiter, app, sslobj, context
        self._state = _TLS_CLOSED
        ll_store_int_relaxed(&self._closing, 1)
        self._cancel_timer()
        waiter = self._waiter
        self._waiter = None
        if waiter is not None and not waiter.done():
            waiter.set_exception(exc if exc is not None else ConnectionResetError())
        if self._handshake_exc is not None:
            exc = self._handshake_exc
        app = self._app
        try:
            if self._app_made and not self._app_lost and app is not None:
                self._app_lost = True
                app.connection_lost(exc)
        finally:
            self._backlog = None
            ll_store_ssize_relaxed(&self._backlog_size, 0)
            ll_store_ssize_relaxed(&self._outgoing_snap, 0)
            if self._incoming.pending:
                self._incoming.read()
            if self._outgoing.pending:
                self._outgoing.read()
            self._handshake_exc = None
            self._close_exc = None
            with cython.critical_section(self):
                self._raw = None
                self._app = None
                self._app_get_buffer = None
                self._app_buffer_updated = None
                self._app_data_received = None
                # A program that keeps the transport must not keep the
                # SSLContext with it.
                sslobj, self._sslobj = self._sslobj, None
                self._extra.pop("ssl_object", None)
                context = self._extra.pop("sslcontext", None)
            sslobj = context = None  # freed here, outside the lock

    @property
    def _protocol_paused(self):
        return bool(self._app_made and self._app_paused_writing)

    cdef void _maybe_pause_writing(self) except *:
        cdef object app
        if (self._state != _TLS_OPEN or ll_load_int_relaxed(&self._closing)
                or self._app_paused_writing or not self._app_made or self._app_lost):
            return
        if self._total_buffered() <= self._high:
            return
        if self._defer_pause:
            self._pause_deferred = True
            return
        self._app_paused_writing = True
        app = self._app
        if app is not None:
            try:
                app.pause_writing()
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                self._loop.call_exception_handler({
                    "message": "protocol.pause_writing() failed",
                    "exception": exc,
                    "transport": self,
                    "protocol": app,
                })

    cdef void _maybe_resume_writing(self) except *:
        cdef object app
        if (self._state != _TLS_OPEN or ll_load_int_relaxed(&self._closing)
                or not self._app_paused_writing or not self._app_made or self._app_lost):
            return
        if self._total_buffered() > self._low:
            return
        self._app_paused_writing = False
        app = self._app
        if app is not None:
            try:
                app.resume_writing()
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                self._loop.call_exception_handler({
                    "message": "protocol.resume_writing() failed",
                    "exception": exc,
                    "transport": self,
                    "protocol": app,
                })

    def pause_writing(self):
        cdef object app
        if (self._state != _TLS_OPEN or ll_load_int_relaxed(&self._closing)
                or self._app_paused_writing or not self._app_made or self._app_lost):
            return
        if self._defer_pause:
            self._pause_deferred = True
            return
        self._app_paused_writing = True
        app = self._app
        if app is not None:
            try:
                app.pause_writing()
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                self._loop.call_exception_handler({
                    "message": "protocol.pause_writing() failed",
                    "exception": exc,
                    "transport": self,
                    "protocol": app,
                })

    cdef void _finish_deferred_pause(self) except *:
        cdef bint deferred = self._pause_deferred
        self._defer_pause = False
        self._pause_deferred = False
        if (deferred and self._state == _TLS_OPEN and not ll_load_int_relaxed(&self._closing)
                and not self._app_paused_writing and self._app_made and not self._app_lost
                and (self._total_buffered() > self._high or getattr(self._raw, "_protocol_paused", False))):
            self.pause_writing()

    def resume_writing(self):
        self._own_output = 0
        if self._own_held:
            self._own_held = False
            self._resume_raw()
            if self._state == _TLS_SHUTDOWN and self._incoming.pending:
                self._do_shutdown()
        self._maybe_resume_writing()

    # -- handshake -----------------------------------------------------------

    cdef void _do_handshake(self) except *:
        cdef object sslobj = self._sslobj
        cdef object waiter, app
        try:
            sslobj.do_handshake()
        except _TLS_WANT:
            self._sync_outgoing()
            self._flush()
            return
        except (SystemExit, KeyboardInterrupt):
            raise
        except BaseException as exc:
            self._sync_outgoing()
            self._flush()
            self._fail_handshake(exc)
            return
        self._cancel_timer()
        self._sync_outgoing()
        self._flush()
        peercert = sslobj.getpeercert()
        cipher = sslobj.cipher()
        compression = sslobj.compression()
        with cython.critical_section(self):
            self._extra["peercert"] = peercert
            self._extra["cipher"] = cipher
            self._extra["compression"] = compression
            self._extra["ssl_object"] = sslobj
        self._state = _TLS_OPEN
        self._app_made = True
        if self._call_connection_made:
            app = self._app
            try:
                app.connection_made(self)
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                self._fatal_error(exc, "protocol.connection_made() call failed.")
                return
        # If the raw transport already paused while handshake bytes were sent,
        # sync the application protocol's write backpressure state.
        if self._raw is not None and getattr(self._raw, "_protocol_paused", False):
            self._maybe_pause_writing()
        waiter = self._waiter
        self._waiter = None
        if waiter is not None:
            self._defer_read = True
            if not waiter.done():
                waiter.set_result(None)
            self._loop.call_soon(self._after_handshake_resume)
            return
        if self._state == _TLS_OPEN and (self._incoming.pending or self._sslobj.pending()):
            self._read_app()

    def _after_handshake_resume(self):
        self._defer_read = False
        if self._state != _TLS_OPEN or ll_load_int_relaxed(&self._app_paused):
            return
        if self._incoming.pending or self._sslobj.pending() or self._eof_pending:
            self._read_app()

    def _handshake_timed_out(self):
        self._timer = None
        if self._state == _TLS_HANDSHAKE:
            self._fail_handshake(
                ConnectionAbortedError(
                    f"SSL handshake is taking longer than {self._handshake_timeout} seconds: "
                    f"aborting the connection"
                ),
                True,
            )

    def _abort_on_timeout(self):
        cdef object raw
        self._timer = None
        raw = self._raw
        if raw is not None:
            if hasattr(raw, "_force_close"):
                raw._force_close(self._handshake_exc)
            else:
                raw.abort()

    cdef void _fail_handshake(self, object exc, bint abort=False) except *:
        cdef object waiter, raw
        cdef double cap
        self._handshake_exc = exc
        self._cancel_timer()
        waiter = self._waiter
        self._waiter = None
        if waiter is not None and not waiter.done():
            waiter.set_exception(exc)
        elif not isinstance(exc, OSError):
            self._loop.call_exception_handler({
                "message": "SSL handshake failed",
                "exception": exc,
                "transport": self._raw,
                "protocol": self,
            })
        self._state = _TLS_CLOSED
        ll_store_int_relaxed(&self._closing, 1)
        raw = self._raw
        if raw is not None:
            if abort or (self._outgoing.pending == 0 and raw.get_write_buffer_size() == 0):
                raw.abort()
            else:
                raw.close()
                cap = self._shutdown_timeout if self._shutdown_timeout < 5.0 else 5.0
                self._timer = self._loop.call_later(cap, self._abort_on_timeout)

    # -- reading -------------------------------------------------------------

    def _read_app(self):
        cdef object sslobj, incoming, get_buffer, buffer_updated, buf, chunk, app_before
        cdef object first = None, rest = None, ssl_err = None
        cdef Core core = self._core
        cdef bytearray tbuf
        cdef object tmv
        cdef Py_buffer view
        cdef Py_ssize_t size, n, off, cap
        cdef bint eof = False
        if ll_load_int_relaxed(&self._app_paused) or self._state != _TLS_OPEN:
            return
        sslobj = self._sslobj
        incoming = self._incoming
        try:
            if self._app_get_buffer is not None:
                get_buffer = self._app_get_buffer
                buffer_updated = self._app_buffer_updated
                while True:
                    if not incoming.pending and not sslobj.pending():
                        break
                    app_before = self._app
                    buf = get_buffer(-1)
                    if ll_load_int_relaxed(&self._app_paused) or self._state != _TLS_OPEN:
                        break
                    if self._app is not app_before:
                        if self._app_get_buffer is None:
                            return self._read_app()
                        get_buffer = self._app_get_buffer
                        buffer_updated = self._app_buffer_updated
                        continue
                    if type(buf) is bytearray:
                        size = PyByteArray_GET_SIZE(buf)
                    else:
                        if PyObject_GetBuffer(buf, &view, PyBUF_WRITABLE) < 0:
                            raise
                        size = view.len
                        PyBuffer_Release(&view)
                        if ll_load_int_relaxed(&self._app_paused) or self._state != _TLS_OPEN:
                            break
                        if self._app is not app_before:
                            if self._app_get_buffer is None:
                                return self._read_app()
                            get_buffer = self._app_get_buffer
                            buffer_updated = self._app_buffer_updated
                            continue
                    if size == 0:
                        raise RuntimeError("get_buffer() returned an empty buffer")
                    try:
                        n = sslobj.read(size, buf)
                    except _TLS_WANT:
                        break
                    except ssl.SSLZeroReturnError:
                        eof = True
                        break
                    except ssl.SSLError as exc:
                        self._sync_outgoing()
                        if self._outgoing.pending:
                            self._flush()
                        self._fatal_error(exc, "Fatal error on SSL protocol")
                        return
                    if self._state != _TLS_OPEN or self._app is not app_before:
                        break
                    if n == 0:
                        eof = True
                        break
                    buffer_updated(n)
                    if ll_load_int_relaxed(&self._app_paused) or self._state != _TLS_OPEN:
                        break
                    if not incoming.pending and not sslobj.pending():
                        break
                    if self._app is not app_before:
                        # buffer_updated() handed the connection to another
                        # protocol: the rest is its input. A loop, because the
                        # peer decides how often that happens in one read.
                        if self._app_get_buffer is None:
                            return self._read_app()  # not buffered: takes all of it
                        get_buffer = self._app_get_buffer
                        buffer_updated = self._app_buffer_updated
            elif core is not None:
                # Decrypt into a reusable per-Core scratch buffer so small
                # records skip per-read 16 KiB alloc+shrink and bulk streams
                # avoid per-record bytes allocations + b"".join().
                tbuf = core.tls_buf
                if tbuf is None:
                    tbuf = bytearray(_TLS_SCRATCH_SIZE)
                    core.tls_buf = tbuf
                    core.tls_mv = memoryview(tbuf)
                tmv = core.tls_mv
                cap = PyByteArray_GET_SIZE(tbuf)
                off = 0
                try:
                    while True:
                        if not incoming.pending and not sslobj.pending():
                            break
                        if off == cap:
                            chunk = PyBytes_FromStringAndSize(PyByteArray_AS_STRING(tbuf), off)
                            if first is None:
                                first = chunk
                            elif rest is None:
                                rest = [first, chunk]
                            else:
                                rest.append(chunk)
                            off = 0
                        n = sslobj.read(cap - off, tbuf if off == 0 else tmv[off:])
                        if n == 0:
                            eof = True
                            break
                        off += n
                        if not incoming.pending and not sslobj.pending():
                            break
                except _TLS_WANT:
                    pass
                except ssl.SSLZeroReturnError:
                    eof = True
                except ssl.SSLError as exc:
                    ssl_err = exc
                if off > 0:
                    chunk = PyBytes_FromStringAndSize(PyByteArray_AS_STRING(tbuf), off)
                    if first is None:
                        first = chunk
                    elif rest is None:
                        rest = [first, chunk]
                    else:
                        rest.append(chunk)
                if rest is not None:
                    if self._app_data_received is not None:
                        self._app_data_received(b"".join(rest))
                    else:
                        self._app.data_received(b"".join(rest))
                elif first is not None:
                    if self._app_data_received is not None:
                        self._app_data_received(first)
                    else:
                        self._app.data_received(first)
                if ssl_err is not None:
                    self._sync_outgoing()
                    if self._outgoing.pending:
                        self._flush()
                    self._fatal_error(ssl_err, "Fatal error on SSL protocol")
                    return
            else:
                try:
                    while True:
                        if not incoming.pending and not sslobj.pending():
                            break
                        chunk = sslobj.read(_TLS_READ_SIZE)
                        if not chunk:
                            eof = True
                            break
                        if first is None:
                            first = chunk
                        elif rest is None:
                            rest = [first, chunk]
                        else:
                            rest.append(chunk)
                        if not incoming.pending and not sslobj.pending():
                            break
                except _TLS_WANT:
                    pass
                except ssl.SSLZeroReturnError:
                    eof = True
                except ssl.SSLError as exc:
                    ssl_err = exc
                if rest is not None:
                    if self._app_data_received is not None:
                        self._app_data_received(b"".join(rest))
                    else:
                        self._app.data_received(b"".join(rest))
                elif first is not None:
                    if self._app_data_received is not None:
                        self._app_data_received(first)
                    else:
                        self._app.data_received(first)
                if ssl_err is not None:
                    self._sync_outgoing()
                    if self._outgoing.pending:
                        self._flush()
                    self._fatal_error(ssl_err, "Fatal error on SSL protocol")
                    return
        except (SystemExit, KeyboardInterrupt):
            raise
        except BaseException as exc:
            self._fatal_error(exc, "Fatal error on SSL protocol")
            return
        self._sync_outgoing()
        if self._outgoing.pending:
            if self._state == _TLS_OPEN or self._state == _TLS_SHUTDOWN:
                self._flush_own()
            else:
                self._flush()
        if self._state == _TLS_OPEN and self._backlog is not None:
            self._retry_backlog()
        if eof or self._eof_pending:
            if self._state == _TLS_OPEN:
                if ll_load_int_relaxed(&self._app_paused):
                    self._eof_pending = True
                else:
                    self._eof_pending = False
                    self._deliver_eof()

    cdef void _deliver_eof(self) except *:
        cdef object keep_open, app
        if self._eof_seen:
            return
        self._eof_seen = True
        app = self._app
        try:
            keep_open = app.eof_received()
        except (SystemExit, KeyboardInterrupt):
            raise
        except BaseException as exc:
            self._fatal_error(exc, "protocol.eof_received() call failed.")
            return
        if keep_open:
            self._loop.call_exception_handler({
                "message": "returning true from eof_received() has no effect when using ssl",
                "protocol": app,
            })
        self.close()

    def pause_reading(self):
        if self._core is not None and not owned(self._core):
            return self._core._claimed_call(SSLTransport.pause_reading, (self,))
        if ll_load_int_relaxed(&self._app_paused) or ll_load_int_relaxed(&self._closing):
            return  # closing: the peer's close_notify is still to be read
        ll_store_int_relaxed(&self._app_paused, 1)
        if self._raw is not None:
            self._raw.pause_reading()

    def resume_reading(self):
        if self._core is not None and not owned(self._core):
            return self._core._claimed_call(SSLTransport.resume_reading, (self,))
        if not ll_load_int_relaxed(&self._app_paused):
            return
        ll_store_int_relaxed(&self._app_paused, 0)
        if self._raw is None:
            return
        if self._state != _TLS_OPEN:
            self._resume_raw()
        elif self._incoming.pending <= HIGH_WATER:
            self._resume_raw()
            self._loop.call_soon(self._read_app)
        else:
            # Much is waiting already: first see how much of it the application
            # takes before it pauses again. An application that pauses after
            # every buffer would otherwise take in more with each resume than
            # it gives out, without limit.
            self._loop.call_soon(self._read_app)
            self._loop.call_soon(self._resume_raw)

    def _resume_raw(self):
        if self._raw is not None and not self._own_held and not ll_load_int_relaxed(&self._app_paused):
            self._raw.resume_reading()

    def is_reading(self):
        return not ll_load_int_relaxed(&self._app_paused) and not ll_load_int_relaxed(&self._closing)

    # -- writing -------------------------------------------------------------

    cdef void _flush(self) except *:
        cdef object outgoing = self._outgoing
        cdef object raw = self._raw
        cdef bytes data
        if outgoing.pending and raw is not None:
            data = outgoing.read()
            ll_store_ssize_relaxed(&self._outgoing_snap, 0)
            if type(raw) is Transport:
                (<Transport>raw)._write_bytes_c(data)
            else:
                raw.write(data)

    cdef void _flush_own(self) except *:
        """Send what OpenSSL wrote by itself while it read (a TLS 1.2 peer that
        asks for a renegotiation gets an alert each time). The peer decides how
        much that is, and the application knows nothing of it: while the peer
        does not take it, nothing more is read. It counts only from
        pause_writing() to resume_writing(), and what the application wrote
        does not count, or two peers that both write before they read would
        wait for each other."""
        cdef Py_ssize_t n = self._outgoing.pending
        self._flush()
        if (self._state != _TLS_OPEN and self._state != _TLS_SHUTDOWN) or not getattr(self._raw, "_protocol_paused", False):
            return
        self._own_output += n
        if self._own_output > HIGH_WATER and not self._own_held:
            self._own_held = True   # until resume_writing()
            self._raw.pause_reading()

    def write(self, data):
        if self._core is not None and not owned(self._core):
            return self._core._claimed_call(SSLTransport.write, (self, data))
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError(
                f"data: expecting a bytes-like instance, got {type(data).__name__}"
            )
        if data and self._state == _TLS_OPEN and not self._is_closing_owned():
            self._write(data)

    def writelines(self, list_of_data):
        if self._core is not None and not owned(self._core):
            return self._core._claimed_call(SSLTransport.writelines, (self, list_of_data))
        if self._state != _TLS_OPEN or self._is_closing_owned():
            return
        data = b"".join(list_of_data)
        if data and self._state == _TLS_OPEN and not self._is_closing_owned():
            self._write(data)

    cdef void _queue_backlog(self, bytes chunk) except *:
        if self._backlog is None:
            self._backlog = [chunk]
        else:
            (<list>self._backlog).append(chunk)
        ll_store_ssize_relaxed(&self._backlog_size, self._backlog_size + PyBytes_GET_SIZE(chunk))
        self._maybe_pause_writing()

    cdef void _write(self, object data) except *:
        cdef Py_ssize_t total, n, written = 0, end
        cdef object raw_view = None, view = None, sub = None
        cdef bytes rem_bytes, want_rem = None
        cdef bint is_mv = False, prev_defer = False, own_mv = False, finish_pause = False
        cdef bint chunked = False, need_flush = False
        cdef object fatal_exc = None
        if self._backlog is not None:
            self._queue_backlog(bytes(data))
            return
        if type(data) is bytes:
            total = PyBytes_GET_SIZE(data)
            if total == 0:
                return
            if total <= _TLS_WRITE_CHUNK and not self._outgoing.pending:
                try:
                    while written < total:
                        if written == 0:
                            sub = data
                        else:
                            if raw_view is None:
                                raw_view = memoryview(data)
                            sub = raw_view[written:]
                        n = self._sslobj.write(sub)
                        if sub is not data:
                            sub.release()
                            sub = None
                        if n <= 0:
                            break
                        written += n
                except _TLS_WANT:
                    self._sync_outgoing()
                    if sub is not None and sub is not data:
                        rem_bytes = bytes(sub)
                        sub.release()
                    elif written == 0:
                        rem_bytes = <bytes>data
                    else:
                        rem_bytes = (<bytes>data)[written:]
                    sub = None
                    if raw_view is not None:
                        raw_view.release()
                    self._queue_backlog(rem_bytes)
                    self._flush()
                    return
                except (SystemExit, KeyboardInterrupt):
                    if sub is not None and sub is not data:
                        sub.release()
                    if raw_view is not None:
                        raw_view.release()
                    raise
                except BaseException as exc:
                    self._sync_outgoing()
                    if sub is not None and sub is not data:
                        sub.release()
                    sub = None
                    if raw_view is not None:
                        raw_view.release()
                    self._fatal_error(exc, "Fatal error on SSL protocol")
                    return
                if raw_view is not None:
                    raw_view.release()
                self._sync_outgoing()
                self._flush()
                return
            view = data
        elif type(data) is bytearray:
            total = PyByteArray_GET_SIZE(data)
            view = data
        else:
            raw_view = memoryview(data)
            if not raw_view.c_contiguous:
                raw_view.release()
                raise BufferError("memoryview: underlying buffer is not C-contiguous")
            if raw_view.ndim != 1 or raw_view.format != "B":
                view = raw_view.cast("B")
            else:
                view = raw_view
            total = view.nbytes
            is_mv = True
            own_mv = True
        if total == 0:
            if own_mv:
                if view is not raw_view:
                    view.release()
                raw_view.release()
            return
        try:
            if self._outgoing.pending:
                self._flush_own()
                if self._state != _TLS_OPEN or self._is_closing_owned():
                    return
                if self._backlog is not None:
                    rem_bytes = bytes(view)
                    if own_mv:
                        if view is not raw_view:
                            view.release()
                        raw_view.release()
                        own_mv = False
                    self._queue_backlog(rem_bytes)
                    return
                if type(data) is bytearray:
                    total = PyByteArray_GET_SIZE(data)
                    if total == 0:
                        return
            if total > _TLS_WRITE_CHUNK:
                chunked = True
                if not is_mv:
                    raw_view = memoryview(view)
                    view = raw_view
                    own_mv = True
                prev_defer = self._defer_pause
                if not prev_defer:
                    self._defer_pause = True
                    finish_pause = True
                try:
                    while written < total:
                        end = written + _TLS_WRITE_CHUNK
                        if end > total:
                            end = total
                        while written < end:
                            sub = view[written:end]
                            try:
                                n = self._sslobj.write(sub)
                            except _TLS_WANT:
                                self._sync_outgoing()
                                want_rem = view[written:].tobytes()
                                sub.release()
                                sub = None
                                break
                            except (SystemExit, KeyboardInterrupt):
                                raise
                            except BaseException as exc:
                                self._sync_outgoing()
                                sub.release()
                                sub = None
                                fatal_exc = exc
                                break
                            sub.release()
                            sub = None
                            if n <= 0:
                                self._sync_outgoing()
                                need_flush = True
                                break
                            written += n
                        if fatal_exc is not None or want_rem is not None or need_flush:
                            break
                        self._sync_outgoing()
                        self._flush()
                        if self._state != _TLS_OPEN or self._is_closing_owned():
                            break
                finally:
                    if sub is not None:
                        sub.release()
                        sub = None
                    if finish_pause:
                        self._defer_pause = False
            else:
                try:
                    while written < total:
                        if written == 0:
                            sub = view
                        else:
                            if not is_mv:
                                raw_view = memoryview(view)
                                view = raw_view
                                is_mv = True
                                own_mv = True
                            sub = view[written:]
                        n = self._sslobj.write(sub)
                        if is_mv and sub is not view:
                            sub.release()
                        sub = None
                        if n <= 0:
                            break
                        written += n
                except _TLS_WANT:
                    self._sync_outgoing()
                    if is_mv and sub is not view and sub is not None:
                        rem_bytes = bytes(sub)
                        sub.release()
                    elif written == 0:
                        rem_bytes = bytes(view)
                    else:
                        rem_bytes = bytes(view[written:])
                    sub = None
                    if own_mv:
                        if view is not raw_view:
                            view.release()
                        raw_view.release()
                        own_mv = False
                    self._queue_backlog(rem_bytes)
                    self._flush()
                    return
                except (SystemExit, KeyboardInterrupt):
                    raise
                except BaseException as exc:
                    self._sync_outgoing()
                    if is_mv and sub is not view and sub is not None:
                        sub.release()
                    sub = None
                    if own_mv:
                        if view is not raw_view:
                            view.release()
                        raw_view.release()
                        own_mv = False
                    self._fatal_error(exc, "Fatal error on SSL protocol")
                    return
                self._sync_outgoing()
        finally:
            if is_mv and sub is not view and sub is not None:
                sub.release()
            sub = None
            if own_mv:
                if view is not raw_view:
                    view.release()
                raw_view.release()
        if chunked:
            if fatal_exc is not None:
                self._fatal_error(fatal_exc, "Fatal error on SSL protocol")
            else:
                if want_rem is not None:
                    self._queue_backlog(want_rem)
                    self._flush()
                elif need_flush:
                    self._flush()
                if finish_pause:
                    self._finish_deferred_pause()
            return
        self._flush()

    cdef void _retry_backlog(self) except *:
        cdef list backlog = <list>self._backlog
        cdef Py_ssize_t i, m = PyList_GET_SIZE(backlog), total, n, written, rem
        cdef bytes data
        self._backlog = None
        ll_store_ssize_relaxed(&self._backlog_size, 0)
        for i in range(m):
            data = <bytes>backlog[i]
            total = PyBytes_GET_SIZE(data)
            written = 0
            try:
                while written < total:
                    n = self._sslobj.write(data if written == 0 else data[written:])
                    if n <= 0:
                        break
                    written += n
            except _TLS_WANT:
                if written > 0:
                    backlog[i] = data[written:]
                self._backlog = backlog[i:]
                rem = 0
                for data in self._backlog:
                    rem += PyBytes_GET_SIZE(data)
                ll_store_ssize_relaxed(&self._backlog_size, rem)
                break
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                self._sync_outgoing()
                self._fatal_error(exc, "Fatal error on SSL protocol")
                return
        self._sync_outgoing()
        self._flush()
        self._maybe_resume_writing()

    def can_write_eof(self):
        return False

    def write_eof(self):
        raise NotImplementedError("TLS does not support half-closed connections")

    cdef inline Py_ssize_t _total_buffered(self) except -1:
        cdef object raw = self._raw
        cdef Py_ssize_t size = self._outgoing.pending + self._backlog_size
        if raw is not None:
            if type(raw) is Transport:
                size += (<Transport>raw)._buffered()
            else:
                size += raw.get_write_buffer_size()
        return size

    def get_write_buffer_size(self):
        cdef object raw
        cdef Py_ssize_t size = ll_load_ssize_relaxed(&self._outgoing_snap) + ll_load_ssize_relaxed(&self._backlog_size)
        with cython.critical_section(self):
            raw = self._raw
        if raw is not None:
            size += raw.get_write_buffer_size()
        return size

    def get_write_buffer_limits(self):
        cdef object raw
        cdef Py_ssize_t low, high
        with cython.critical_section(self):
            raw = self._raw
            low = self._low
            high = self._high
        if raw is None:
            return (low, high)
        return raw.get_write_buffer_limits()

    def set_write_buffer_limits(self, high=None, low=None):
        cdef object raw
        cdef tuple lims
        if self._core is not None and not owned(self._core):
            return self._core._claimed_call(SSLTransport.set_write_buffer_limits, (self, high, low))
        raw = self._raw
        if raw is not None:
            raw.set_write_buffer_limits(high, low)
            lims = raw.get_write_buffer_limits()
            with cython.critical_section(self):
                self._low = <Py_ssize_t>lims[0]
                self._high = <Py_ssize_t>lims[1]
                self._limits_set = True
        else:
            if high is None:
                high = HIGH_WATER if low is None else 4 * low
            if low is None:
                low = high // 4
            if not high >= low >= 0:
                raise ValueError(f"high ({high!r}) must be >= low ({low!r}) must be >= 0")
            with cython.critical_section(self):
                self._high = high
                self._low = low
                self._limits_set = True
        self._maybe_pause_writing()

    # -- closing -------------------------------------------------------------

    cdef inline bint _is_closing_owned(self) except -1:
        cdef object raw, is_closing
        if ll_load_int_relaxed(&self._closing):
            return True
        raw = self._raw
        if raw is None:
            return False
        if type(raw) is Transport:
            return bool(ll_load_int_relaxed(&(<Transport>raw).closing))
        is_closing = getattr(raw, "is_closing", None)
        return bool(is_closing()) if is_closing is not None else False

    cdef inline bint _is_closing_c(self) except -1:
        cdef object raw, is_closing
        if ll_load_int_relaxed(&self._closing):
            return True
        with cython.critical_section(self):
            raw = self._raw
        if raw is None:
            return False
        if type(raw) is Transport:
            return bool(ll_load_int_relaxed(&(<Transport>raw).closing))
        is_closing = getattr(raw, "is_closing", None)
        return bool(is_closing()) if is_closing is not None else False

    def _is_own_closing(self):
        return bool(ll_load_int_relaxed(&self._closing))

    def is_closing(self):
        return bool(self._is_closing_c())

    cdef void _close_owned(self) except *:
        cdef object raw
        if ll_load_int_relaxed(&self._closing):
            return
        ll_store_int_relaxed(&self._closing, 1)
        raw = self._raw
        if raw is None:
            self._state = _TLS_CLOSED
            self._cancel_timer()
            return
        if self._state != _TLS_OPEN or self._loop.is_closed():
            self._state = _TLS_CLOSED
            self._backlog = None
            ll_store_ssize_relaxed(&self._backlog_size, 0)
            self._cancel_timer()
            if not self._loop.is_closed():
                raw.abort()
            return
        self._state = _TLS_SHUTDOWN
        self._timer = self._loop.call_later(
            self._shutdown_timeout, self._shutdown_timed_out
        )
        ll_store_int_relaxed(&self._app_paused, 0)
        if not self._own_held:
            raw.resume_reading()  # read the peer's close_notify unless held for own-output backpressure
        self._do_shutdown()

    def close(self):
        cdef Core core = self._core
        if core is not None:
            core.run_owned_or_schedule(self._close_owned_cb)
        else:
            self._close_owned()

    def _close_owned_cb(self):
        self._close_owned()

    cdef void _do_shutdown(self) except *:
        try:
            while self._sslobj.read(_TLS_READ_SIZE):
                pass
        except _TLS_SHUTDOWN_SKIP:
            pass
        except (SystemExit, KeyboardInterrupt):
            raise
        except BaseException:
            pass
        self._sync_outgoing()
        if self._outgoing.pending:
            self._flush_own()
        if self._backlog is not None:
            self._retry_backlog()
            if self._state != _TLS_SHUTDOWN or self._backlog is not None:
                return
        try:
            self._sslobj.unwrap()
        except _TLS_WANT:
            self._sync_outgoing()
            if self._outgoing.pending:
                self._flush_own()
            if self._eof_seen or self._eof_pending or self._raw is None:
                self._finish_shutdown()
            return
        except (SystemExit, KeyboardInterrupt):
            raise
        except BaseException:
            pass
        self._sync_outgoing()
        if self._outgoing.pending:
            self._flush_own()
        self._finish_shutdown()

    cdef void _finish_shutdown(self) except *:
        if self._raw is not None:
            self._raw.close()

    def _shutdown_timed_out(self):
        cdef object raw
        self._timer = None
        raw = self._raw
        if raw is not None:
            if hasattr(raw, "_force_close"):
                raw._force_close(TimeoutError("SSL shutdown timed out"))
            else:
                raw.abort()

    def abort(self):
        cdef Core core = self._core
        if core is not None:
            core.run_owned_or_schedule(self._abort_owned_cb)
        else:
            self._force_close(None)

    def _abort_owned_cb(self):
        self._force_close(None)

    def _force_close(self, exc):
        cdef object raw
        if self._core is not None and not owned(self._core):
            return self._core._claimed_call(SSLTransport._force_close, (self, exc))
        ll_store_int_relaxed(&self._closing, 1)
        self._state = _TLS_CLOSED
        self._backlog = None
        ll_store_ssize_relaxed(&self._backlog_size, 0)
        self._cancel_timer()
        raw = self._raw
        if raw is None:
            self._close_exc = exc
        elif hasattr(raw, "_force_close"):
            raw._force_close(exc)
        else:
            raw.abort()

    cdef void _fatal_error(self, object exc, object message) except *:
        cdef object raw
        if not isinstance(exc, OSError):
            self._loop.call_exception_handler({
                "message": message,
                "exception": exc,
                "transport": self,
                "protocol": self._app,
            })
        ll_store_int_relaxed(&self._closing, 1)
        self._state = _TLS_CLOSED
        self._backlog = None
        ll_store_ssize_relaxed(&self._backlog_size, 0)
        self._cancel_timer()
        raw = self._raw
        if raw is None:
            self._close_exc = exc
        elif hasattr(raw, "_force_close"):
            raw._force_close(exc)
        else:
            raw.abort()

    # -- info ----------------------------------------------------------------

    def get_extra_info(self, name, default=None):
        cdef object raw, val
        with cython.critical_section(self):
            val = self._extra.get(name, _MISSING)
            raw = self._raw
        if val is not _MISSING:
            return val
        if raw is not None:
            return raw.get_extra_info(name, default)
        return default

    def get_protocol(self):
        with cython.critical_section(self):
            return self._app

    def set_protocol(self, protocol):
        if self._core is not None and not owned(self._core):
            return self._core._claimed_call(SSLTransport.set_protocol, (self, protocol))
        self._set_app_protocol(protocol)

    @property
    def _start_tls_compatible(self):
        return True

    _sendfile_compatible = True
