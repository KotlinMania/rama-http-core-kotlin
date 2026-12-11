// port-lint: tests mock.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.h2support.h2support.src.mock

import io.github.kotlinmania.h2support.h2.SendError
import io.github.kotlinmania.h2support.h2.frame
import io.github.kotlinmania.h2support.h2.frame.Frame
import io.github.kotlinmania.h2support.h2.proto.Error
import io.github.kotlinmania.h2support.h2support.src.Codec
import io.github.kotlinmania.h2support.h2support.src.SendFrame
import io.github.kotlinmania.h2support.h2support.src.assert.assertFrameEq
import io.github.kotlinmania.h2support.h2support.src.frames.ping
import io.github.kotlinmania.h2support.h2support.src.frames.pong
import io.github.kotlinmania.parkinglot.Mutex
import io.github.kotlinmania.ramacore.Extensions
import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramacore.ExtensionsRef
import io.github.kotlinmania.ramacore.bytes.Buf
import io.github.kotlinmania.ramacore.futures.Ready
import io.github.kotlinmania.ramacore.futures.StreamExt
import io.github.kotlinmania.ramacore.futures.future.pollFn
import io.github.kotlinmania.ramacore.futures.task.noopWaker
import io.github.kotlinmania.ramacore.stream.Stream
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.io.cursor.Cursor
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.ops.range.Bound
import io.github.kotlinmania.rustlang.core.ops.range.RangeBounds
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.task.wake.Waker
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncReadExt
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.tokio.io.AsyncWriteExt
import io.github.kotlinmania.tokio.io.ReadBuf
import io.github.kotlinmania.tokio.time.sleep

public typealias Item = Result<Frame, Error>

/**
 * A mock I/O
 */
public open class Mock(
    public var pipe: Pipe,
    internal var extensions: Extensions,
) : ExtensionsRef,
    ExtensionsMut,
    AsyncRead,
    AsyncWrite,
    AutoCloseable {
    override fun toString(): String = "Mock(pipe=$pipe, extensions=$extensions)"

    override fun close() {
        this.drop()
    }

    public open fun extensions(): Extensions = this.extensions

    public open fun extensionsMut(): Extensions = this.extensions

    // ===== impl Mock =====
    public open fun pollRead(cx: Context, buf: ReadBuf): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> {
        check(buf.remaining() > 0) { "attempted read with zero length buffer... wut?" }
        val me = this.pipe.inner.lock()
        if ((me).deref().unexpectedEof) {
            return Poll.Ready(Result.Err(io.github.kotlinmania.rustlang.core.io.error.Error.new(ErrorKind.UnexpectedEof, "Simulate an unexpected eof error")))
        }
        if ((me).deref().rx.isEmpty()) {
            if ((me).deref().closed) {
                return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            }
            (me).deref().rxTask = cx.waker().clone()
            return Poll.Pending
        }
        val n = minOf(buf.remaining(), (me).deref().rx.len())
        buf.putSlice((((me).deref().rx).asSlice().subList(0, n)))
        (me).deref().rx.drain(run { val rEnd: Int = n; object : RangeBounds<Int> { override fun startBound(): Bound<Int> = Bound.Unbounded(); override fun endBound(): Bound<Int> = Bound.Excluded(rEnd) } })
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }

    public open fun pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error>> {
        var buf1 = buf
        val me = this.pipe.inner.lock()
        if ((me).deref().closed) {
            return Poll.Ready(Result.Ok(buf1.size))
        }
        if ((me).deref().txRem == 0) {
            (me).deref().txRemTask = cx.waker().clone()
            return Poll.Pending
        }
        if (buf1.size > (me).deref().txRem) {
            buf1 = ((buf1).subList(0, (me).deref().txRem))
        }
        (me).deref().tx.extend(buf1)
        (me).deref().txRem -= buf1.size
        when (val matchVal = (me).deref().txTask.also { (me).deref().txTask = null }) {
            null -> {}
            else -> {
                val task = matchVal
                task.wake()
            }
        }
        return Poll.Ready(Result.Ok(buf1.size))
    }

    public open fun pollFlush(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> = Poll.Ready(Result.Ok<Unit, Any?>(Unit))

    public open fun pollShutdown(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> = Poll.Ready(Result.Ok<Unit, Any?>(Unit))

    public open fun drop() {
        val me = this.pipe.inner.lock()
        (me).deref().closed = true
        when (val matchVal = (me).deref().txTask.also { (me).deref().txTask = null }) {
            null -> {}
            else -> {
                val task = matchVal
                task.wake()
            }
        }
    }

    public companion object
}

public open class Handle internal constructor(
    codecCtorArg: Codec<Pipe>,
) : Stream,
    AsyncRead,
    AsyncWrite,
    AutoCloseable {
    public var codec: Codec<Pipe> = codecCtorArg
        internal set

    override fun toString(): String = "Handle(codec=$codec)"

    override fun close() {
        this.drop()
    }

    // ===== impl Handle =====

    /**
     * Get a mutable reference to inner Codec.
     */
    public open fun codecMut(): kotlin.reflect.KMutableProperty0<Codec<Pipe>> {
        return this::codec
    }

    public open fun closeWithoutNotify() {
        val me = this.codec.getMut().inner.lock()
        me.unexpectedEof = true
    }

    /**
     * Send a frame
     */
    public open fun send(item: SendFrame): Result<Unit, SendError> {
        // Queue the frame
        this.codec.buffer(item).unwrap()
        // Flush the frame
        when (val tryResult = pollFn({ cx ->
            val p = this.codec.flush(cx)
            check(p.isReady())
            p
        })) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, SendError>(tryResult.errValue())
        }
        return Result.Ok<Unit, SendError>(Unit)
    }

    /**
     * Writes the client preface
     */
    public open fun writePreface() {
        this.codec.getMut().writeAll(PREFACE).unwrap()
    }

    /**
     * Read the client preface
     */
    public open fun readPreface(): Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error> {
        val buf = Vec.fromElem(0u.toUByte(), PREFACE.size, PrimitiveLayouts.U8)
        when (val tryResult = this.readExact(buf)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue())
        }
        check(buf.asSlice() == PREFACE)
        return Result.Ok<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(Unit)
    }

    public open fun recvFrame(expected: Frame) {
        val frame = this.next()!!.unwrap()
        assertFrameEq(frame, expected)
    }

    public open fun sendFrame(frame: SendFrame) {
        this.send(frame).unwrap()
    }

    public open fun recvEof() {
        val frame = this.next()
        check(frame == null)
    }

    public open fun sendBytes(data: List<UByte>) {
        val buf = data.into()
        val buf1 = Cursor.new(buf)
        pollFn({ cx ->
            while (buf1.hasRemaining()) {
                val res = Pin.new(this.codec.getMut()).pollWrite(cx, buf1.chunk()).mapErr({ e -> error("write err=$e") })
                val n = ready(res).unwrap()
                buf1.advance(n)
            }
            Poll.Ready(Unit)
        })
    }

    /**
     * Perform the H2 handshake
     */
    public open fun assertClientHandshake(): frame.Settings = this.assertClientHandshakeWithSettings(frame.Settings.default())

    /**
     * Perform the H2 handshake
     */
    public open fun assertClientHandshakeWithSettings(settings: frame.Settings): frame.Settings {
        val settings1 = settings
        // Send a settings frame
        this.send(settings1.into()).unwrap()
        this.readPreface().unwrap()
        val settings3 =
            when (val matchVal = this.next()) {
                null -> {
                    error("unexpected EOF")
                }
                else -> {
                    val frame = matchVal
                    when (val matchVal1 = frame.unwrap()) {
                        is Frame.Settings -> {
                            val (settings2) = matchVal1
                            // Send the ACK
                            val ack = frame.Settings.ack()
                            // Note: Don't unwrap?
                            this.send(ack.into()).unwrap()
                            settings2
                        }
                        else -> {
                            val frame1 = matchVal1
                            error("unexpected frame; frame=$frame1")
                        }
                    }
                }
            }
        val frame2 = this.next()!!.unwrap()
        val f1 = when (frame2) {
            is frame.Frame.Settings -> {
                val (v) = frame2
                v
            }
            else -> {
                val f = frame2
                error("expected SETTINGS; actual=$f")
            }
        }
        // Is ACK
        check(f1.flags.isAck())
        return settings3
    }

    /**
     * Perform the H2 handshake
     */
    public open fun assertServerHandshake(): frame.Settings = this.assertServerHandshakeWithSettings(frame.Settings.default())

    /**
     * Perform the H2 handshake
     */
    public open fun assertServerHandshakeWithSettings(settings: frame.Settings): frame.Settings {
        this.writePreface()
        val settings1 = settings
        this.send(settings1.into()).unwrap()
        val frame = (this.next() ?: error("unexpected EOF")).unwrap()
        val settings2 = when (frame) {
            is frame.Frame.Settings -> {
                val (v) = frame
                v
            }
            else -> {
                val f = frame
                error("expected SETTINGS; actual=$f")
            }
        }
        // Send the ACK
        val ack = frame.Settings.ack()
        // Note: Don't unwrap?
        this.send(ack.into()).unwrap()
        val frame1 = this.next()
        val f2 = when (val matchVal = frame1.unwrap().unwrap()) {
            is frame.Frame.Settings -> {
                val (v1) = matchVal
                v1
            }
            else -> {
                val f1 = matchVal
                error("expected SETTINGS; actual=$f1")
            }
        }
        // Is ACK
        check(f2.flags.isAck())
        return settings2
    }

    public open fun pingPong(payload: UByteArray) {
        this.sendFrame(ping(payload))
        this.recvFrame(ping(payload).pong())
    }

    public open fun bufferBytes(num: Int) {
        // Set txRem to num
        run {
            val i = this.codec.getMut().inner.lock()
            i.txRem = num
        }
        pollFn(closure@{ cx ->
            run {
                val inner = this.codec.getMut().inner.lock()
                if (inner.txRem == 0) {
                    inner.txRem = Int.MAX_VALUE
                } else {
                    inner.txTask = cx.waker().clone()
                    return@closure Poll.Pending
                }
            }
            Poll.Ready(Unit)
        })
    }

    public open fun unboundedBytes() {
        val i = this.codec.getMut().inner.lock()
        i.txRem = Int.MAX_VALUE
        when (val matchVal = i.txRemTask.take()) {
            null -> {}
            else -> {
                val task = matchVal
                task.wake()
            }
        }
    }

    public open fun pollNext(cx: Context): Poll<Result<Frame, Error>?> = Pin.new(this.codec).pollNext(cx)

    public open fun sizeHint(): Pair<Int, Int?> = this.codec.sizeHint()

    public open fun pollRead(cx: Context, buf: ReadBuf): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> = Pin.new(this.codec.getMut()).pollRead(cx, buf)

    public open fun pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error>> = Pin.new(this.codec.getMut()).pollWrite(cx, buf)

    public open fun pollFlush(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> = Pin.new(this.codec.getMut()).pollFlush(cx)

    public open fun pollShutdown(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> = Pin.new(this.codec.getMut()).pollShutdown(cx)

    public override fun isWriteVectored(): Boolean = this.codec.getRef().isWriteVectored()

    public override fun pollWriteVectored(cx: Context, bufs: List<IoSlice>): Poll<Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error>> = Pin.new(this.codec.getMut()).pollWriteVectored(cx, bufs)

    public open fun drop() {
        // Shutdown *shouldn't* need a real Waker...
        val waker = noopWaker()
        val cx = Context.fromWaker(waker)
        check(this.codec.shutdown(cx).isReady())
        val me = this.codec.getMut().inner.lock()
        me.closed = true
        when (val matchVal = me.rxTask.take()) {
            null -> {}
            else -> {
                val task = matchVal
                task.wake()
            }
        }
    }

    public companion object {
        public operator fun invoke(
            codec: Codec<Pipe>,
        ): Handle = Handle(
            codecCtorArg = codec,
        )
    }
}

public open class Pipe internal constructor(
    innerCtorArg: Mutex<Inner>,
) : AsyncRead,
    AsyncWrite {
    public var inner: Mutex<Inner> = innerCtorArg
        internal set

    override fun toString(): String = "Pipe(inner=$inner)"

    // ===== impl Pipe =====
    public open fun pollRead(cx: Context, buf: ReadBuf): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> {
        check(buf.remaining() > 0) { "attempted read with zero length buffer... wut?" }
        val me = this.inner.lock()
        if ((me).deref().tx.isEmpty()) {
            if ((me).deref().closed) {
                return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            }
            (me).deref().txTask = cx.waker().clone()
            return Poll.Pending
        }
        val n = minOf(buf.remaining(), (me).deref().tx.len())
        buf.putSlice((((me).deref().tx).asSlice().subList(0, n)))
        (me).deref().tx.drain(run { val rEnd: Int = n; object : RangeBounds<Int> { override fun startBound(): Bound<Int> = Bound.Unbounded(); override fun endBound(): Bound<Int> = Bound.Excluded(rEnd) } })
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }

    public open fun pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error>> {
        val me = this.inner.lock()
        (me).deref().rx.extend(buf)
        when (val matchVal = (me).deref().rxTask.also { (me).deref().rxTask = null }) {
            null -> {}
            else -> {
                val task = matchVal
                task.wake()
            }
        }
        return Poll.Ready(Result.Ok(buf.size))
    }

    public open fun pollFlush(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> = Poll.Ready(Result.Ok<Unit, Any?>(Unit))

    public open fun pollShutdown(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> = Poll.Ready(Result.Ok<Unit, Any?>(Unit))

    public companion object {
        public operator fun invoke(
            inner: Mutex<Inner>,
        ): Pipe = Pipe(
            innerCtorArg = inner,
        )
    }
}

public open class Inner internal constructor(
    rxCtorArg: Vec<UByte, Global>,
    /**
     * Notify when data is ready to be received.
     */
    public var rxTask: Waker?,
    txCtorArg: Vec<UByte, Global>,
    /**
     * Notify when data is written. This notifies the test case waiters.
     */
    public var txTask: Waker?,
    /**
     * Number of bytes that can be written before `write` returns `Poll.Pending`.
     */
    public var txRem: Int,
    /**
     * Task to notify when write capacity becomes available.
     */
    public var txRemTask: Waker?,
    /**
     * True when the pipe is closed.
     */
    public var closed: Boolean,
    /**
     * Trigger an `UnexpectedEof` error on read
     */
    public var unexpectedEof: Boolean,
) {
    /**
     * Data written by the test case to the h2 lib.
     */
    public var rx: Vec<UByte, Global> = rxCtorArg
        internal set

    /**
     * Data written by the `h2` library to be read by the test case.
     */
    public var tx: Vec<UByte, Global> = txCtorArg
        internal set

    override fun toString(): String = "Inner(rx=$rx, rxTask=$rxTask, tx=$tx, txTask=$txTask, txRem=$txRem, txRemTask=$txRemTask, closed=$closed, unexpectedEof=$unexpectedEof)"

    public companion object {
        public operator fun invoke(
            rx: Vec<UByte, Global>,
            rxTask: Waker?,
            tx: Vec<UByte, Global>,
            txTask: Waker?,
            txRem: Int,
            txRemTask: Waker?,
            closed: Boolean,
            unexpectedEof: Boolean,
        ): Inner = Inner(
            rxCtorArg = rx,
            rxTask = rxTask,
            txCtorArg = tx,
            txTask = txTask,
            txRem = txRem,
            txRemTask = txRemTask,
            closed = closed,
            unexpectedEof = unexpectedEof,
        )
    }
}

public val PREFACE: List<UByte> = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".encodeToByteArray().map { it.toUByte() }

/**
 * Create a new mock and handle
 */
public fun new(): Pair<Mock, Handle> = newWithWriteCapacity(Int.MAX_VALUE)

/**
 * Create a new mock and handle allowing up to `cap` bytes to be written.
 */
public fun newWithWriteCapacity(cap: Int): Pair<Mock, Handle> {
    val inner = Mutex.new(Inner(rx = Vec.new<UByte>(PrimitiveLayouts.U8), rxTask = null, tx = Vec.new<UByte>(PrimitiveLayouts.U8), txTask = null, txRem = cap, txRemTask = null, closed = false, unexpectedEof = false))
    val mock = Mock(pipe = Pipe(inner = inner.clone()), extensions = Extensions.default())
    val handle = Handle(codec = new(Pipe(inner = inner)))
    return Pair(mock, handle)
}

public fun idleMs(ms: ULong) {
    sleep(Duration.fromMillis(ms))
}
