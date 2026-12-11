// port-lint: source h2/codec/framed_write.rs
package io.github.kotlinmania.ramahttpcore.h2.codec.framedwrite

import io.github.kotlinmania.ramacore.Extensions
import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramacore.ExtensionsRef
import io.github.kotlinmania.ramacore.bytes.Buf
import io.github.kotlinmania.ramacore.bytes.BufMut
import io.github.kotlinmania.ramacore.bytes.BytesMut
import io.github.kotlinmania.ramacore.stream.io.pollWriteBuf
import io.github.kotlinmania.ramacore.telemetry.traceSpan
import io.github.kotlinmania.ramacore.telemetry.tracing.debug
import io.github.kotlinmania.ramacore.telemetry.tracing.trace
import io.github.kotlinmania.ramahttpcore.h2.codec.error.UserError
import io.github.kotlinmania.ramahttpcore.h2.codec.pollFlush
import io.github.kotlinmania.ramahttpcore.proto.h1.io.remaining
import io.github.kotlinmania.ramahttptypes.proto.h2.frame
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.DEFAULT_MAX_FRAME_SIZE
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Frame
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.FrameSize
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.HEADER_LEN
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.MAX_MAX_FRAME_SIZE
import io.github.kotlinmania.ramahttptypes.proto.h2.hpack
import io.github.kotlinmania.rustlang.core.io.cursor.Cursor
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.tokio.io.ReadBuf

public open class FramedWrite<T, B>(
    /**
     * Upstream `AsyncWrite`
     */
    public var inner: T,
    public var finalFlushDone: Boolean,
    public var encoder: Encoder<B>,
) {
    override fun toString(): String = "FramedWrite(inner=$inner, finalFlushDone=$finalFlushDone, encoder=$encoder)"

    /**
     * Returns the max frame size that can be sent
     */
    public open fun maxFrameSize(): Int = this.encoder.maxFrameSize()

    /**
     * Set the peer's max frame size.
     */
    public open fun setMaxFrameSize(value: Int) {
        check(value <= MAX_MAX_FRAME_SIZE.toInt())
        this.encoder.maxFrameSize = ((value as Any?) as FrameSize)
    }

    /**
     * Set the peer's header table size.
     */
    public open fun setHeaderTableSize(value: Int) {
        this.encoder.hpack.updateMaxSize(value)
    }

    /**
     * Retrieve the last data frame that has been sent
     */
    public open fun takeLastDataFrame(): io.github.kotlinmania.ramahttptypes.proto.h2.frame.Data<B>? = this.encoder.lastDataFrame.also { this.encoder.lastDataFrame = null }

    public open fun getMut(): kotlin.reflect.KMutableProperty0<T> {
        return this::inner
    }

    // We never project the Pin to `B`.

    public companion object {
        // Note: Make generic
        public fun <T, B> new(inner: T): FramedWrite<T, B> where T : AsyncWrite, B : Buf {
            val chainThreshold =
                if (inner.isWriteVectored()) {
                    CHAIN_THRESHOLD
                } else {
                    CHAIN_THRESHOLD_WITHOUT_VECTORED_IO
                }
            return FramedWrite(inner = inner, finalFlushDone = false, encoder = Encoder(hpack = io.github.kotlinmania.ramahttptypes.proto.h2.hpack.Encoder.default(), buf = Cursor.new(BytesMut.withCapacity(DEFAULT_BUFFER_CAPACITY)), next = null, lastDataFrame = null, maxFrameSize = DEFAULT_MAX_FRAME_SIZE, chainThreshold = chainThreshold, minBufferCapacity = chainThreshold + HEADER_LEN))
        }
    }
}

public open class Encoder<B> internal constructor(
    /**
     * HPACK encoder
     */
    public var hpack: io.github.kotlinmania.ramahttptypes.proto.h2.hpack.Encoder,
    bufCtorArg: Cursor<BytesMut>,
    /**
     * Next frame to encode
     */
    public var next: Next<B>?,
    /**
     * Last data frame
     */
    public var lastDataFrame: io.github.kotlinmania.ramahttptypes.proto.h2.frame.Data<B>?,
    /**
     * Max frame size, this is specified by the peer
     */
    internal var maxFrameSize: FrameSize,
    /**
     * Chain payloads bigger than this.
     */
    public var chainThreshold: Int,
    /**
     * Min buffer required to attempt to write a frame
     */
    public var minBufferCapacity: Int,
) {
    /**
     * Write buffer
     *
     * Note: Should this be a ring buffer?
     */
    public var buf: Cursor<BytesMut> = bufCtorArg
        internal set

    override fun toString(): String = "Encoder(hpack=$hpack, buf=$buf, next=$next, lastDataFrame=$lastDataFrame, maxFrameSize=$maxFrameSize, chainThreshold=$chainThreshold, minBufferCapacity=$minBufferCapacity)"

    public open fun maxFrameSize(): Int = this.maxFrameSize.toInt()

    public companion object {
        public operator fun <B> invoke(
            hpack: io.github.kotlinmania.ramahttptypes.proto.h2.hpack.Encoder,
            buf: Cursor<BytesMut>,
            next: Next<B>?,
            lastDataFrame: io.github.kotlinmania.ramahttptypes.proto.h2.frame.Data<B>?,
            maxFrameSize: FrameSize,
            chainThreshold: Int,
            minBufferCapacity: Int,
        ): Encoder<B> = Encoder<B>(
            hpack = hpack,
            bufCtorArg = buf,
            next = next,
            lastDataFrame = lastDataFrame,
            maxFrameSize = maxFrameSize,
            chainThreshold = chainThreshold,
            minBufferCapacity = minBufferCapacity,
        )
    }
}

public sealed class Next<B> {
    public data class Data<B>(
        public var value: io.github.kotlinmania.ramahttptypes.proto.h2.frame.Data<B>,
    ) : Next<B>()
    public data class Continuation<B>(
        public var value: io.github.kotlinmania.ramahttptypes.proto.h2.frame.Continuation,
    ) : Next<B>()
}

/**
 * Initialize the connection with this amount of write buffer.
 *
 * The minimum MAX_FRAME_SIZE is 16kb, so always be able to send a HEADERS
 * frame that big.
 */
public val DEFAULT_BUFFER_CAPACITY: Int = 16 * 1024

/**
 * Chain payloads bigger than this when vectored I/O is enabled. The remote
 * will never advertise a max frame size less than this (well, the spec says
 * the max frame size can't be less than 16kb, so not even close).
 */
public val CHAIN_THRESHOLD: Int = 256

/**
 * Chain payloads bigger than this when vectored I/O is **not** enabled.
 * A larger value in this scenario will reduce the number of small and
 * fragmented data being sent, and hereby improve the throughput.
 */
public val CHAIN_THRESHOLD_WITHOUT_VECTORED_IO: Int = 1024

/**
 * Returns `Ready` when `send` is able to accept a frame
 *
 * Calling this function may result in the current contents of the buffer
 * to be flushed to `T`.
 */
public fun <T, B> FramedWrite<T, B>.pollReady(cx: Context): Poll<Result<Unit, Error>> where T : AsyncWrite, B : Buf {
    if (!this.encoder.hasCapacity()) {
        when (val tryResult = when (val matchVal = this.flush(cx)) {
            is Poll.Ready -> {
                val (r) = matchVal
                r
            }
            Poll.Pending -> {
                return Poll.Pending
            }
        }) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
        }
        if (!this.encoder.hasCapacity()) {
            return Poll.Pending
        }
    }
    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
}

/**
 * Buffer a frame.
 *
 * `pollReady` must be called first to ensure that a frame may be
 * accepted.
 */
public fun <T, B> FramedWrite<T, B>.buffer(item: Frame<B>): Result<Unit, UserError> where T : AsyncWrite, B : Buf = this.encoder.buffer(item)

/**
 * Flush buffered data to the wire
 */
public fun <T, B> FramedWrite<T, B>.flush(cx: Context): Poll<Result<Unit, Error>> where T : AsyncWrite, B : Buf {
    val span = traceSpan("FramedWrite::flush")
    span.enter()
    while (true) {
        while (!this.encoder.isEmpty()) {
            when (val matchVal1 = this.encoder.next) {
                is Next.Data -> {
                    val (frame) = matchVal1
                    trace("data frame queued")
                    val buf = (this.encoder.buf).chain(frame.payloadMut())
                    when (val tryResult = when (val matchVal2 = pollWriteBuf(Pin.new(this.inner), cx, buf)) {
                        is Poll.Ready -> {
                            val (r1) = matchVal2
                            r1
                        }
                        Poll.Pending -> {
                            return Poll.Pending
                        }
                    }) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                }
                else -> {
                    trace("data not frame queued")
                    when (val tryResult = when (val matchVal = pollWriteBuf(Pin.new(this.inner), cx, this.encoder.buf)) {
                        is Poll.Ready -> {
                            val (r) = matchVal
                            r
                        }
                        Poll.Pending -> {
                            return Poll.Pending
                        }
                    }) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                }
            }
        }
        when (this.encoder.unsetFrame()) {
            ControlFlow.Continue -> Unit
            ControlFlow.Break -> {
                break
            }
        }
    }
    trace("flushing buffer")
    when (val tryResult = when (val matchVal3 = Pin.new(this.inner).pollFlush(cx)) {
        is Poll.Ready -> {
            val (r2) = matchVal3
            r2
        }
        Poll.Pending -> {
            return Poll.Pending
        }
    }) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
    }
    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
}

/**
 * Close the codec
 */
public fun <T, B> FramedWrite<T, B>.shutdown(cx: Context): Poll<Result<Unit, Error>> where T : AsyncWrite, B : Buf {
    if (!this.finalFlushDone) {
        when (val tryResult = when (val matchVal = this.flush(cx)) {
            is Poll.Ready -> {
                val (r) = matchVal
                r
            }
            Poll.Pending -> {
                return Poll.Pending
            }
        }) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
        }
        this.finalFlushDone = true
    }
    // Mac OS and BSD variants can throw this error if shutdown was already called (eg by tcp reset).
    // This is not a problem on linux since this error will be ignored inside the kernel.
    // Catching this here will prevent this (harmless) error from blowing up.
    // Note: remove this once the root causes of this issue are fixed
    // - <https://github.com/tokio-rs/tokio/issues/4665>
    // - <https://github.com/hyperium/h2/issues/843>
    return run {
        val matchVal2 = when (val matchVal1 = Pin.new(this.inner).pollShutdown(cx)) {
        is Poll.Ready -> {
            val (r1) = matchVal1
            r1
        }
        Poll.Pending -> {
            return Poll.Pending
        }
    }
        when {
            matchVal2 is Result.Err && matchVal2.errValue().kind() == ErrorKind.NotConnected -> Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            else -> {
                val result = matchVal2
                Poll.Ready(result)
            }
        }
    }
}

public sealed class ControlFlow {
    public data object Continue : ControlFlow()
    public data object Break : ControlFlow()

    private fun kmDiscriminant(): Int =
        when (this) {
            Continue -> 0
            Break -> 1
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()
}

public fun <T : ExtensionsRef, B> FramedWrite<T, B>.extensions(): Extensions = this.inner.extensions()

public fun <T : ExtensionsMut, B> FramedWrite<T, B>.extensionsMut(): Extensions = this.inner.extensionsMut()

public fun <B> Encoder<B>.unsetFrame(): ControlFlow where B : Buf {
    // Clear internal buffer
    this.buf.setPosition(0uL)
    this.buf.getMut().clear()
    // The data frame has been written, so unset it
    return when (val matchVal = this.next.also { this.next = null }) {
        is Next.Data -> {
            val (frame) = matchVal
            this.lastDataFrame = frame
            check(this.isEmpty())
            ControlFlow.Break
        }
        is Next.Continuation -> {
            val (frame1) = matchVal
            // Buffer the continuation frame, then try to write again
            var buf = run {
                val limit = this.maxFrameSize() + HEADER_LEN
                this.buf.getMut().limit(limit)
            }
            when (val matchVal1 = frame1.encode(buf)) {
                null -> {}
                else -> {
                    val continuation = matchVal1
                    this.next = Next.Continuation(continuation)
                }
            }
            ControlFlow.Continue
        }
        null -> ControlFlow.Break
    }
}

public fun <B> Encoder<B>.buffer(item: Frame<B>): Result<Unit, UserError> where B : Buf {
    // Ensure that we have enough capacity to accept the write.
    check(this.hasCapacity())
    val span = traceSpan("FramedWrite::buffer", frame, item)
    span.enter()
    debug("send: frame = {item:?}")
    when (item) {
        is Frame.Data -> {
            val (v) = item
            // Ensure that the payload is not greater than the max frame.
            val len = v.payload().remaining()
            if (len > this.maxFrameSize()) {
                return Result.Err<Unit, UserError>(UserError.PayloadTooBig)
            }
            if (len >= this.chainThreshold) {
                val head = v.head()
                // Encode the frame head to the buffer
                head.encode(len, this.buf.getMut())
                if (this.buf.getRef().remaining() < this.chainThreshold) {
                    val extraBytes = this.chainThreshold - this.buf.remaining()
                    this.buf.getMut().put(v.payloadMut().take(extraBytes))
                }
                // Save the data frame
                this.next = Next.Data(v)
            } else {
                v.encodeChunk(this.buf.getMut())
                // The chunk has been fully encoded, so there is no need to
                // keep it around
                check(v.payload().remaining() == 0)
                // Save off the last frame...
                this.lastDataFrame = v
            }
        }
        is Frame.Headers -> {
            val (v1) = item
            var buf = run {
                val limit = this.maxFrameSize() + HEADER_LEN
                this.buf.getMut().limit(limit)
            }
            when (val matchVal = v1.encode(this.hpack, buf)) {
                null -> {}
                else -> {
                    val continuation = matchVal
                    this.next = Next.Continuation(continuation)
                }
            }
        }
        is Frame.PushPromise -> {
            val (v2) = item
            var buf1 = run {
                val limit1 = this.maxFrameSize() + HEADER_LEN
                this.buf.getMut().limit(limit1)
            }
            when (val matchVal1 = v2.encode(this.hpack, buf1)) {
                null -> {}
                else -> {
                    val continuation1 = matchVal1
                    this.next = Next.Continuation(continuation1)
                }
            }
        }
        is Frame.Settings -> {
            val (v3) = item
            v3.encode(this.buf.getMut())
            trace("encoded settings: rem = {}", this.buf.remaining())
        }
        is Frame.GoAway -> {
            val (v4) = item
            v4.encode(this.buf.getMut())
            trace("encoded go_away: rem = {}", this.buf.remaining())
        }
        is Frame.Ping -> {
            val (v5) = item
            v5.encode(this.buf.getMut())
            trace("encoded ping: rem = {}", this.buf.remaining())
        }
        is Frame.WindowUpdate -> {
            val (v6) = item
            v6.encode(this.buf.getMut())
            trace("encoded window_update: rem = {}", this.buf.remaining())
        }
        is Frame.Priority -> {
            //
            // v.encode(self.buf.getMut());
            // tracing.trace("encoded priority; rem = (:?)", self.buf.remaining());
            //
            error("unsupported")
        }
        is Frame.Reset -> {
            val (v7) = item
            v7.encode(this.buf.getMut())
            trace("encoded reset: rem = {}", this.buf.remaining())
        }
    }
    return Result.Ok<Unit, UserError>(Unit)
}

public fun <B> Encoder<B>.hasCapacity(): Boolean where B : Buf = this.next == null && (this.buf.getRef().capacity() - this.buf.getRef().len() >= this.minBufferCapacity)

public fun <B> Encoder<B>.isEmpty(): Boolean where B : Buf =
    when (val matchVal = this.next) {
        is Next.Data -> {
            val (frame) = matchVal
            !frame.payload().hasRemaining()
        }
        else -> !this.buf.hasRemaining()
    }

public fun <T : AsyncRead, B> FramedWrite<T, B>.pollRead(cx: Context, buf: ReadBuf): Poll<Result<Unit, Error>> = Pin.new(this.inner).pollRead(cx, buf)
