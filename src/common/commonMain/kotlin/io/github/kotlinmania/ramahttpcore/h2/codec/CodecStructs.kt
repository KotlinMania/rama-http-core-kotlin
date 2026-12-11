package io.github.kotlinmania.ramahttpcore.h2.codec

import io.github.kotlinmania.ramacore.Extensions
import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramacore.ExtensionsRef
import io.github.kotlinmania.ramacore.bytes.Buf
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.stream.codec.lengthdelimited.Builder
import io.github.kotlinmania.ramahttpcore.h2.codec.error.SendError
import io.github.kotlinmania.ramahttpcore.h2.codec.error.UserError
import io.github.kotlinmania.ramahttpcore.h2.codec.framedread.FramedRead
import io.github.kotlinmania.ramahttpcore.h2.codec.framedread.extensions
import io.github.kotlinmania.ramahttpcore.h2.codec.framedread.extensionsMut
import io.github.kotlinmania.ramahttpcore.h2.codec.framedwrite.FramedWrite
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.DEFAULT_MAX_FRAME_SIZE
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Data
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Frame
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.poll.mapErr
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite

public typealias Item = Result<Frame, Error>

public typealias Error = SendError

public open class Codec<T, B> internal constructor(
    innerCtorArg: FramedRead<FramedWrite<T, B>>,
) {
    public var inner: FramedRead<FramedWrite<T, B>> = innerCtorArg
        internal set

    override fun toString(): String = "Codec(inner=$inner)"

    /**
     * Updates the max received frame size.
     *
     * The change takes effect the next time a frame is decoded. In other
     * words, if a frame is currently in process of being decoded with a frame
     * size greater than `val` but less than the max frame size in effect
     * before calling this function, then the frame will be allowed.
     */
    public open fun setMaxRecvFrameSize(value: Int) {
        this.inner.setMaxFrameSize(value)
    }

    /**
     * Returns the max frame size that can be sent to the peer.
     */
    public open fun maxSendFrameSize(): Int = this.inner.getRef().maxFrameSize()

    /**
     * Set the peer's max frame size.
     */
    public open fun setMaxSendFrameSize(value: Int) {
        this.framedWrite().setMaxFrameSize(value)
    }

    /**
     * Set the peer's header table size size.
     */
    public open fun setSendHeaderTableSize(value: Int) {
        this.framedWrite().setHeaderTableSize(value)
    }

    /**
     * Set the decoder header table size size.
     */
    public open fun setRecvHeaderTableSize(value: Int) {
        this.inner.setHeaderTableSize(value)
    }

    /**
     * Set the max header list size that can be received.
     */
    public open fun setMaxRecvHeaderListSize(value: Int) {
        this.inner.setMaxHeaderListSize(value)
    }

    /**
     * Get a mutable reference to the inner stream.
     */
    public open fun getMut(): T = this.inner.getMut().getMut().get()

    /**
     * Takes the data payload value that was fully written to the socket
     */
    public open fun takeLastDataFrame(): Data<B>? = this.framedWrite().takeLastDataFrame()

    public open fun framedWrite(): FramedWrite<T, B> = this.inner.getMut()

    public companion object {
        public operator fun <T, B> invoke(
            inner: FramedRead<FramedWrite<T, B>>,
        ): Codec<T, B> = Codec<T, B>(
            innerCtorArg = inner,
        )

        /**
         * Returns a new `Codec` with the default max frame size
         */
        public fun <T, B> new(io: T): Codec<T, B> where T : AsyncRead, T : AsyncWrite, B : Buf = Codec.withMaxRecvFrameSize(io, DEFAULT_MAX_FRAME_SIZE.toInt())

        /**
         * Returns a new `Codec` with the given maximum frame size
         */
        public fun <T, B> withMaxRecvFrameSize(io: T, maxFrameSize: Int): Codec<T, B> where T : AsyncRead, T : AsyncWrite, B : Buf {
            // Wrap with writer
            val framedWrite = FramedWrite.new<T, B>(io)
            // Delimit the frames
            val delimited =
                Builder
                    .new()
                    .bigEndian()
                    .lengthFieldLength(3)
                    .lengthAdjustment(9)
                    .numSkip(0)
                    .newRead(framedWrite)
            var inner = FramedRead.new(delimited)
            // Use FramedRead's method since it checks the value is within range.
            inner.setMaxFrameSize(maxFrameSize)
            return Codec(inner = inner)
        }
    }
}

/**
 * Returns `Ready` when the codec can buffer a frame
 */
public fun <T, B> Codec<T, B>.pollReady(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> where T : AsyncWrite, B : Buf = this.framedWrite().pollReady(cx)

/**
 * Buffer a frame.
 *
 * `pollReady` must be called first to ensure that a frame may be
 * accepted.
 *
 * Note: Rename this to avoid conflicts with Sink.buffer
 */
public fun <T, B> Codec<T, B>.buffer(item: Frame<B>): Result<Unit, UserError> where T : AsyncWrite, B : Buf = this.framedWrite().buffer(item)

/**
 * Flush buffered data to the wire
 */
public fun <T, B> Codec<T, B>.flush(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> where T : AsyncWrite, B : Buf = this.framedWrite().flush(cx)

/**
 * Shutdown the send half
 */
public fun <T, B> Codec<T, B>.shutdown(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> where T : AsyncWrite, B : Buf = this.framedWrite().shutdown(cx)

public fun <T : ExtensionsRef, B> Codec<T, B>.extensions(): Extensions = this.inner.extensions()

public fun <T : ExtensionsMut, B> Codec<T, B>.extensionsMut(): Extensions = this.inner.extensionsMut()

public fun <T, B> Codec<T, B>.pollNext(cx: Context): Poll<Result<Frame, Error>?> where T : AsyncRead = Pin.new(this.inner).pollNext(cx)

public fun <T, B> Codec<T, B>.startSend(item: Frame<B>): Result<Unit, SendError> where T : AsyncWrite, B : Buf {
    when (val tryResult = this.buffer(item)) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err<Unit, SendError>(SendError.from(tryResult.errValue()))
    }
    return Result.Ok<Unit, SendError>(Unit)
}

/**
 * Returns `Ready` when the codec can buffer a frame
 */
public fun <T, B> Codec<T, B>.pollReadyFrameB(cx: Context): Poll<Result<Unit, SendError>> where T : AsyncWrite, B : Buf = this.framedWrite().pollReady(cx).mapErr(Into::into)

/**
 * Flush buffered data to the wire
 */
public fun <T, B> Codec<T, B>.pollFlush(cx: Context): Poll<Result<Unit, SendError>> where T : AsyncWrite, B : Buf = this.framedWrite().flush(cx).mapErr(Into::into)

public fun <T, B> Codec<T, B>.pollClose(cx: Context): Poll<Result<Unit, SendError>> where T : AsyncWrite, B : Buf {
    when (val tryResult = when (val matchVal = this.shutdown(cx)) {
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
    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
}

// Note: remove (or improve) this
public fun <T> fromCodecTBytes(src: T): Codec<T, Bytes> where T : AsyncRead, T : AsyncWrite = Codec.new(src)
