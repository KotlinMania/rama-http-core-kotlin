// port-lint: source h2/codec/framed_read.rs
package io.github.kotlinmania.ramahttpcore.h2.codec.framedread

import io.github.kotlinmania.ramacore.Extensions
import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramacore.ExtensionsRef
import io.github.kotlinmania.ramacore.bytes.Buf
import io.github.kotlinmania.ramacore.bytes.BytesMut
import io.github.kotlinmania.ramacore.stream.Stream
import io.github.kotlinmania.ramacore.stream.codec.LengthDelimitedCodec
import io.github.kotlinmania.ramacore.stream.codec.LengthDelimitedCodecError
import io.github.kotlinmania.ramacore.telemetry.traceSpan
import io.github.kotlinmania.ramacore.telemetry.tracing.debug
import io.github.kotlinmania.ramacore.telemetry.tracing.trace
import io.github.kotlinmania.ramahttpcore.h2.proto.error.Error
import io.github.kotlinmania.ramahttptypes.proto.h2.frame
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.DEFAULT_MAX_FRAME_SIZE
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.DEFAULT_SETTINGS_HEADER_TABLE_SIZE
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Data
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Frame
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.GoAway
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.HEADER_LEN
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Head
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Kind
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.MAX_MAX_FRAME_SIZE
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Ping
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Priority
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reset
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Settings
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.StreamId
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.WindowUpdate
import io.github.kotlinmania.ramahttptypes.proto.h2.hpack
import io.github.kotlinmania.ramahttptypes.proto.h2.hpack.Decoder
import io.github.kotlinmania.ramahttptypes.proto.h2.hpack.DecoderError
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.num.saturatingAdd
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.ramacore.stream.codec.FramedRead as InnerFramedRead

public typealias Item = Result<Frame, Error>

// 16 MB "sane default" taken from golang http2
public val DEFAULT_SETTINGS_MAX_HEADER_LIST_SIZE: Int = 16 shl 20

public open class FramedRead<T> internal constructor(
    innerCtorArg: InnerFramedRead<T, LengthDelimitedCodec>,
    // hpack decoder state
    public var hpack: Decoder,
    @set:kotlin.jvm.JvmName("assignMaxHeaderListSizeField") public var maxHeaderListSize: Int,
    public var maxContinuationFrames: Int,
    public var partial: Partial?,
) {
    public var inner: InnerFramedRead<T, LengthDelimitedCodec> = innerCtorArg
        internal set

    override fun toString(): String = "FramedRead(inner=$inner, hpack=$hpack, maxHeaderListSize=$maxHeaderListSize, maxContinuationFrames=$maxContinuationFrames, partial=$partial)"

    public open fun getRef(): T = this.inner.getRef()

    public open fun getMut(): T = this.inner.getMut()

    /**
     * Returns the current max frame size setting
     */
    public open fun maxFrameSize(): Int = this.inner.decoder().maxFrameLength()

    /**
     * Updates the max frame size setting.
     *
     * Must be within 16,384 and 16,777,215.
     */
    public open fun setMaxFrameSize(value: Int) {
        check(DEFAULT_MAX_FRAME_SIZE.toInt() <= value && value <= MAX_MAX_FRAME_SIZE.toInt())
        this.inner.decoderMut().setMaxFrameLength(value)
        // Update max CONTINUATION frames too, since its based on this
        this.maxContinuationFrames = calcMaxContinuationFrames(this.maxHeaderListSize, value)
    }

    /**
     * Update the max header list size setting.
     */
    public open fun setMaxHeaderListSize(value: Int) {
        this.maxHeaderListSize = value
        // Update max CONTINUATION frames too, since its based on this
        this.maxContinuationFrames = calcMaxContinuationFrames(value, this.maxFrameSize())
    }

    /**
     * Update the header table size setting.
     */
    public open fun setHeaderTableSize(value: Int) {
        this.hpack.queueSizeUpdate(value)
    }

    public companion object {
        public operator fun <T> invoke(
            inner: InnerFramedRead<T, LengthDelimitedCodec>,
            hpack: Decoder,
            maxHeaderListSize: Int,
            maxContinuationFrames: Int,
            partial: Partial?,
        ): FramedRead<T> = FramedRead<T>(
            innerCtorArg = inner,
            hpack = hpack,
            maxHeaderListSize = maxHeaderListSize,
            maxContinuationFrames = maxContinuationFrames,
            partial = partial,
        )

        public fun <T> new(inner: InnerFramedRead<T, LengthDelimitedCodec>): FramedRead<T> {
            val maxHeaderListSize = DEFAULT_SETTINGS_MAX_HEADER_LIST_SIZE
            val maxContinuationFrames = calcMaxContinuationFrames(maxHeaderListSize, inner.decoder().maxFrameLength())
            return FramedRead(inner = inner, hpack = Decoder.new(DEFAULT_SETTINGS_HEADER_TABLE_SIZE), maxHeaderListSize = maxHeaderListSize, maxContinuationFrames = maxContinuationFrames, partial = null)
        }
    }
}

/**
 * Partially loaded headers frame
 */
public open class Partial(
    /**
     * Empty frame
     */
    public var frame: Continuable,
    /**
     * Partial header payload
     */
    public var buf: BytesMut,
    public var continuationFramesCount: Int,
) {
    override fun toString(): String = "Partial(frame=$frame, buf=$buf, continuationFramesCount=$continuationFramesCount)"

    public companion object
}

public sealed class Continuable {
    public data class Headers(
        public var value: io.github.kotlinmania.ramahttptypes.proto.h2.frame.Headers,
    ) : Continuable()
    public data class PushPromise(
        public var value: io.github.kotlinmania.ramahttptypes.proto.h2.frame.PushPromise,
    ) : Continuable()

    // ===== impl Continuable =====
    public open fun streamId(): StreamId =
        when (this) {
            is Continuable.Headers -> {
                val (h) = this
                h.streamId()
            }
            is Continuable.PushPromise -> {
                val (p) = this
                p.streamId()
            }
        }

    public open fun isOverSize(): Boolean =
        when (this) {
            is Continuable.Headers -> {
                val (h) = this
                h.isOverSize()
            }
            is Continuable.PushPromise -> {
                val (p) = this
                p.isOverSize()
            }
        }

    public open fun loadHpack(src: BytesMut, maxHeaderListSize: Int, decoder: Decoder): Result<Unit, io.github.kotlinmania.ramahttptypes.proto.h2.frame.Error> =
        when (this) {
            is Continuable.Headers -> {
                val (h) = this
                h.loadHpack(src, maxHeaderListSize, decoder)
            }
            is Continuable.PushPromise -> {
                val (p) = this
                p.loadHpack(src, maxHeaderListSize, decoder)
            }
        }
}

public fun <T : ExtensionsRef> FramedRead<T>.extensions(): Extensions = this.inner.getRef().extensions()

public fun <T : ExtensionsMut> FramedRead<T>.extensionsMut(): Extensions = this.inner.getMut().extensionsMut()

internal fun calcMaxContinuationFrames(headerMax: Int, frameMax: Int): Int {
    // At least this many frames needed to use max header list size
    val minFramesForList = maxOf((headerMax / frameMax), 1)
    // Some padding for imperfectly packed frames
    // 25% without floats
    val padding = minFramesForList shr 2
    return maxOf(minFramesForList.saturatingAdd(padding), 5)
}

/**
 * Decodes a frame.
 *
 * This method is intentionally de-generified and outlined because it is very large.
 */
internal fun decodeFrame(hpack: Decoder, maxHeaderListSize: Int, maxContinuationFrames: Int, partialInout: Partial?, bytes: BytesMut): Result<Frame?, Error> {
    var partialInout1 = partialInout
    val span = traceSpan("FramedRead::decode_frame", offset = bytes.len())
    span.enter()
    trace("decoding frame from {}B", bytes.len())
    // Parse the head
    val head = Head.parse(bytes)
    if (partialInout1 != null && head.kind() != Kind.Continuation) {
        debug("connection error PROTOCOL_ERROR -- {};", "expected CONTINUATION, got ${head.kind()}")
        return Result.Err<Frame?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
    }
    val kind = head.kind()
    trace("frame kind = {kind:?}")
    val frame3 =
        when (kind) {
            Kind.Settings -> {
                val res = Settings.load(head, bytes[HEADER_LEN until bytes.size])
                when (val tryResult = res.mapErr({ e ->
                    debug("connection error PROTOCOL_ERROR -- {};", "failed to load SETTINGS frame; err=$e")
                    Error.libraryGoAway(Reason.PROTOCOL_ERROR)
                })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Frame?, Error>(tryResult.errValue()) }
                    .into()
            }
            Kind.Ping -> {
                val res1 = Ping.load(head, bytes[HEADER_LEN until bytes.size])
                when (val tryResult = res1.mapErr({ e ->
                    debug("connection error PROTOCOL_ERROR -- {};", "failed to load PING frame; err=$e")
                    Error.libraryGoAway(Reason.PROTOCOL_ERROR)
                })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Frame?, Error>(tryResult.errValue()) }
                    .into()
            }
            Kind.WindowUpdate -> {
                val res2 = WindowUpdate.load(head, bytes[HEADER_LEN until bytes.size])
                when (val tryResult = res2.mapErr({ e ->
                    debug("connection error PROTOCOL_ERROR -- {};", "failed to load WINDOW_UPDATE frame; err=$e")
                    Error.libraryGoAway(Reason.PROTOCOL_ERROR)
                })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Frame?, Error>(tryResult.errValue()) }
                    .into()
            }
            Kind.Data -> {
                bytes.advance(HEADER_LEN)
                val res3 = Data.load(head, bytes.freeze())
                // Note: Should this always be connection level? Probably not...
                when (val tryResult = res3.mapErr({ e ->
                    debug("connection error PROTOCOL_ERROR -- {};", "failed to load DATA frame; err=$e")
                    Error.libraryGoAway(Reason.PROTOCOL_ERROR)
                })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Frame?, Error>(tryResult.errValue()) }
                    .into()
            }
            Kind.Headers -> {
                bytes.advance(HEADER_LEN)
                var (frame, payload) =
                    run {
                        val matchVal = io.github.kotlinmania.ramahttptypes.proto.h2.frame.Headers.load(head, bytes)
                        when {
                            matchVal is Result.Ok -> {
                                val res4 = matchVal.okValue()
                                res4
                            }
                            matchVal is Result.Err && matchVal.errValue() == io.github.kotlinmania.ramahttptypes.proto.h2.frame.Error.InvalidDependencyId -> {
                                debug("stream error PROTOCOL_ERROR -- {};", "invalid HEADERS dependency ID")
                                return Result.Err<Frame?, Error>(Error.libraryReset(head.streamId(), Reason.PROTOCOL_ERROR))
                            }
                            matchVal is Result.Err -> {
                                val e = matchVal.errValue()
                                debug("connection error PROTOCOL_ERROR -- {};", "failed to load frame; err=$e")
                                return Result.Err<Frame?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                            }
                            else -> error("unreachable")
                        }
                    }
                val isEndHeaders = frame.isEndHeaders()
                run {
                    val matchVal1 = frame.loadHpack(payload, maxHeaderListSize, hpack)
                    when {
                        matchVal1 is Result.Ok -> {}
                        matchVal1 is Result.Err && matchVal1.errValue() is io.github.kotlinmania.ramahttptypes.proto.h2.frame.Error.Hpack && (matchVal1.errValue() as io.github.kotlinmania.ramahttptypes.proto.h2.frame.Error.Hpack).value is DecoderError.NeedMore && !isEndHeaders -> {}
                        matchVal1 is Result.Err && matchVal1.errValue() == io.github.kotlinmania.ramahttptypes.proto.h2.frame.Error.MalformedMessage -> {
                            val id = head.streamId()
                            debug("stream error PROTOCOL_ERROR -- {};", "malformed header block; stream=$id")
                            return Result.Err<Frame?, Error>(Error.libraryReset(id, Reason.PROTOCOL_ERROR))
                        }
                        matchVal1 is Result.Err -> {
                            val e1 = matchVal1.errValue()
                            debug("connection error PROTOCOL_ERROR -- {};", "failed HPACK decoding; err=$e1")
                            return Result.Err<Frame?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                        }
                        else -> error("unreachable")
                    }
                }
                if (isEndHeaders) {
                    frame.into()
                } else {
                    trace("loaded partial header block")
                    partialInout1 = Partial(frame = Continuable.Headers(frame), buf = payload, continuationFramesCount = 0)
                    return Result.Ok<Frame?, Error>(null)
                }
            }
            Kind.Reset -> {
                val res5 = Reset.load(head, bytes[HEADER_LEN until bytes.size])
                when (val tryResult = res5.mapErr({ e2 ->
                    debug("connection error PROTOCOL_ERROR -- {};", "failed to load RESET frame; err=$e2")
                    Error.libraryGoAway(Reason.PROTOCOL_ERROR)
                })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Frame?, Error>(tryResult.errValue()) }
                    .into()
            }
            Kind.GoAway -> {
                val res6 = GoAway.load(bytes[HEADER_LEN until bytes.size])
                when (val tryResult = res6.mapErr({ e2 ->
                    debug("connection error PROTOCOL_ERROR -- {};", "failed to load GO_AWAY frame; err=$e2")
                    Error.libraryGoAway(Reason.PROTOCOL_ERROR)
                })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Frame?, Error>(tryResult.errValue()) }
                    .into()
            }
            Kind.PushPromise -> {
                bytes.advance(HEADER_LEN)
                var (frame1, payload1) =
                    run {
                        val matchVal2 = io.github.kotlinmania.ramahttptypes.proto.h2.frame.PushPromise.load(head, bytes)
                        when {
                            matchVal2 is Result.Ok -> {
                                val res7 = matchVal2.okValue()
                                res7
                            }
                            matchVal2 is Result.Err && matchVal2.errValue() == io.github.kotlinmania.ramahttptypes.proto.h2.frame.Error.InvalidDependencyId -> {
                                debug("stream error PROTOCOL_ERROR -- {};", "invalid HEADERS dependency ID")
                                return Result.Err<Frame?, Error>(Error.libraryReset(head.streamId(), Reason.PROTOCOL_ERROR))
                            }
                            matchVal2 is Result.Err -> {
                                val e2 = matchVal2.errValue()
                                debug("connection error PROTOCOL_ERROR -- {};", "failed to load frame; err=$e2")
                                return Result.Err<Frame?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                            }
                            else -> error("unreachable")
                        }
                    }
                val isEndHeaders1 = frame1.isEndHeaders()
                run {
                    val matchVal3 = frame1.loadHpack(payload1, maxHeaderListSize, hpack)
                    when {
                        matchVal3 is Result.Ok -> {}
                        matchVal3 is Result.Err && matchVal3.errValue() is io.github.kotlinmania.ramahttptypes.proto.h2.frame.Error.Hpack && (matchVal3.errValue() as io.github.kotlinmania.ramahttptypes.proto.h2.frame.Error.Hpack).value is DecoderError.NeedMore && !isEndHeaders1 -> {}
                        matchVal3 is Result.Err && matchVal3.errValue() == io.github.kotlinmania.ramahttptypes.proto.h2.frame.Error.MalformedMessage -> {
                            val id1 = head.streamId()
                            debug("stream error PROTOCOL_ERROR -- {};", "malformed header block; stream=$id1")
                            return Result.Err<Frame?, Error>(Error.libraryReset(id1, Reason.PROTOCOL_ERROR))
                        }
                        matchVal3 is Result.Err -> {
                            val e3 = matchVal3.errValue()
                            debug("connection error PROTOCOL_ERROR -- {};", "failed HPACK decoding; err=$e3")
                            return Result.Err<Frame?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                        }
                        else -> error("unreachable")
                    }
                }
                if (isEndHeaders1) {
                    frame1.into()
                } else {
                    trace("loaded partial header block")
                    partialInout1 = Partial(frame = Continuable.PushPromise(frame1), buf = payload1, continuationFramesCount = 0)
                    return Result.Ok<Frame?, Error>(null)
                }
            }
            Kind.Priority -> {
                if (head.streamId() == 0) {
                    debug("connection error PROTOCOL_ERROR -- {};", "invalid stream ID 0")
                    return Result.Err<Frame?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                }
                run {
                    val matchVal4 = Priority.load(head, bytes[HEADER_LEN until bytes.size])
                    when {
                        matchVal4 is Result.Ok -> {
                            val frame2 = matchVal4.okValue()
                            frame2.into()
                        }
                        matchVal4 is Result.Err && matchVal4.errValue() == io.github.kotlinmania.ramahttptypes.proto.h2.frame.Error.InvalidDependencyId -> {
                            // A stream cannot depend on itself. An endpoint MUST
                            // treat this as a stream error (Section 5.4.2) of type
                            // `PROTOCOL_ERROR`.
                            val id2 = head.streamId()
                            debug("stream error PROTOCOL_ERROR -- {};", "PRIORITY invalid dependency ID; stream=$id2")
                            return Result.Err<Frame?, Error>(Error.libraryReset(id2, Reason.PROTOCOL_ERROR))
                        }
                        matchVal4 is Result.Err -> {
                            val e4 = matchVal4.errValue()
                            debug("connection error PROTOCOL_ERROR -- {};", "failed to load PRIORITY frame; err=$e4;")
                            return Result.Err<Frame?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                        }
                        else -> error("unreachable")
                    }
                }
            }
            is Kind.Continuation -> {
                val isEndHeaders2 = (head.flag() and 0x4) == 0x4
                var partial = partialInout1.also { partialInout1 = null } ?: run {
                    debug("connection error PROTOCOL_ERROR -- {};", "received unexpected CONTINUATION frame")
                    return Result.Err<Frame?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                }
                // The stream identifiers must match
                if (partial.frame.streamId() != head.streamId()) {
                    debug("connection error PROTOCOL_ERROR -- {};", "CONTINUATION frame stream ID does not match previous frame stream ID")
                    return Result.Err<Frame?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                }
                // Check for CONTINUATION flood
                if (isEndHeaders2) {
                    partial.continuationFramesCount = 0
                } else {
                    val cnt = partial.continuationFramesCount + 1
                    if (cnt > maxContinuationFrames) {
                        debug("too_many_continuations, max = {}", maxContinuationFrames)
                        return Result.Err<Frame?, Error>(Error.libraryGoAwayData(Reason.ENHANCE_YOUR_CALM, "too_many_continuations"))
                    } else {
                        partial.continuationFramesCount = cnt
                    }
                }
                // Extend the buf
                if (partial.buf.isEmpty()) {
                    partial.buf = bytes.splitOff(HEADER_LEN)
                } else {
                    if (partial.frame.isOverSize()) {
                        // If there was left over bytes previously, they may be
                        // needed to continue decoding, even though we will
                        // be ignoring this frame. This is done to keep the HPACK
                        // decoder state up-to-date.
                        //
                        // Still, we need to be careful, because if a malicious
                        // attacker were to try to send a gigantic string, such
                        // that it fits over multiple header blocks, we could
                        // grow memory uncontrollably again, and that'd be a shame.
                        //
                        // Instead, we use a simple heuristic to determine if
                        // we should continue to ignore decoding, or to tell
                        // the attacker to go away.
                        if (partial.buf.len() + bytes.len() > maxHeaderListSize) {
                            debug("connection error PROTOCOL_ERROR -- {};", "CONTINUATION frame header block size over ignorable limit")
                            return Result.Err<Frame?, Error>(Error.libraryGoAway(Reason.COMPRESSION_ERROR))
                        }
                    }
                    partial.buf.extendFromSlice(bytes[HEADER_LEN until bytes.size])
                }
                run {
                    val matchVal5 = partial.frame.loadHpack(partial.buf, maxHeaderListSize, hpack)
                    when {
                        matchVal5 is Result.Ok -> {}
                        matchVal5 is Result.Err && matchVal5.errValue() is io.github.kotlinmania.ramahttptypes.proto.h2.frame.Error.Hpack && (matchVal5.errValue() as io.github.kotlinmania.ramahttptypes.proto.h2.frame.Error.Hpack).value is DecoderError.NeedMore && !isEndHeaders2 -> {}
                        matchVal5 is Result.Err && matchVal5.errValue() == io.github.kotlinmania.ramahttptypes.proto.h2.frame.Error.MalformedMessage -> {
                            val id3 = head.streamId()
                            debug("stream error PROTOCOL_ERROR -- {};", "malformed CONTINUATION frame; stream=$id3")
                            return Result.Err<Frame?, Error>(Error.libraryReset(id3, Reason.PROTOCOL_ERROR))
                        }
                        matchVal5 is Result.Err -> {
                            val e5 = matchVal5.errValue()
                            debug("connection error PROTOCOL_ERROR -- {};", "failed HPACK decoding; err=$e5")
                            return Result.Err<Frame?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                        }
                        else -> error("unreachable")
                    }
                }
                if (isEndHeaders2) {
                    partial.frame.into()
                } else {
                    partialInout1 = partial
                    return Result.Ok<Frame?, Error>(null)
                }
            }
            Kind.Unknown -> {
                // Unknown frames are ignored
                return Result.Ok<Frame?, Error>(null)
            }
        }
    return Result.Ok<Frame?, Error>(frame3)
}

public fun <T> FramedRead<T>.pollNext(cx: Context): Poll<Result<Frame, Error>?> where T : AsyncRead {
    val span = traceSpan("FramedRead::poll_next")
    span.enter()
    while (true) {
        trace("poll")
        val bytes1 =
            when (val matchVal1 = when (val matchVal = Pin.new(this.inner).pollNext(cx)) {
                is Poll.Ready -> {
                    val (r) = matchVal
                    r
                }
                Poll.Pending -> {
                    return Poll.Pending
                }
            }) {
                is Result.Ok -> {
                    val bytes = matchVal1.okValue()
                    bytes
                }
                is Result.Err -> {
                    val e = matchVal1.errValue()
                    return Poll.Ready(Result.Err(mapErr(e)))
                }
                null -> {
                    return Poll.Ready(null)
                }
            }
        trace("bytes read = {}", bytes1.len())
        var hpack = this.hpack
        val maxHeaderListSize = this.maxHeaderListSize
        var partial = this.partial
        val maxContinuationFrames = this.maxContinuationFrames
        when (val matchVal2 = when (val tryResult = decodeFrame(hpack, maxHeaderListSize, maxContinuationFrames, partial, bytes1)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
            null -> {}
            else -> {
                val frame = matchVal2
                debug("frame received: {frame:?}")
                return Poll.Ready(Result.Ok(frame))
            }
        }
    }
}

internal fun mapErr(err: io.github.kotlinmania.rustlang.core.io.error.Error): Error {
    if (err.kind() == ErrorKind.InvalidData) {
        run {
            val matchVal = err.getRef()
            if (matchVal != null) {
                val custom = matchVal
                if ((custom is LengthDelimitedCodecError)) {
                    return Error.libraryGoAway(Reason.FRAME_SIZE_ERROR)
                } else {}
            } else {}
        }
    } else {}
    return Error.from(err)
}

public fun <T> fromFrameT(cont: Continuable): Frame<T> =
    when (cont) {
        is Continuable.Headers -> {
            val (headers) = cont
            headers.setEndHeaders()
            headers.into()
        }
        is Continuable.PushPromise -> {
            val (push) = cont
            push.setEndHeaders()
            push.into()
        }
    }
