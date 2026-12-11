// port-lint: source proto/h1/decode.rs
package io.github.kotlinmania.ramahttpcore.proto.h1.decode

import io.github.kotlinmania.httparse.EMPTY_HEADER
import io.github.kotlinmania.httparse.Status
import io.github.kotlinmania.httparse.parseHeaders
import io.github.kotlinmania.ramacore.bytes.BufMut
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.bytes.BytesMut
import io.github.kotlinmania.ramahttpcore.body.length.DecodedLength
import io.github.kotlinmania.ramahttpcore.proto.h1.decode.Kind.Chunked
import io.github.kotlinmania.ramahttpcore.proto.h1.decode.Kind.Eof
import io.github.kotlinmania.ramahttpcore.proto.h1.decode.Kind.Length
import io.github.kotlinmania.ramahttpcore.proto.h1.io.MemRead
import io.github.kotlinmania.ramahttpcore.proto.h1.role.DEFAULT_MAX_HEADERS
import io.github.kotlinmania.ramahttptypes.HeaderMap
import io.github.kotlinmania.ramahttptypes.HeaderName
import io.github.kotlinmania.ramahttptypes.HeaderValue
import io.github.kotlinmania.ramahttptypes.body.Frame
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.alloc.io.error.other
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.num.checkedAdd
import io.github.kotlinmania.rustlang.core.num.checkedMul
import io.github.kotlinmania.rustlang.core.ptr.MutRef
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.poll.mapOk
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.error.Error as StdError

/**
 * Maximum amount of bytes allowed in chunked extensions.
 *
 * This limit is currentlty applied for the entire body, not per chunk.
 */
public val CHUNKED_EXTENSIONS_LIMIT: ULong = 1024uL * 16uL

/**
 * Maximum number of bytes allowed for all trailer fields.
 *
 * Note: remove this when we land h1MaxHeaderSize support
 */
public val TRAILER_LIMIT: Int = 1024 * 16

/**
 * Decoders to handle different Transfer-Encodings.
 *
 * If a message body does not include a Transfer-Encoding, it *should*
 * include a Content-Length header.
 */
public open class Decoder(
    public var kind: Kind,
) {
    public open fun clone(): Decoder = Decoder(kind)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is Decoder) return false
        if (this.kind != other.kind) return false
        return true
    }

    override fun hashCode(): Int = this.kind.hashCode()

    // methods
    public open fun isEof(): Boolean =
        run {
            val matchVal = this.kind
            when {
                matchVal is Kind.Length && matchVal.value == 0 -> true
                matchVal is Kind.Chunked && matchVal.state == ChunkedState.End -> true
                matchVal is Kind.Eof && matchVal.value == true -> true
                else -> false
            }
        }

    public open fun <R : MemRead> decode(cx: Context, body: R): Poll<Result<Frame<Bytes>, Error>> {
        trace("decode; state={:?}", this.kind)
        return when (val matchVal = this.kind) {
            is Kind.Length -> {
                var (remaining) = matchVal
                try {
                    if (remaining == 0uL) {
                        Poll.Ready(Result.Ok(Frame.data(Bytes.new())))
                    } else {
                        val toRead = remaining.toInt()
                        val buf = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(body.readMem(cx, toRead))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                        val num = buf.asRef().len().toULong()
                        if (num > remaining) {
                            remaining = 0uL
                        } else if (num == 0uL) {
                            return Poll.Ready(Result.Err(Error.new(ErrorKind.UnexpectedEof, IncompleteBody())))
                        } else {
                            remaining -= num
                        }
                        Poll.Ready(Result.Ok(Frame.data(buf)))
                    }
                } finally {
                                    matchVal.value = remaining
                }
            }
            is Kind.Chunked -> {
                var state = matchVal.state
                var chunkLen = matchVal.chunkLen
                var extensionsCnt = matchVal.extensionsCnt
                var trailersBuf = matchVal.trailersBuf
                var trailersCnt = matchVal.trailersCnt
                val h1MaxHeaders = matchVal.h1MaxHeaders
                val h1MaxHeaderSize = matchVal.h1MaxHeaderSize
                val h1MaxHeaders1 = h1MaxHeaders.unwrapOr(DEFAULT_MAX_HEADERS)
                val h1MaxHeaderSize1 = h1MaxHeaderSize.unwrapOr(TRAILER_LIMIT)
                while (true) {
                    val buf1 = null
                    // advances the chunked state
                    state = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(state.step(cx, body, StepArgs(chunkSize = chunkLen, extensionsCnt = extensionsCnt, chunkBuf = buf1, trailersBuf = trailersBuf, trailersCnt = trailersCnt, maxHeadersCnt = h1MaxHeaders1, maxHeadersBytes = h1MaxHeaderSize1)))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                    if (state == ChunkedState.End) {
                        trace("end of chunked")
                        when (val matchVal1 = trailersBuf.take()) {
                            null -> {}
                            else -> {
                                val trailersBuf1 = matchVal1
                                trace("found possible trailers")
                                // decoder enforces that trailers count will not exceed h1MaxHeaders
                                if (trailersCnt >= h1MaxHeaders1) {
                                    return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "chunk trailers count overflow")))
                                }
                                run {
                                    val matchVal2 = decodeTrailers(trailersBuf1, trailersCnt)
                                    when (matchVal2) { is Result.Ok<*, *> -> {
                                        val headers = matchVal2.okValue()
                                        return Poll.Ready(Result.Ok(Frame.trailers(headers)))
                                    }; is Result.Err<*, *> -> {
                                        val e = matchVal2.errValue()
                                        return Poll.Ready(Result.Err(e))
                                    } }
                                }
                            }
                        }
                        return Poll.Ready(Result.Ok(Frame.data(Bytes.new())))
                    }
                    if (buf1 != null) {
                        val buf2 = buf1
                        return Poll.Ready(Result.Ok(Frame.data(buf2)))
                    }
                }
            }
            is Kind.Eof -> {
                var (isEof) = matchVal
                try {
                    if (isEof) {
                        Poll.Ready(Result.Ok(Frame.data(Bytes.new())))
                    } else {
                        // 8192 chosen because its about 2 packets, there probably
                        // won't be that much available, so don't have MemReaders
                        // allocate buffers to big
                        body.readMem(cx, 8192).mapOk({ slice ->
                            isEof = slice.isEmpty()
                            Frame.data(slice)
                        })
                    }
                } finally {
                                    matchVal.value = isEof
                }
            }
        }
    }

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            f.append((this.kind).toString())
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    public companion object {
        // constructors
        public fun length(x: ULong): Decoder = Decoder(kind = Kind.Length(x))

        public fun chunked(h1MaxHeaders: Int?, h1MaxHeaderSize: Int?): Decoder = Decoder(kind = Kind.Chunked(state = ChunkedState.new(), chunkLen = 0, extensionsCnt = 0, trailersBuf = null, trailersCnt = 0, h1MaxHeaders = h1MaxHeaders, h1MaxHeaderSize = h1MaxHeaderSize))

        public fun eof(): Decoder = Decoder(kind = Kind.Eof(false))

        public fun new(len: DecodedLength, h1MaxHeaders: Int?, h1MaxHeaderSize: Int?): Decoder =
            when (len) {
                DecodedLength.Chunked -> Decoder.chunked(h1MaxHeaders, h1MaxHeaderSize)
                DecodedLength.CLOSE_DELIMITED -> Decoder.eof()
                else -> {
                    val length = len
                    Decoder.length(length.dangerLen())
                }
            }
    }
}

public sealed class Kind {
    /**
     * A Reader used when a Content-Length header is passed with a positive integer.
     */
    public data class Length(
        public var value: ULong,
    ) : Kind()

    /**
     * A Reader used when Transfer-Encoding is `chunked`.
     */
    public data class Chunked(
        public var state: ChunkedState,
        public var chunkLen: ULong,
        public var extensionsCnt: ULong,
        public var trailersBuf: BytesMut?,
        public var trailersCnt: Int,
        public var h1MaxHeaders: Int?,
        public var h1MaxHeaderSize: Int?,
    ) : Kind()

    /**
     * A Reader used for responses that don't indicate a length or chunked.
     *
     * The bool tracks when EOF is seen on the transport.
     *
     * Note: This should only used for `Response`s. It is illegal for a
     * `Request` to be made with both `Content - Length` and
     * `Transfer - Encoding: chunked` missing, as explained from the spec:
     *
     * > If a Transfer-Encoding header field is present in a response and
     * > the chunked transfer coding is not the final encoding, the
     * > message body length is determined by reading the connection until
     * > it is closed by the server.  If a Transfer-Encoding header field
     * > is present in a request and the chunked transfer coding is not
     * > the final encoding, the message body length cannot be determined
     * > reliably; the server MUST respond with the 400 (Bad Request)
     * > status code and then close the connection.
     */
    public data class Eof(
        public var value: Boolean,
    ) : Kind()

    public fun rustEquals(other: Kind): Boolean = this == other
}

public sealed class ChunkedState {
    public data object Start : ChunkedState()
    public data object Size : ChunkedState()
    public data object SizeLws : ChunkedState()
    public data object Extension : ChunkedState()
    public data object SizeLf : ChunkedState()
    public data object Body : ChunkedState()
    public data object BodyCr : ChunkedState()
    public data object BodyLf : ChunkedState()
    public data object Trailer : ChunkedState()
    public data object TrailerLf : ChunkedState()
    public data object EndCr : ChunkedState()
    public data object EndLf : ChunkedState()
    public data object End : ChunkedState()

    public fun rustEquals(other: ChunkedState): Boolean = this == other

    private fun kmDiscriminant(): Int =
        when (this) {
            Start -> 0
            Size -> 1
            SizeLws -> 2
            Extension -> 3
            SizeLf -> 4
            Body -> 5
            BodyCr -> 6
            BodyLf -> 7
            Trailer -> 8
            TrailerLf -> 9
            EndCr -> 10
            EndLf -> 11
            End -> 12
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()

    // Note: in future see if we can avoid this many arguments
    public open fun <R : MemRead> step(cx: Context, body: R, structArg2: StepArgs): Poll<Result<ChunkedState, Error>> {
        val chunkSize = structArg2.chunkSize
        val chunkBuf = structArg2.chunkBuf
        val extensionsCnt = structArg2.extensionsCnt
        val trailersBuf = structArg2.trailersBuf
        val trailersCnt = structArg2.trailersCnt
        val maxHeadersCnt = structArg2.maxHeadersCnt
        val maxHeadersBytes = structArg2.maxHeadersBytes
        return when (this) {
            ChunkedState.Start -> ChunkedState.readStart(cx, body, chunkSize)
            ChunkedState.Size -> ChunkedState.readSize(cx, body, chunkSize)
            ChunkedState.SizeLws -> ChunkedState.readSizeLws(cx, body)
            ChunkedState.Extension -> ChunkedState.readExtension(cx, body, extensionsCnt)
            ChunkedState.SizeLf -> ChunkedState.readSizeLf(cx, body, (chunkSize).read())
            ChunkedState.Body -> ChunkedState.readBody(cx, body, chunkSize, chunkBuf)
            ChunkedState.BodyCr -> ChunkedState.readBodyCr(cx, body)
            ChunkedState.BodyLf -> ChunkedState.readBodyLf(cx, body)
            ChunkedState.Trailer -> ChunkedState.readTrailer(cx, body, trailersBuf, maxHeadersBytes)
            ChunkedState.TrailerLf -> ChunkedState.readTrailerLf(cx, body, trailersBuf, trailersCnt, maxHeadersCnt, maxHeadersBytes)
            ChunkedState.EndCr -> ChunkedState.readEndCr(cx, body, trailersBuf, maxHeadersBytes)
            ChunkedState.EndLf -> ChunkedState.readEndLf(cx, body, trailersBuf, maxHeadersBytes)
            ChunkedState.End -> Poll.Ready(Result.Ok(ChunkedState.End))
        }
    }

    public companion object {
        public fun new(): ChunkedState = ChunkedState.Start

        public fun <R : MemRead> readStart(cx: Context, rdr: R, size: MutRef<ULong>): Poll<Result<ChunkedState, Error>> {
            val size1 = size
            trace("Read chunk start")
            val radix = 16
            when (val matchVal = run {
                val buf = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(rdr.readMem(cx, 1))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                if (!buf.isEmpty()) {
                    buf[0]
                } else {
                    return Poll.Ready(Result.Err(Error.new(ErrorKind.UnexpectedEof, "unexpected EOF during chunk size line")))
                }
            }) {
                in 48u.toUByte()..57u.toUByte() -> {
                    val b = matchVal
                    (size1).write(when (val matchVal1 = (size1).read().checkedMul(radix)) {
                        null -> {
                            return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "invalid chunk size: overflow")))
                        }
                        else -> {
                            val value = matchVal1
                            value
                        }
                    })
                    (size1).write(when (val matchVal2 = (size1).read().checkedAdd((b - 48u.toUByte()).toULong())) {
                        null -> {
                            return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "invalid chunk size: overflow")))
                        }
                        else -> {
                            val value1 = matchVal2
                            value1
                        }
                    })
                }
                in 97u.toUByte()..102u.toUByte() -> {
                    val b1 = matchVal
                    (size1).write(when (val matchVal3 = (size1).read().checkedMul(radix)) {
                        null -> {
                            return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "invalid chunk size: overflow")))
                        }
                        else -> {
                            val value2 = matchVal3
                            value2
                        }
                    })
                    (size1).write(when (val matchVal4 = (size1).read().checkedAdd((b1 + 10u.toUByte() - 97u.toUByte()).toULong())) {
                        null -> {
                            return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "invalid chunk size: overflow")))
                        }
                        else -> {
                            val value3 = matchVal4
                            value3
                        }
                    })
                }
                in 65u.toUByte()..70u.toUByte() -> {
                    val b2 = matchVal
                    (size1).write(when (val matchVal5 = (size1).read().checkedMul(radix)) {
                        null -> {
                            return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "invalid chunk size: overflow")))
                        }
                        else -> {
                            val value4 = matchVal5
                            value4
                        }
                    })
                    (size1).write(when (val matchVal6 = (size1).read().checkedAdd((b2 + 10u.toUByte() - 65u.toUByte()).toULong())) {
                        null -> {
                            return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "invalid chunk size: overflow")))
                        }
                        else -> {
                            val value5 = matchVal6
                            value5
                        }
                    })
                }
                else -> {
                    return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidInput, "Invalid chunk size line: missing size digit")))
                }
            }
            return Poll.Ready(Result.Ok(ChunkedState.Size))
        }

        public fun <R : MemRead> readSize(cx: Context, rdr: R, size: MutRef<ULong>): Poll<Result<ChunkedState, Error>> {
            val size1 = size
            trace("Read chunk hex size")
            val radix = 16
            when (val matchVal = run {
                val buf = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(rdr.readMem(cx, 1))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                if (!buf.isEmpty()) {
                    buf[0]
                } else {
                    return Poll.Ready(Result.Err(Error.new(ErrorKind.UnexpectedEof, "unexpected EOF during chunk size line")))
                }
            }) {
                in 48u.toUByte()..57u.toUByte() -> {
                    val b = matchVal
                    (size1).write(when (val matchVal1 = (size1).read().checkedMul(radix)) {
                        null -> {
                            return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "invalid chunk size: overflow")))
                        }
                        else -> {
                            val value = matchVal1
                            value
                        }
                    })
                    (size1).write(when (val matchVal2 = (size1).read().checkedAdd((b - 48u.toUByte()).toULong())) {
                        null -> {
                            return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "invalid chunk size: overflow")))
                        }
                        else -> {
                            val value1 = matchVal2
                            value1
                        }
                    })
                }
                in 97u.toUByte()..102u.toUByte() -> {
                    val b1 = matchVal
                    (size1).write(when (val matchVal3 = (size1).read().checkedMul(radix)) {
                        null -> {
                            return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "invalid chunk size: overflow")))
                        }
                        else -> {
                            val value2 = matchVal3
                            value2
                        }
                    })
                    (size1).write(when (val matchVal4 = (size1).read().checkedAdd((b1 + 10u.toUByte() - 97u.toUByte()).toULong())) {
                        null -> {
                            return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "invalid chunk size: overflow")))
                        }
                        else -> {
                            val value3 = matchVal4
                            value3
                        }
                    })
                }
                in 65u.toUByte()..70u.toUByte() -> {
                    val b2 = matchVal
                    (size1).write(when (val matchVal5 = (size1).read().checkedMul(radix)) {
                        null -> {
                            return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "invalid chunk size: overflow")))
                        }
                        else -> {
                            val value4 = matchVal5
                            value4
                        }
                    })
                    (size1).write(when (val matchVal6 = (size1).read().checkedAdd((b2 + 10u.toUByte() - 65u.toUByte()).toULong())) {
                        null -> {
                            return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "invalid chunk size: overflow")))
                        }
                        else -> {
                            val value5 = matchVal6
                            value5
                        }
                    })
                }
                9u.toUByte(), 32u.toUByte() -> {
                    return Poll.Ready(Result.Ok(ChunkedState.SizeLws))
                }
                59u.toUByte() -> {
                    return Poll.Ready(Result.Ok(ChunkedState.Extension))
                }
                13u.toUByte() -> {
                    return Poll.Ready(Result.Ok(ChunkedState.SizeLf))
                }
                else -> {
                    return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidInput, "Invalid chunk size line: Invalid Size")))
                }
            }
            return Poll.Ready(Result.Ok(ChunkedState.Size))
        }

        public fun <R : MemRead> readSizeLws(cx: Context, rdr: R): Poll<Result<ChunkedState, Error>> {
            trace("read_size_lws")
            return when (run {
                val buf = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(rdr.readMem(cx, 1))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                if (!buf.isEmpty()) {
                    buf[0]
                } else {
                    return Poll.Ready(Result.Err(Error.new(ErrorKind.UnexpectedEof, "unexpected EOF during chunk size line")))
                }
            }) {
                // LWS can follow the chunk size, but no more digits can come
                9u.toUByte(), 32u.toUByte() -> Poll.Ready(Result.Ok(ChunkedState.SizeLws))
                59u.toUByte() -> Poll.Ready(Result.Ok(ChunkedState.Extension))
                13u.toUByte() -> Poll.Ready(Result.Ok(ChunkedState.SizeLf))
                else -> Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidInput, "Invalid chunk size linear white space")))
            }
        }

        public fun <R : MemRead> readExtension(cx: Context, rdr: R, extensionsCnt: MutRef<ULong>): Poll<Result<ChunkedState, Error>> {
            val extensionsCnt1 = extensionsCnt
            trace("read_extension")
            // We don't care about extensions really at all. Just ignore them.
            // They "end" at the next CRLF.
            //
            // However, some implementations may not check for the CR, so to save
            // them from themselves, we reject extensions containing plain LF as
            // well.
            return when (run {
                val buf = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(rdr.readMem(cx, 1))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                if (!buf.isEmpty()) {
                    buf[0]
                } else {
                    return Poll.Ready(Result.Err(Error.new(ErrorKind.UnexpectedEof, "unexpected EOF during chunk size line")))
                }
            }) {
                13u.toUByte() -> Poll.Ready(Result.Ok(ChunkedState.SizeLf))
                10u.toUByte() -> Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "invalid chunk extension contains newline")))
                else -> {
                    (extensionsCnt1).let { targetPlace -> var currentValue = targetPlace.read(); currentValue += (1uL); targetPlace.write(currentValue) }
                    if ((extensionsCnt1).read() >= CHUNKED_EXTENSIONS_LIMIT) {
                        Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "chunk extensions over limit")))
                    } else {
                        Poll.Ready(Result.Ok(ChunkedState.Extension))
                    }
                }
            }
        }

        public fun <R : MemRead> readSizeLf(cx: Context, rdr: R, size: ULong): Poll<Result<ChunkedState, Error>> {
            trace("Chunk size is {:?}", size)
            return when (run {
                val buf = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(rdr.readMem(cx, 1))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                if (!buf.isEmpty()) {
                    buf[0]
                } else {
                    return Poll.Ready(Result.Err(Error.new(ErrorKind.UnexpectedEof, "unexpected EOF during chunk size line")))
                }
            }) {
                10u.toUByte() -> {
                    if (size == 0uL) {
                        Poll.Ready(Result.Ok(ChunkedState.EndCr))
                    } else {
                        debug("incoming chunked header: {0:#X} ({0} bytes)", size)
                        Poll.Ready(Result.Ok(ChunkedState.Body))
                    }
                }
                else -> Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidInput, "Invalid chunk size LF")))
            }
        }

        public fun <R : MemRead> readBody(cx: Context, rdr: R, rem: MutRef<ULong>, buf: Bytes?): Poll<Result<ChunkedState, Error>> {
            val rem1 = rem
            var buf1 = buf
            trace("Chunked read, remaining={:?}", rem1)
            // cap remaining bytes at the max capacity of Int
            val remCap =
                run {
                    val matchVal = (rem1).read()
                    when {
                        matchVal > Int.MAX_VALUE.toULong() -> Int.MAX_VALUE
                        else -> {
                            val r = matchVal
                            r.toInt()
                        }
                    }
                }
            val toRead = remCap
            val slice = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(rdr.readMem(cx, toRead))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
            val count = slice.len()
            if (count == 0) {
                (rem1).write(0)
                return Poll.Ready(Result.Err(Error.new(ErrorKind.UnexpectedEof, IncompleteBody())))
            }
            buf1 = slice
            (rem1).let { targetPlace -> var currentValue = targetPlace.read(); currentValue -= (count.toULong()); targetPlace.write(currentValue) }
            return if ((rem1).read() > 0uL) {
                Poll.Ready(Result.Ok(ChunkedState.Body))
            } else {
                Poll.Ready(Result.Ok(ChunkedState.BodyCr))
            }
        }

        public fun <R : MemRead> readBodyCr(cx: Context, rdr: R): Poll<Result<ChunkedState, Error>> {
            return when (run {
                val buf = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(rdr.readMem(cx, 1))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                if (!buf.isEmpty()) {
                    buf[0]
                } else {
                    return Poll.Ready(Result.Err(Error.new(ErrorKind.UnexpectedEof, "unexpected EOF during chunk size line")))
                }
            }) {
                13u.toUByte() -> Poll.Ready(Result.Ok(ChunkedState.BodyLf))
                else -> Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidInput, "Invalid chunk body CR")))
            }
        }

        public fun <R : MemRead> readBodyLf(cx: Context, rdr: R): Poll<Result<ChunkedState, Error>> {
            return when (run {
                val buf = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(rdr.readMem(cx, 1))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                if (!buf.isEmpty()) {
                    buf[0]
                } else {
                    return Poll.Ready(Result.Err(Error.new(ErrorKind.UnexpectedEof, "unexpected EOF during chunk size line")))
                }
            }) {
                10u.toUByte() -> Poll.Ready(Result.Ok(ChunkedState.Start))
                else -> Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidInput, "Invalid chunk body LF")))
            }
        }

        public fun <R : MemRead> readTrailer(cx: Context, rdr: R, trailersBuf: BytesMut?, h1MaxHeaderSize: Int): Poll<Result<ChunkedState, Error>> {
            trace("read_trailer")
            val byte = run {
                val buf = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(rdr.readMem(cx, 1))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                if (!buf.isEmpty()) {
                    buf[0]
                } else {
                    return Poll.Ready(Result.Err(Error.new(ErrorKind.UnexpectedEof, "unexpected EOF during chunk size line")))
                }
            }
            val trailersBuf1 = trailersBuf ?: return Poll.Ready(Result.Err(Error.other("h1 decode: trailer buf is None while it was expected to be available to write read trailer byte")))
            trailersBuf1.putU8(byte)
            if (trailersBuf1.len() >= h1MaxHeaderSize) {
                return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "chunk trailers bytes over limit")))
            }
            return when (byte) {
                13u.toUByte() -> Poll.Ready(Result.Ok(ChunkedState.TrailerLf))
                else -> Poll.Ready(Result.Ok(ChunkedState.Trailer))
            }
        }

        public fun <R : MemRead> readTrailerLf(cx: Context, rdr: R, trailersBuf: BytesMut?, trailersCnt: MutRef<Int>, h1MaxHeaders: Int, h1MaxHeaderSize: Int): Poll<Result<ChunkedState, Error>> {
            val trailersCnt1 = trailersCnt
            val byte = run {
                val buf = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(rdr.readMem(cx, 1))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                if (!buf.isEmpty()) {
                    buf[0]
                } else {
                    return Poll.Ready(Result.Err(Error.new(ErrorKind.UnexpectedEof, "unexpected EOF during chunk size line")))
                }
            }
            return when (byte) {
                10u.toUByte() -> {
                    if ((trailersCnt1).read() >= h1MaxHeaders) {
                        return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "chunk trailers count overflow")))
                    }
                    (trailersCnt1).let { targetPlace -> var currentValue = targetPlace.read(); currentValue += (1); targetPlace.write(currentValue) }
                    val trailersBuf1 = trailersBuf ?: return Poll.Ready(Result.Err(Error.other("h1 decode: trailer buf is None while it was expected to be available to write NL byte")))
                    trailersBuf1.putU8(byte)
                    if (trailersBuf1.len() >= h1MaxHeaderSize) {
                        return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "chunk trailers bytes over limit")))
                    }
                    Poll.Ready(Result.Ok(ChunkedState.EndCr))
                }
                else -> Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidInput, "Invalid trailer end LF")))
            }
        }

        public fun <R : MemRead> readEndCr(cx: Context, rdr: R, trailersBuf: BytesMut?, h1MaxHeaderSize: Int): Poll<Result<ChunkedState, Error>> {
            var trailersBuf1 = trailersBuf
            val byte = run {
                val buf = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(rdr.readMem(cx, 1))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                if (!buf.isEmpty()) {
                    buf[0]
                } else {
                    return Poll.Ready(Result.Err(Error.new(ErrorKind.UnexpectedEof, "unexpected EOF during chunk size line")))
                }
            }
            return when (byte) {
                13u.toUByte() -> {
                    if (trailersBuf1 != null) {
                        val trailersBuf2 = trailersBuf1
                        trailersBuf2.putU8(byte)
                        if (trailersBuf2.len() >= h1MaxHeaderSize) {
                            return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "chunk trailers bytes over limit")))
                        }
                    }
                    Poll.Ready(Result.Ok(ChunkedState.EndLf))
                }
                else -> {
                    val byte1 = byte
                    when (trailersBuf1) {
                        null -> {
                            // 64 will fit a single Expires header without reallocating
                            val buf1 = BytesMut.withCapacity(64)
                            buf1.putU8(byte1)
                            trailersBuf1 = buf1
                        }
                        else -> {
                            val trailersBuf3 = trailersBuf1
                            trailersBuf3.putU8(byte1)
                            if (trailersBuf3.len() >= h1MaxHeaderSize) {
                                return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "chunk trailers bytes over limit")))
                            }
                        }
                    }
                    Poll.Ready(Result.Ok(ChunkedState.Trailer))
                }
            }
        }

        public fun <R : MemRead> readEndLf(cx: Context, rdr: R, trailersBuf: BytesMut?, h1MaxHeaderSize: Int): Poll<Result<ChunkedState, Error>> {
            val byte = run {
                val buf = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(rdr.readMem(cx, 1))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                if (!buf.isEmpty()) {
                    buf[0]
                } else {
                    return Poll.Ready(Result.Err(Error.new(ErrorKind.UnexpectedEof, "unexpected EOF during chunk size line")))
                }
            }
            return when (byte) {
                10u.toUByte() -> {
                    if (trailersBuf != null) {
                        val trailersBuf1 = trailersBuf
                        trailersBuf1.putU8(byte)
                        if (trailersBuf1.len() >= h1MaxHeaderSize) {
                            return Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidData, "chunk trailers bytes over limit")))
                        }
                    }
                    Poll.Ready(Result.Ok(ChunkedState.End))
                }
                else -> Poll.Ready(Result.Err(Error.new(ErrorKind.InvalidInput, "Invalid chunk end LF")))
            }
        }
    }
}

public open class StepArgs internal constructor(
    chunkSizeCtorArg: MutRef<ULong>,
    public var chunkBuf: Bytes?,
    extensionsCntCtorArg: MutRef<ULong>,
    public var trailersBuf: BytesMut?,
    trailersCntCtorArg: MutRef<Int>,
    public var maxHeadersCnt: Int,
    public var maxHeadersBytes: Int,
) {
    public var chunkSize: MutRef<ULong> = chunkSizeCtorArg
        internal set

    public var extensionsCnt: MutRef<ULong> = extensionsCntCtorArg
        internal set

    public var trailersCnt: MutRef<Int> = trailersCntCtorArg
        internal set

    public companion object {
        public operator fun invoke(
            chunkSize: MutRef<ULong>,
            chunkBuf: Bytes?,
            extensionsCnt: MutRef<ULong>,
            trailersBuf: BytesMut?,
            trailersCnt: MutRef<Int>,
            maxHeadersCnt: Int,
            maxHeadersBytes: Int,
        ): StepArgs = StepArgs(
            chunkSizeCtorArg = chunkSize,
            chunkBuf = chunkBuf,
            extensionsCntCtorArg = extensionsCnt,
            trailersBuf = trailersBuf,
            trailersCntCtorArg = trailersCnt,
            maxHeadersCnt = maxHeadersCnt,
            maxHeadersBytes = maxHeadersBytes,
        )
    }
}

// Note: disallow Transfer-Encoding, Content-Length, Trailer, etc in trailers ??
internal fun decodeTrailers(buf: BytesMut, count: Int): Result<HeaderMap, Error> {
    val trailers = HeaderMap.new()
    val headers = Vec.fromElem(EMPTY_HEADER, count)
    val res = parseHeaders(buf, headers)
    return when {
        res is Result.Ok && res.okValue() is Status.Complete -> {
            val okValueVal = res.okValue()
            val headers1 = (okValueVal as Status.Complete<*>).value.second
            for (header in headers1.iter()) {
                val name = when (val tryResult = HeaderName.tryFrom(header.name)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<HeaderMap, Error>(Error.new(ErrorKind.InvalidInput, RustAllocString.from("Invalid header name: $header"))) }
                val value = when (val tryResult1 = HeaderValue.fromBytes(header.value)) { is Result.Ok<*, *> -> tryResult1.okValue(); is Result.Err<*, *> -> return Result.Err<HeaderMap, Error>(Error.new(ErrorKind.InvalidInput, RustAllocString.from("Invalid header value: $header"))) }
                trailers.insert(name, value)
            }
            Result.Ok<HeaderMap, Error>(trailers)
        }
        res is Result.Ok && res.okValue() is Status.Partial -> Result.Err<HeaderMap, Error>(Error.new(ErrorKind.InvalidInput, "Partial header"))
        res is Result.Err -> {
            val e = res.errValue()
            Result.Err<HeaderMap, Error>(Error.new(ErrorKind.InvalidInput, e))
        }
        else -> error("unreachable")
    }
}

public open class IncompleteBody : StdError {
    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            f.append("end of file before message length reached")
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    override fun toString(): String = StringBuilder().also { this.fmt(it) }.toString()

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<IncompleteBody> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "IncompleteBody",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    IncompleteBody()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<IncompleteBody> = TYPE_LAYOUT
    }
}
