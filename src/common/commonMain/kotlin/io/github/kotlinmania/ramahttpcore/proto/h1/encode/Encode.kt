// port-lint: source proto/h1/encode.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.ramahttpcore.proto.h1.encode

import io.github.kotlinmania.ahash.HashMap
import io.github.kotlinmania.ahash.HashMapExt
import io.github.kotlinmania.ramacore.bytes.Buf
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.bytes.buf.Chain
import io.github.kotlinmania.ramacore.bytes.buf.Take
import io.github.kotlinmania.ramahttpcore.h2.proto.error.Error
import io.github.kotlinmania.ramahttpcore.proto.h1.io.WriteBuf
import io.github.kotlinmania.ramahttpcore.proto.h1.io.buffer
import io.github.kotlinmania.ramahttpcore.proto.h1.role.writeHeaders
import io.github.kotlinmania.ramahttpcore.proto.h1.role.writeHeadersTitleCase
import io.github.kotlinmania.ramahttptypes.HeaderMap
import io.github.kotlinmania.ramahttptypes.HeaderName
import io.github.kotlinmania.ramahttptypes.HeaderValue
import io.github.kotlinmania.ramahttptypes.header.AUTHORIZATION
import io.github.kotlinmania.ramahttptypes.header.CACHE_CONTROL
import io.github.kotlinmania.ramahttptypes.header.CONTENT_ENCODING
import io.github.kotlinmania.ramahttptypes.header.CONTENT_RANGE
import io.github.kotlinmania.ramahttptypes.header.CONTENT_TYPE
import io.github.kotlinmania.ramahttptypes.header.ContentLength
import io.github.kotlinmania.ramahttptypes.header.HOST
import io.github.kotlinmania.ramahttptypes.header.MAX_FORWARDS
import io.github.kotlinmania.ramahttptypes.header.SET_COOKIE
import io.github.kotlinmania.ramahttptypes.header.TE
import io.github.kotlinmania.ramahttptypes.header.TRAILER
import io.github.kotlinmania.ramahttptypes.header.TRANSFER_ENCODING
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.cmp.Ordering
import io.github.kotlinmania.rustlang.core.fmt.DebugStruct
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.io.write.Write
import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.mem.PrimitiveArrayLayouts
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.mem.kmCompareValues
import io.github.kotlinmania.rustlang.core.result.Result

public typealias StaticBuf = List<UByte>

/**
 * Encoders to handle different Transfer-Encodings.
 */
public open class Encoder(
    public var kind: Kind,
    internal var isLast: Boolean,
) {
    public open fun clone(): Encoder = Encoder(kind, isLast)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is Encoder) return false
        if (this.kind != other.kind) return false
        if (this.isLast != other.isLast) return false
        return true
    }

    override fun hashCode(): Int {
        var result = this.kind.hashCode()
        result = 31 * result + this.isLast.hashCode()
        return result
    }

    override fun toString(): String = "Encoder(kind=$kind, isLast=$isLast)"

    public open fun intoChunkedWithTrailingFields(trailers: Vec<HeaderValue, Global>): Encoder =
        when (this.kind) {
            is Kind.Chunked -> Encoder(kind = Kind.Chunked(trailers), isLast = this.isLast)
            Kind.CloseDelimited -> this
            is Kind.Length -> this
        }

    public open fun isEof(): Boolean =
        run {
            val matchVal = this.kind
            when {
                matchVal is Kind.Length && matchVal.value == 0 -> true
                else -> false
            }
        }

    public open fun setLast(isLast: Boolean): Encoder {
        val selfMut = this.clone()
        selfMut.isLast = isLast
        return selfMut
    }

    public open fun isLast(): Boolean = this.isLast

    public open fun isCloseDelimited(): Boolean =
        when (this.kind) {
            Kind.CloseDelimited -> true
            else -> false
        }

    public open fun isChunked(): Boolean =
        when (this.kind) {
            is Kind.Chunked -> true
            else -> false
        }

    public open fun <B> end(): Result<EncodedBuf<B>?, NotEof> =
        run {
            val matchVal = this.kind
            when {
                matchVal == Kind.CloseDelimited -> Result.Ok<EncodedBuf<B>?, NotEof>(null)
                matchVal is Kind.Length && matchVal.value == 0 -> Result.Ok<EncodedBuf<B>?, NotEof>(null)
                matchVal is Kind.Chunked -> Result.Ok<EncodedBuf<B>?, NotEof>(EncodedBuf(kind = BufKind.ChunkedEnd("0\r\n\r\n".encodeToByteArray())))
                matchVal is Kind.Length -> {
                    val (n) = matchVal
                    Result.Err<EncodedBuf<B>?, NotEof>(NotEof(n))
                }
                else -> error("unreachable")
            }
        }

    public open fun <B> encode(msg: B): EncodedBuf<B> where B : Buf {
        val len = msg.remaining()
        check(len > 0) { "encode() called with empty buf" }
        val kind =
            when (val matchVal = this.kind) {
                is Kind.Chunked -> {
                    trace("encoding chunked {}B", len)
                    val buf = ChunkSize.new(len).chain(msg).chain((("\r\n".encodeToByteArray() as Any?) as List<UByte>))
                    BufKind.Chunked(buf)
                }
                is Kind.Length -> {
                    var (remaining) = matchVal
                    try {
                        trace("sized write, len = {}", len)
                        if (len.toULong() > remaining) {
                            val limit = remaining.toInt()
                            remaining = 0uL
                            BufKind.Limited(msg.take(limit))
                        } else {
                            remaining -= len.toULong()
                            BufKind.Exact(msg)
                        }
                    } finally {
                                        matchVal.value = remaining
                    }
                }
                Kind.CloseDelimited -> {
                    trace("close delimited write {}B", len)
                    BufKind.Exact(msg)
                }
            }
        return EncodedBuf(kind = kind)
    }

    public open fun <B> encodeTrailers(trailers: HeaderMap, titleCaseHeaders: Boolean): EncodedBuf<B>? {
        trace("encoding trailers")
        return run {
            val matchVal = this.kind
            when {
                matchVal is Kind.Chunked && matchVal.value != null -> {
                    val allowedTrailerFields = matchVal.value!!
                    val allowedTrailerFieldMap = allowedTrailerFieldMap(allowedTrailerFields)
                    var curName = null
                    var allowedTrailers = HeaderMap.new()
                    for ((optName, value) in trailers) {
                        if (optName != null) {
                            val n = optName
                            curName = n
                        }
                        val name = curName ?: run {
                            debug("trailer value without header name: ignore...")
                            continue
                        }
                        if (allowedTrailerFieldMap.containsKey(name)) {
                            if (isValidTrailerField(name)) {
                                allowedTrailers.insert(name, value)
                            } else {
                                debug("trailer field is not valid: {}", name)
                            }
                        } else {
                            debug("trailer header name not found in trailer header: {}", name)
                        }
                    }
                    val buf = Vec.new()
                    if (titleCaseHeaders) {
                        writeHeadersTitleCase(allowedTrailers, buf)
                    } else {
                        writeHeaders(allowedTrailers, buf)
                    }
                    if (buf.isEmpty()) {
                        return null
                    }
                    EncodedBuf(kind = BufKind.Trailers("0\r\n".encodeToByteArray().chain(Bytes.from(buf)).chain("\r\n".encodeToByteArray())))
                }
                matchVal is Kind.Chunked && matchVal.value == null -> {
                    debug("attempted to encode trailers, but the trailer header is not set")
                    null
                }
                matchVal == Kind.CloseDelimited -> {
                    debug("attempted to encode trailers for non-chunked response")
                    null
                }
                matchVal is Kind.Length -> {
                    debug("attempted to encode trailers for non-chunked response")
                    null
                }
                else -> error("unreachable")
            }
        }
    }

    public open fun <B> encodeAndEnd(msg: B, dst: WriteBuf<EncodedBuf<B>>): Boolean where B : Buf {
        val len = msg.remaining()
        check(len > 0) { "encode() called with empty buf" }
        return when (val matchVal = this.kind) {
            is Kind.Chunked -> {
                trace("encoding chunked {}B", len)
                val buf = ChunkSize.new(len).chain(msg).chain((("\r\n0\r\n\r\n".encodeToByteArray() as Any?) as List<UByte>))
                dst.buffer(buf)
                !this.isLast
            }
            is Kind.Length -> {
                val (remaining) = matchVal
                trace("sized write, len = {}", len)
                when (kmCompareValues((len.toULong()), remaining).let { cmpSign ->
                    when {
                        cmpSign < 0 -> Ordering.Less
                        cmpSign > 0 -> Ordering.Greater
                        else -> Ordering.Equal
                    }
                }) {
                    Ordering.Equal -> {
                        dst.buffer(msg)
                        !this.isLast
                    }
                    Ordering.Greater -> {
                        dst.buffer(msg.take(remaining.toInt()))
                        !this.isLast
                    }
                    Ordering.Less -> {
                        dst.buffer(msg)
                        false
                    }
                }
            }
            Kind.CloseDelimited -> {
                trace("close delimited write {}B", len)
                dst.buffer(msg)
                false
            }
        }
    }

    public companion object {
        public fun new(kind: Kind): Encoder = Encoder(kind = kind, isLast = false)

        public fun chunked(): Encoder = Encoder.new(Kind.Chunked(null))

        public fun length(len: ULong): Encoder = Encoder.new(Kind.Length(len))

        public fun closeDelimited(): Encoder = Encoder.new(Kind.CloseDelimited)
    }
}

public open class EncodedBuf<B>(
    public var kind: BufKind<B>,
) {
    override fun toString(): String = "EncodedBuf(kind=$kind)"

    public companion object
}

public open class NotEof(
    public var value: ULong,
) : io.github.kotlinmania.rustlang.core.error.Error {
    public var field0: ULong
        get() = value
        set(v) {
            value = v
        }

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            f.append("early end, expected ${this.value} more bytes")
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    override fun toString(): String = StringBuilder().also { this.fmt(it) }.toString()

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<NotEof> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "NotEof",
                    fields = listOf(
                        FieldSpec("value", 8L, 8L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    NotEof(
                        (PrimitiveLayouts.U64).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.U64).writeNative(addr, value.value)
                },
            )

        public fun typeLayout(): StructTypeLayout<NotEof> = TYPE_LAYOUT
    }
}

public sealed class Kind {
    /**
     * An Encoder for when Transfer-Encoding includes `chunked`.
     */
    public class Chunked internal constructor(valueCtorArg: Vec<HeaderValue, Global>?) : Kind() {
        public var value: Vec<HeaderValue, Global>? = valueCtorArg
            internal set

        public operator fun component1(): Vec<HeaderValue, Global>? = this.value

        public fun copy(value: Vec<HeaderValue, Global>? = this.value): Chunked = Chunked(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Chunked) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = (this.value?.hashCode() ?: 0)

        public companion object {
            public operator fun invoke(
                value: Vec<HeaderValue, Global>?,
            ): Chunked = Chunked(
                valueCtorArg = value,
            )
        }
    }

    /**
     * An Encoder for when Content-Length is set.
     *
     * Enforces that the body is not longer than the Content-Length header.
     */
    public data class Length(
        public var value: ULong,
    ) : Kind()

    /**
     * An Encoder for when neither Content-Length nor Chunked encoding is set.
     *
     * This is mostly only used with HTTP/1.0 with a length. This kind requires
     * the connection to be closed when the body is finished.
     */
    public data object CloseDelimited : Kind()

    public fun rustEquals(other: Kind): Boolean = this == other
}

public sealed class BufKind<B> {
    public data class Exact<B>(
        public var value: B,
    ) : BufKind<B>()
    public data class Limited<B>(
        public var value: Take<B>,
    ) : BufKind<B>()
    public class Chunked<B> internal constructor(valueCtorArg: Chain<Chain<ChunkSize, B>, StaticBuf>) : BufKind<B>() {
        public var value: Chain<Chain<ChunkSize, B>, StaticBuf> = valueCtorArg
            internal set

        public operator fun component1(): Chain<Chain<ChunkSize, B>, StaticBuf> = this.value

        public fun copy(value: Chain<Chain<ChunkSize, B>, StaticBuf> = this.value): Chunked<B> = Chunked<B>(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Chunked<*>) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = this.value.hashCode()

        public companion object {
            public operator fun <B> invoke(
                value: Chain<Chain<ChunkSize, B>, StaticBuf>,
            ): Chunked<B> = Chunked<B>(
                valueCtorArg = value,
            )
        }
    }
    public data class ChunkedEnd<B>(
        public var value: StaticBuf,
    ) : BufKind<B>()
    public class Trailers<B> internal constructor(valueCtorArg: Chain<Chain<StaticBuf, Bytes>, StaticBuf>) : BufKind<B>() {
        public var value: Chain<Chain<StaticBuf, Bytes>, StaticBuf> = valueCtorArg
            internal set

        public operator fun component1(): Chain<Chain<StaticBuf, Bytes>, StaticBuf> = this.value

        public fun copy(value: Chain<Chain<StaticBuf, Bytes>, StaticBuf> = this.value): Trailers<B> = Trailers<B>(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Trailers<*>) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = this.value.hashCode()

        public companion object {
            public operator fun <B> invoke(
                value: Chain<Chain<StaticBuf, Bytes>, StaticBuf>,
            ): Trailers<B> = Trailers<B>(
                valueCtorArg = value,
            )
        }
    }
}

internal fun isValidTrailerField(name: HeaderName): Boolean =
    !when (name) {
        AUTHORIZATION, CACHE_CONTROL, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, HOST, MAX_FORWARDS, SET_COOKIE, TRAILER, TRANSFER_ENCODING, TE -> true
        else -> false
    }

internal fun allowedTrailerFieldMap(allowedTrailerFields: Vec<HeaderValue, Global>): MutableMap<RustAllocString, Unit> {
    val trailerMap = mutableMapOf()
    for (headerValue in allowedTrailerFields) {
        when (val matchVal = headerValue.toStr()) {
            is Result.Ok -> {
                val headerStr = matchVal.okValue()
                val items: Vec<String, Global> = Vec.from(headerStr.split(',').map({ item -> item.trim() }).toList(), NativeHandleTypeLayout<String>())
                for (item in items) {
                    trailerMap.entry(RustAllocString.from(item)).orInsert(Unit)
                }
            }
            else -> {}
        }
    }
    return trailerMap
}

public fun <B> EncodedBuf<B>.remaining(): Int where B : Buf =
    when (val matchVal = this.kind) {
        is BufKind.Exact -> {
            val (b) = matchVal
            b.remaining()
        }
        is BufKind.Limited -> {
            val (b1) = matchVal
            b1.remaining()
        }
        is BufKind.Chunked -> {
            val (b2) = matchVal
            b2.remaining()
        }
        is BufKind.ChunkedEnd -> {
            val (b3) = matchVal
            b3.remaining()
        }
        is BufKind.Trailers -> {
            val (b4) = matchVal
            b4.remaining()
        }
    }

public fun <B> EncodedBuf<B>.chunk(): List<UByte> where B : Buf =
    when (val matchVal = this.kind) {
        is BufKind.Exact -> {
            val (b) = matchVal
            b.chunk()
        }
        is BufKind.Limited -> {
            val (b1) = matchVal
            b1.chunk()
        }
        is BufKind.Chunked -> {
            val (b2) = matchVal
            b2.chunk()
        }
        is BufKind.ChunkedEnd -> {
            val (b3) = matchVal
            b3.chunk()
        }
        is BufKind.Trailers -> {
            val (b4) = matchVal
            b4.chunk()
        }
    }

public fun <B> EncodedBuf<B>.advance(cnt: Int) where B : Buf {
    when (val matchVal = this.kind) {
        is BufKind.Exact -> {
            val (b) = matchVal
            b.advance(cnt)
        }
        is BufKind.Limited -> {
            val (b1) = matchVal
            b1.advance(cnt)
        }
        is BufKind.Chunked -> {
            val (b2) = matchVal
            b2.advance(cnt)
        }
        is BufKind.ChunkedEnd -> {
            val (b3) = matchVal
            b3.advance(cnt)
        }
        is BufKind.Trailers -> {
            val (b4) = matchVal
            b4.advance(cnt)
        }
    }
}

public fun <B> EncodedBuf<B>.chunksVectored(dst: MutableList<IoSlice>): Int where B : Buf =
    when (val matchVal = this.kind) {
        is BufKind.Exact -> {
            val (b) = matchVal
            b.chunksVectored(dst)
        }
        is BufKind.Limited -> {
            val (b1) = matchVal
            b1.chunksVectored(dst)
        }
        is BufKind.Chunked -> {
            val (b2) = matchVal
            b2.chunksVectored(dst)
        }
        is BufKind.ChunkedEnd -> {
            val (b3) = matchVal
            b3.chunksVectored(dst)
        }
        is BufKind.Trailers -> {
            val (b4) = matchVal
            b4.chunksVectored(dst)
        }
    }

public val USIZE_BYTES: Int = 8

// each byte will become 2 hex
public val CHUNK_SIZE_MAX_BYTES: Int = USIZE_BYTES * 2

public open class ChunkSize(
    public var bytes: UByteArray,
    public var pos: UByte,
    public var len: UByte,
) : Buf,
    Appendable {
    public open fun clone(): ChunkSize = ChunkSize(bytes, pos, len)

    public override fun append(value: CharSequence?): Appendable { this.writeStr(value?.toString() ?: "null"); return this }

    public override fun append(value: CharSequence?, startIndex: Int, endIndex: Int): Appendable { this.writeStr((value ?: "null").subSequence(startIndex, endIndex).toString()); return this }

    public override fun append(value: Char): Appendable { this.writeStr(value.toString()); return this }

    public open fun writeFmt(s: String) { this.writeStr(s) }

    public open fun remaining(): Int = (this.len - this.pos).into()

    public open fun chunk(): List<UByte> = ((this.bytes).sliceArray(this.pos.into() until this.len.into())).asList()

    public open fun advance(cnt: Int) {
        check(cnt <= this.remaining())
        this.pos += cnt.toUByte()
        // just asserted cnt fits in u8
    }

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            DebugStruct(f, "ChunkSize")
                .field("bytes", ((this.bytes).sliceArray(0 until this.len.into())))
                .field("pos", this.pos)
                .finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    public open fun writeStr(num: String): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> {
        (((this.bytes).sliceArray(this.len.into() until this.bytes.size))).writeAll(num.encodeToByteArray().map { it.toUByte() })
        this.len += num.length.toUByte()
        // safe because bytes is never bigger than 256
        return Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
    }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<ChunkSize> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "ChunkSize",
                    fields = listOf(
                        FieldSpec("bytes", ((CHUNK_SIZE_MAX_BYTES + 2).toLong() * (PrimitiveLayouts.U8).strideBytes), 1L),
                        FieldSpec("pos", 1L, 1L),
                        FieldSpec("len", 1L, 1L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    ChunkSize(
                        (PrimitiveArrayLayouts.uByteArray(CHUNK_SIZE_MAX_BYTES + 2)).readNative(addr),
                        (PrimitiveLayouts.U8).readNative(addr + TYPE_LAYOUT.structLayout.offsetOf("pos")),
                        (PrimitiveLayouts.U8).readNative(addr + TYPE_LAYOUT.structLayout.offsetOf("len")),
                    )
                },
                { addr, value ->
                    (PrimitiveArrayLayouts.uByteArray(CHUNK_SIZE_MAX_BYTES + 2)).writeNative(addr, value.bytes)
                    (PrimitiveLayouts.U8).writeNative(addr + TYPE_LAYOUT.structLayout.offsetOf("pos"), value.pos)
                    (PrimitiveLayouts.U8).writeNative(addr + TYPE_LAYOUT.structLayout.offsetOf("len"), value.len)
                },
            )

        public fun typeLayout(): StructTypeLayout<ChunkSize> = TYPE_LAYOUT

        public fun new(len: Int): ChunkSize {
            val size = ChunkSize(bytes = UByteArray(CHUNK_SIZE_MAX_BYTES + 2) { 0u.toUByte() }, pos = 0u.toUByte(), len = 0u.toUByte())
            val writeResult = size.append("$len\r\n")
            check(writeResult.isOk()) { "CHUNK_SIZE_MAX_BYTES should fit any usize: $writeResult" }
            return size
        }
    }
}

public fun <B : Buf> fromEncodedBufB(buf: B): EncodedBuf<B> = EncodedBuf(kind = BufKind.Exact(buf))

public fun <B : Buf> fromEncodedBufB(buf: Take<B>): EncodedBuf<B> = EncodedBuf(kind = BufKind.Limited(buf))

public fun <B : Buf> fromEncodedBufB(buf: Chain<Chain<ChunkSize, B>, StaticBuf>): EncodedBuf<B> = EncodedBuf(kind = BufKind.Chunked(buf))
