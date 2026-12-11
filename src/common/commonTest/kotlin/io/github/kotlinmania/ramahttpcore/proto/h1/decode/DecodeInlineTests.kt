// port-lint: tests proto/h1/decode.rs
package io.github.kotlinmania.ramahttpcore.proto.h1.decode

import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.bytes.BytesMut
import io.github.kotlinmania.ramahttpcore.h2.codec.framedwrite.pollRead
import io.github.kotlinmania.ramahttpcore.proto.h1.decode.Kind.chunked
import io.github.kotlinmania.ramahttpcore.proto.h1.decode.Kind.eof
import io.github.kotlinmania.ramahttpcore.proto.h1.decode.Kind.length
import io.github.kotlinmania.ramahttpcore.proto.h1.role.DEFAULT_MAX_HEADERS
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.string.fromUtf8String
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind.InvalidData
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind.InvalidInput
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind.UnexpectedEof
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.withStackFrame
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.ptr.constptr.asRef
import io.github.kotlinmania.rustlang.core.ptr.constptr.len
import io.github.kotlinmania.rustlang.core.ptr.constptr.read
import io.github.kotlinmania.rustlang.core.ptr.nonnull.NonNull
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.core.slice.copyFromSlice
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.slice.splitAt
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.rustlang.std.future.pollFn
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.ReadBuf
import io.github.kotlinmania.tokiotest.io.Builder

public fun kotlin.reflect.KMutableProperty0<List<UByte>>.readMem(arg0: Context, len: Int): Poll<Result<Bytes, Error>> {
    var selfMut by this
    val n = minOf(len, selfMut.size)
    return if (n > 0) {
        val (a, b) = selfMut.splitAt(n)
        val buf = Bytes.copyFromSlice(a)
        selfMut = b
        Poll.Ready(Result.Ok(buf))
    } else {
        Poll.Ready(Result.Ok(Bytes.new()))
    }
}

public fun AsyncRead.readMem(cx: Context, len: Int): Poll<Result<Bytes, Error>> {
    val v = Vec.fromElem(0, len)
    val buf = ReadBuf.new(v)
    io.github.kotlinmania.ramahttpcore.h2.ready(when (val tryResult = Pin.new(this).pollRead(cx, buf)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) })
    return Poll.Ready(Result.Ok(Bytes.copyFromSlice(buf.filled())))
}

public fun Bytes.readMem(arg0: Context, len: Int): Poll<Result<Bytes, Error>> {
    val n = minOf(len, this.len())
    val ret = this.splitTo(n)
    return Poll.Ready(Result.Ok(ret))
}

// perform an async read using a custom buffer size and causing a blocking
// read at the specified byte
internal fun readAsync(decoder: Decoder, content: List<UByte>, blockAt: Int): RustAllocString {
    val outs = Vec.new<UByte>(PrimitiveLayouts.U8)
    var ins =
        if (blockAt == 0) {
            Builder
                .new()
                .wait(Duration.fromMillis(10uL))
                .read(content)
                .build()
        } else {
            Builder
                .new()
                .read(((content).subList(0, blockAt)))
                .wait(Duration.fromMillis(10uL))
                .read(((content).subList(blockAt, (content).size)))
                .build()
        }
    val ins1 = ((ins as Any?) as AsyncRead)
    while (true) {
        val buf = decoder.decodeFut(ins1).expect("unexpected decode error").intoData().expect("unexpected frame type")
        if (buf.isEmpty()) {
            break
            // eof
        }
        outs.extend(buf.asRef())
    }
    return fromUtf8String(outs).expect("decode String")
}

// iterate over the different ways that this async read could go.
// tests blocking a read at each byte along the content - The shotgun approach
internal fun allAsyncCases(content: String, expected: String, decoder: Decoder) {
    val contentLen = content.length
    for (blockAt in 0 until contentLen) {
        val actual = readAsync(decoder.clone(), content.encodeToByteArray().map { it.toUByte() }, blockAt)
        check(expected == actual)
        // , "Failed async. Blocking at ()", blockAt);
    }
}

public class DecodeInlineTests {
    //
    // use std.io;
    // use std.io.Write;
    // use Decoder;
    // use ChunkedState;
    // use amaCore.futures::(Async, Poll);
    // use ramaCore.bytes::(BytesMut, Bytes);
    // use mock.AsyncIo;
    //
    @kotlin.test.Test
    public fun testReadChunkSize() {
        fun read(s: String): ULong {
            return withStackFrame { stackFrame ->
                var state = ChunkedState.new()
                val rdr = s.encodeToByteArray().map { it.toUByte() }
                val localStorageL758C12 = stackFrame.alloc(PrimitiveLayouts.U64, 0uL)
                val localStorageL759C12 = stackFrame.alloc(PrimitiveLayouts.I32, 0)
                val localStorageL760C12 = stackFrame.alloc(PrimitiveLayouts.I32, 0)
                while (true) {
                    val result =
                        pollFn({ cx: Context ->
                            state.step(cx, rdr, StepArgs(chunkSize = localStorageL758C12, extensionsCnt = localStorageL759C12, chunkBuf = null, trailersBuf = null, trailersCnt = localStorageL760C12, maxHeadersCnt = DEFAULT_MAX_HEADERS, maxHeadersBytes = TRAILER_LIMIT))
                        })
                    val desc = RustAllocString.from("read_size failed for $s")
                    state = result.expect(desc)
                    if (state == ChunkedState.Body || state == ChunkedState.EndCr) {
                        break
                    }
                }
                return localStorageL758C12.read()
            }
        }
        fun readErr(s: String, expectedErr: ErrorKind) {
            withStackFrame { stackFrame ->
                var state = ChunkedState.new()
                val rdr = s.encodeToByteArray().map { it.toUByte() }
                val localStorageL790C12 = stackFrame.alloc(PrimitiveLayouts.I32, 0)
                val localStorageL791C12 = stackFrame.alloc(PrimitiveLayouts.I32, 0)
                val localStorageL792C12 = stackFrame.alloc(PrimitiveLayouts.I32, 0)
                while (true) {
                    val result =
                        pollFn({ cx: Context ->
                            state.step(cx, rdr, StepArgs(chunkSize = localStorageL790C12, extensionsCnt = localStorageL791C12, chunkBuf = null, trailersBuf = null, trailersCnt = localStorageL792C12, maxHeadersCnt = DEFAULT_MAX_HEADERS, maxHeadersBytes = TRAILER_LIMIT))
                        })
                    state = when (result) { is Result.Ok<*, *> -> {
                        val s1 = result.okValue()
                        s1
                    }; is Result.Err<*, *> -> {
                        val e = result.errValue()
                        check(expectedErr == e.kind()) { "Reading $s, expected $expectedErr, but got ${e.kind()}" }
                        return
                    } }
                    if (state == ChunkedState.Body || state == ChunkedState.End) {
                        error("Was Ok. Expected Err for $s")
                    }
                }
            }
        }
        check(1uL == read(NonNull.from("1\r\n").asPtr().asConstPtr()))
        check(1uL == read(NonNull.from("01\r\n").asPtr().asConstPtr()))
        check(0uL == read(NonNull.from("0\r\n").asPtr().asConstPtr()))
        check(0uL == read(NonNull.from("00\r\n").asPtr().asConstPtr()))
        check(10uL == read(NonNull.from("A\r\n").asPtr().asConstPtr()))
        check(10uL == read(NonNull.from("a\r\n").asPtr().asConstPtr()))
        check(255uL == read(NonNull.from("Ff\r\n").asPtr().asConstPtr()))
        check(255uL == read(NonNull.from("Ff   \r\n").asPtr().asConstPtr()))
        // Missing LF or CRLF
        readErr("F\rF", InvalidInput)
        readErr("F", UnexpectedEof)
        // Missing digit
        readErr("\r\n\r\n", InvalidInput)
        readErr("\r\n", InvalidInput)
        // Invalid hex digit
        readErr("X\r\n", InvalidInput)
        readErr("1X\r\n", InvalidInput)
        readErr("-\r\n", InvalidInput)
        readErr("-1\r\n", InvalidInput)
        // Acceptable (if not fully valid) extensions do not influence the size
        check(1uL == read(NonNull.from("1;extension\r\n").asPtr().asConstPtr()))
        check(10uL == read(NonNull.from("a;ext name=value\r\n").asPtr().asConstPtr()))
        check(1uL == read(NonNull.from("1;extension;extension2\r\n").asPtr().asConstPtr()))
        check(1uL == read(NonNull.from("1;;;  ;\r\n").asPtr().asConstPtr()))
        check(2uL == read(NonNull.from("2; extension...\r\n").asPtr().asConstPtr()))
        check(3uL == read(NonNull.from("3   ; extension=123\r\n").asPtr().asConstPtr()))
        check(3uL == read(NonNull.from("3   ;\r\n").asPtr().asConstPtr()))
        check(3uL == read(NonNull.from("3   ;   \r\n").asPtr().asConstPtr()))
        // Invalid extensions cause an error
        readErr("1 invalid extension\r\n", InvalidInput)
        readErr("1 A\r\n", InvalidInput)
        readErr("1;no CRLF", UnexpectedEof)
        readErr("1;reject\nnewlines\r\n", InvalidData)
        // Overflow
        readErr("f0000000000000003\r\n", InvalidData)
    }

    @kotlin.test.Test
    public fun testReadSizedEarlyEof() {
        val bytes = "foo bar".encodeToByteArray()
        val decoder = Decoder.length(10uL)
        check(decoder
            .decodeFut(bytes)
            .unwrap()
            .dataRef()
            .unwrap()
            .len() == 7)
        val e = decoder.decodeFut(bytes).unwrapErr()
        check(e.kind() == ErrorKind.UnexpectedEof)
    }

    @kotlin.test.Test
    public fun testReadChunkedEarlyEof() {
        val bytes = "9\r\nfoo bar".encodeToByteArray()
        val decoder = Decoder.chunked(null, null)
        check(decoder
            .decodeFut(bytes)
            .unwrap()
            .dataRef()
            .unwrap()
            .len() == 7)
        val e = decoder.decodeFut(bytes).unwrapErr()
        check(e.kind() == ErrorKind.UnexpectedEof)
    }

    @kotlin.test.Test
    public fun testReadChunkedSingleRead() {
        val mockBuf = "10\r\n1234567890abcdef\r\n0\r\n".encodeToByteArray()
        val buf = Decoder.chunked(null, null).decodeFut(mockBuf).expect("decode").intoData().expect("unknown frame type")
        check(16 == buf.len())
        val result = fromUtf8String(buf.asRef().toVec()).expect("decode String")
        check("1234567890abcdef" == result)
    }

    @kotlin.test.Test
    public fun testReadChunkedWithMissingZeroDigit() {
        // After reading a valid chunk, the ending is missing a zero.
        val mockBuf = "1\r\nZ\r\n\r\n\r\n".encodeToByteArray()
        val decoder = Decoder.chunked(null, null)
        val buf = decoder.decodeFut(mockBuf).expect("decode").intoData().expect("unknown frame type")
        check("Z" == buf)
        val err = decoder.decodeFut(mockBuf).expectErr("decode 2")
        check(err.kind() == ErrorKind.InvalidInput)
    }

    @kotlin.test.Test
    public fun testReadChunkedExtensionsOverLimit() {
        // construct a chunked body where each individual chunked extension
        // is totally fine, but combined is over the limit.
        val perChunk = CHUNKED_EXTENSIONS_LIMIT * 2uL / 3uL
        val scratch = Vec.new()
        for (unused in 0 until 2) {
            scratch.extend("1;".encodeToByteArray())
            scratch.extend("x".encodeToByteArray().repeat(perChunk.toInt()))
            scratch.extend("\r\nA\r\n".encodeToByteArray())
        }
        scratch.extend("0\r\n\r\n".encodeToByteArray())
        val mockBuf = Bytes.from(scratch)
        val decoder = Decoder.chunked(null, null)
        val buf1 = decoder.decodeFut(mockBuf).expect("decode1").intoData().expect("unknown frame type")
        check(buf1 == "A".encodeToByteArray())
        val err = decoder.decodeFut(mockBuf).expectErr("decode2")
        check(err.kind() == ErrorKind.InvalidData)
        check(err.toString() == "chunk extensions over limit")
    }

    @kotlin.test.Test
    public fun testReadChunkedTrailerWithMissingLf() {
        val mockBuf = "10\r\n1234567890abcdef\r\n0\r\nbad\r\r\n".encodeToByteArray()
        val decoder = Decoder.chunked(null, null)
        decoder.decodeFut(mockBuf).expect("decode")
        val e = decoder.decodeFut(mockBuf).unwrapErr()
        check(e.kind() == ErrorKind.InvalidInput)
    }

    @kotlin.test.Test
    public fun testReadChunkedAfterEof() {
        val mockBuf = "10\r\n1234567890abcdef\r\n0\r\n\r\n".encodeToByteArray()
        val decoder = Decoder.chunked(null, null)
        // normal read
        val buf = decoder.decodeFut(mockBuf).unwrap().intoData().expect("unknown frame type")
        check(16 == buf.len())
        val result = fromUtf8String(buf.asRef().toVec()).expect("decode String")
        check("1234567890abcdef" == result)
        // eof read
        val buf1 = decoder.decodeFut(mockBuf).expect("decode").intoData().expect("unknown frame type")
        check(0 == buf1.len())
        // ensure read after eof also returns eof
        val buf2 = decoder.decodeFut(mockBuf).expect("decode").intoData().expect("unknown frame type")
        check(0 == buf2.len())
    }

    @kotlin.test.Test
    public fun testReadLengthAsync() {
        val content = "foobar"
        allAsyncCases(content, content, Decoder.length(content.length.toULong()))
    }

    @kotlin.test.Test
    public fun testReadChunkedAsync() {
        val content = "3\r\nfoo\r\n3\r\nbar\r\n0\r\n\r\n"
        val expected = "foobar"
        allAsyncCases(content, expected, Decoder.chunked(null, null))
    }

    @kotlin.test.Test
    public fun testReadEofAsync() {
        val content = "foobar"
        allAsyncCases(content, content, Decoder.eof())
    }

    @kotlin.test.Test
    public fun testDecodeTrailers() {
        val buf = BytesMut.new()
        buf.extendFromSlice("Expires: Wed, 21 Oct 2015 07:28:00 GMT\r\nX-Stream-Error: failed to decode\r\n\r\n".encodeToByteArray())
        val headers = decodeTrailers(buf, 2).expect("decode_trailers")
        check(headers.len() == 2)
        check(headers.get("Expires")!! == "Wed, 21 Oct 2015 07:28:00 GMT")
        check(headers.get("X-Stream-Error")!! == "failed to decode")
    }

    @kotlin.test.Test
    public fun testTrailerMaxHeadersEnforced() {
        val h1MaxHeaders = 10
        val scratch = Vec.new()
        scratch.extend("10\r\n1234567890abcdef\r\n0\r\n".encodeToByteArray())
        for (i in 0 until h1MaxHeaders) {
            scratch.extend(RustAllocString.from("trailer$i: $i\r\n").asBytes())
        }
        scratch.extend("\r\n".encodeToByteArray())
        val mockBuf = Bytes.from(scratch)
        val decoder = Decoder.chunked(h1MaxHeaders, null)
        // ready chunked body
        val buf = decoder.decodeFut(mockBuf).unwrap().intoData().expect("unknown frame type")
        check(16 == buf.len())
        // eof read
        val err = decoder.decodeFut(mockBuf).expectErr("trailer fields over limit")
        check(err.kind() == ErrorKind.InvalidData)
    }

    @kotlin.test.Test
    public fun testTrailerMaxHeaderSizeHugeTrailer() {
        val maxHeaderSize = 1024
        val scratch = Vec.new()
        scratch.extend("10\r\n1234567890abcdef\r\n0\r\n".encodeToByteArray())
        scratch.extend(RustAllocString.from("huge_trailer: " + ("x".repeat(maxHeaderSize)) + "\r\n").asBytes())
        scratch.extend("\r\n".encodeToByteArray())
        val mockBuf = Bytes.from(scratch)
        val decoder = Decoder.chunked(null, maxHeaderSize)
        // ready chunked body
        val buf = decoder.decodeFut(mockBuf).unwrap().intoData().expect("unknown frame type")
        check(16 == buf.len())
        // eof read
        val err = decoder.decodeFut(mockBuf).expectErr("trailers over limit")
        check(err.kind() == ErrorKind.InvalidData)
    }

    @kotlin.test.Test
    public fun testTrailerMaxHeaderSizeManySmallTrailers() {
        val maxHeaders = 10
        val headerSize = 64
        val scratch = Vec.new()
        scratch.extend("10\r\n1234567890abcdef\r\n0\r\n".encodeToByteArray())
        for (i in 0 until maxHeaders) {
            scratch.extend(RustAllocString.from("trailer" + i + ": " + ("x".repeat(headerSize)) + "\r\n").asBytes())
        }
        scratch.extend("\r\n".encodeToByteArray())
        val mockBuf = Bytes.from(scratch)
        val decoder = Decoder.chunked(null, maxHeaders * headerSize)
        // ready chunked body
        val buf = decoder.decodeFut(mockBuf).unwrap().intoData().expect("unknown frame type")
        check(16 == buf.len())
        // eof read
        val err = decoder.decodeFut(mockBuf).expectErr("trailers over limit")
        check(err.kind() == ErrorKind.InvalidData)
    }
}
