// port-lint: tests proto/h1/encode.rs
package io.github.kotlinmania.ramahttpcore.proto.h1.encode

import io.github.kotlinmania.ramacore.bytes.BufMut
import io.github.kotlinmania.ramahttpcore.proto.io.Cursor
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
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public class EncodeInlineTests {
    @kotlin.test.Test
    public fun chunked() {
        val encoder = Encoder.chunked()
        val dst = Vec.new()
        val msg1 = "foo bar".encodeToByteArray().asRef()
        val buf1 = encoder.encode(msg1)
        dst.put(buf1)
        check(dst == "7\r\nfoo bar\r\n".encodeToByteArray())
        val msg2 = "baz quux herp".encodeToByteArray().asRef()
        val buf2 = encoder.encode(msg2)
        dst.put(buf2)
        check(dst == "7\r\nfoo bar\r\nD\r\nbaz quux herp\r\n".encodeToByteArray())
        val end = (encoder.end<Cursor<Vec<UByte, Global>>>().unwrap())!!
        dst.put(end)
        check(dst == "7\r\nfoo bar\r\nD\r\nbaz quux herp\r\n0\r\n\r\n".encodeToByteArray().asRef())
    }

    @kotlin.test.Test
    public fun length() {
        val maxLen = 8
        val encoder = Encoder.length(maxLen)
        val dst = Vec.new()
        val msg1 = "foo bar".encodeToByteArray().asRef()
        val buf1 = encoder.encode(msg1)
        dst.put(buf1)
        check(dst == "foo bar".encodeToByteArray())
        check(!encoder.isEof())
        encoder.end<Unit>().unwrapErr()
        val msg2 = "baz".encodeToByteArray().asRef()
        val buf2 = encoder.encode(msg2)
        dst.put(buf2)
        check(dst.len() == maxLen)
        check(dst == "foo barb".encodeToByteArray())
        check(encoder.isEof())
        check(encoder.end<Unit>().unwrap() == null)
    }

    @kotlin.test.Test
    public fun eof() {
        val encoder = Encoder.closeDelimited()
        val dst = Vec.new()
        val msg1 = "foo bar".encodeToByteArray().asRef()
        val buf1 = encoder.encode(msg1)
        dst.put(buf1)
        check(dst == "foo bar".encodeToByteArray())
        check(!encoder.isEof())
        encoder.end<Unit>().unwrap()
        val msg2 = "baz".encodeToByteArray().asRef()
        val buf2 = encoder.encode(msg2)
        dst.put(buf2)
        check(dst == "foo barbaz".encodeToByteArray())
        check(!encoder.isEof())
        encoder.end<Unit>().unwrap()
    }

    @kotlin.test.Test
    public fun chunkedWithValidTrailers() {
        val encoder = Encoder.chunked()
        val trailers = Vec.from(listOf(HeaderValue.fromStatic("chunky-trailer")))
        val encoder1 = encoder.intoChunkedWithTrailingFields(trailers)
        val headers = HeaderMap.fromIter(listOf(Pair(HeaderName.fromStatic("chunky-trailer"), HeaderValue.fromStatic("header data")), Pair(HeaderName.fromStatic("should-not-be-included"), HeaderValue.fromStatic("oops"))))
        val buf1 = encoder1.encodeTrailers<List<UByte>>(headers, false)!!
        val dst = Vec.new()
        dst.put(buf1)
        check(dst == "0\r\nchunky-trailer: header data\r\n\r\n".encodeToByteArray())
    }

    @kotlin.test.Test
    public fun chunkedWithMultipleTrailerHeaders() {
        val encoder = Encoder.chunked()
        val trailers = Vec.from(listOf(HeaderValue.fromStatic("chunky-trailer"), HeaderValue.fromStatic("chunky-trailer-2")))
        val encoder1 = encoder.intoChunkedWithTrailingFields(trailers)
        val headers = HeaderMap.fromIter(listOf(Pair(HeaderName.fromStatic("chunky-trailer"), HeaderValue.fromStatic("header data")), Pair(HeaderName.fromStatic("chunky-trailer-2"), HeaderValue.fromStatic("more header data"))))
        val buf1 = encoder1.encodeTrailers<List<UByte>>(headers, false)!!
        val dst = Vec.new()
        dst.put(buf1)
        check(dst == "0\r\nchunky-trailer: header data\r\nchunky-trailer-2: more header data\r\n\r\n".encodeToByteArray())
    }

    @kotlin.test.Test
    public fun chunkedWithNoTrailerHeader() {
        val encoder = Encoder.chunked()
        val headers = HeaderMap.fromIter(listOf(Pair(HeaderName.fromStatic("chunky-trailer"), HeaderValue.fromStatic("header data"))))
        check(encoder.encodeTrailers<List<UByte>>(headers.clone(), false) == null)
        val trailers = Vec.new()
        val encoder1 = encoder.intoChunkedWithTrailingFields(trailers)
        check(encoder1.encodeTrailers<List<UByte>>(headers, false) == null)
    }

    @kotlin.test.Test
    public fun chunkedWithInvalidTrailers() {
        val encoder = Encoder.chunked()
        val trailers =
            Vec.from((listOf(AUTHORIZATION, CACHE_CONTROL, CONTENT_ENCODING, ContentLength, CONTENT_RANGE, CONTENT_TYPE, HOST, MAX_FORWARDS, SET_COOKIE, TRAILER, TRANSFER_ENCODING, TE)
                .iter()
                .map({ s -> s.toString() })).toList())
                .join(",")
        val trailers1 = Vec.from(listOf(HeaderValue.fromStr(trailers).unwrap()))
        val encoder1 = encoder.intoChunkedWithTrailingFields(trailers1)
        val headers = HeaderMap.new()
        headers.insert(AUTHORIZATION, HeaderValue.fromStatic("header data"))
        headers.insert(CACHE_CONTROL, HeaderValue.fromStatic("header data"))
        headers.insert(CONTENT_ENCODING, HeaderValue.fromStatic("header data"))
        headers.insert(ContentLength, HeaderValue.fromStatic("header data"))
        headers.insert(CONTENT_RANGE, HeaderValue.fromStatic("header data"))
        headers.insert(CONTENT_TYPE, HeaderValue.fromStatic("header data"))
        headers.insert(HOST, HeaderValue.fromStatic("header data"))
        headers.insert(MAX_FORWARDS, HeaderValue.fromStatic("header data"))
        headers.insert(SET_COOKIE, HeaderValue.fromStatic("header data"))
        headers.insert(TRAILER, HeaderValue.fromStatic("header data"))
        headers.insert(TRANSFER_ENCODING, HeaderValue.fromStatic("header data"))
        headers.insert(TE, HeaderValue.fromStatic("header data"))
        check(encoder1.encodeTrailers<List<UByte>>(headers, true) == null)
    }

    @kotlin.test.Test
    public fun chunkedWithTitleCaseHeaders() {
        val encoder = Encoder.chunked()
        val trailers = Vec.from(listOf(HeaderValue.fromStatic("chunky-trailer")))
        val encoder1 = encoder.intoChunkedWithTrailingFields(trailers)
        val headers = HeaderMap.fromIter(listOf(Pair(HeaderName.fromStatic("chunky-trailer"), HeaderValue.fromStatic("header data"))))
        val buf1 = encoder1.encodeTrailers<List<UByte>>(headers, true)!!
        val dst = Vec.new()
        dst.put(buf1)
        check(dst == "0\r\nChunky-Trailer: header data\r\n\r\n".encodeToByteArray())
    }
}
