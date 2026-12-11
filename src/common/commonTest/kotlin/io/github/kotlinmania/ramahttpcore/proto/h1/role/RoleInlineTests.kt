// port-lint: tests proto/h1/role.rs
package io.github.kotlinmania.ramahttpcore.proto.h1.role

import io.github.kotlinmania.httparse.ParserConfig
import io.github.kotlinmania.ramacore.Extensions
import io.github.kotlinmania.ramacore.bytes.BytesMut
import io.github.kotlinmania.ramahttp.proto.HeaderByteLength
import io.github.kotlinmania.ramahttp.proto.RequestExtensions
import io.github.kotlinmania.ramahttpcore.body.length.DecodedLength
import io.github.kotlinmania.ramahttpcore.error.Parse
import io.github.kotlinmania.ramahttpcore.proto.BodyLength
import io.github.kotlinmania.ramahttpcore.proto.MessageHead
import io.github.kotlinmania.ramahttpcore.proto.RequestLine
import io.github.kotlinmania.ramahttpcore.proto.h1.Encode
import io.github.kotlinmania.ramahttpcore.proto.h1.EncodeHead
import io.github.kotlinmania.ramahttpcore.proto.h1.ParseContext
import io.github.kotlinmania.ramahttpcore.proto.h1.ParsedMessage
import io.github.kotlinmania.ramahttptypes.Method
import io.github.kotlinmania.ramahttptypes.StatusCode
import io.github.kotlinmania.ramahttptypes.Version
import io.github.kotlinmania.ramahttptypes.header.HeaderMap
import io.github.kotlinmania.ramahttptypes.header.HeaderName
import io.github.kotlinmania.ramahttptypes.header.HeaderValue
import io.github.kotlinmania.ramahttptypes.proto.h1.headers.original.OriginalHttp1Headers
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.string.fromUtf8String
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public val H09_RESPONSE: String = "Baguettes are super delicious, don't you agree?"

public val RESPONSE_WITH_WHITESPACE_BETWEEN_HEADER_NAME_AND_COLON: String = "HTTP/1.1 200 OK\r\nAccess-Control-Allow-Credentials : true\r\n\r\n"

public class RoleInlineTests {
    @kotlin.test.Test
    public fun testParseRequest() {
        val raw = BytesMut.from("GET /echo HTTP/1.1\r\nHost: ramaproxy.org\r\n\r\n")
        val method: Method? = null
        val msg = Server.parse(raw, ParseContext(reqMethod = method, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h09Responses = false, onInformational = null, extensions = Extensions.default())).unwrap().unwrap()
        check(raw.len() == 0)
        check(msg.head.subject.first == Method.GET)
        check(msg.head.subject.second == "/echo")
        check(msg.head.version == Version.HTTP_11)
        check(msg.head.headers.len() == 1)
        check(msg.head.headers["Host"] == "ramaproxy.org")
        check(method == Method.GET)
    }

    @kotlin.test.Test
    public fun testParseResponse() {
        val raw = BytesMut.from("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
        val ctx = ParseContext(reqMethod = Method.GET, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h09Responses = false, onInformational = null, extensions = Extensions.default())
        val msg = Client.parse(raw, ctx).unwrap().unwrap()
        check(raw.len() == 0)
        check(msg.head.subject == StatusCode.OK)
        check(msg.head.version == Version.HTTP_11)
        check(msg.head.headers.len() == 1)
        check(msg.head.headers["Content-Length"] == "0")
    }

    @kotlin.test.Test
    public fun testParseRequestErrors() {
        val raw = BytesMut.from("GET htt:p// HTTP/1.1\r\nHost: ramaproxy.org\r\n\r\n")
        val ctx = ParseContext(reqMethod = null, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h09Responses = false, onInformational = null, extensions = Extensions.default())
        Server.parse(raw, ctx).unwrapErr()
    }

    @kotlin.test.Test
    public fun testParseResponseH09Allowed() {
        val raw = BytesMut.from(H09_RESPONSE)
        val ctx = ParseContext(reqMethod = Method.GET, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h09Responses = true, onInformational = null, extensions = Extensions.default())
        val msg = Client.parse(raw, ctx).unwrap().unwrap()
        check(raw == H09_RESPONSE)
        check(msg.head.subject == StatusCode.OK)
        check(msg.head.version == Version.HTTP_09)
        check(msg.head.headers.len() == 0)
    }

    @kotlin.test.Test
    public fun testParseResponseH09Rejected() {
        val raw = BytesMut.from(H09_RESPONSE)
        val ctx = ParseContext(reqMethod = Method.GET, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h09Responses = false, onInformational = null, extensions = Extensions.default())
        Client.parse(raw, ctx).unwrapErr()
        check(raw == H09_RESPONSE)
    }

    @kotlin.test.Test
    public fun testParseAllowResponseWithSpacesBeforeColons() {
        val raw = BytesMut.from(RESPONSE_WITH_WHITESPACE_BETWEEN_HEADER_NAME_AND_COLON)
        var h1ParserConfig = ParserConfig.default()
        h1ParserConfig.allowSpacesAfterHeaderNameInResponses(true)
        val ctx = ParseContext(reqMethod = Method.GET, h1ParserConfig = h1ParserConfig, h1MaxHeaders = null, h09Responses = false, onInformational = null, extensions = Extensions.default())
        val msg = Client.parse(raw, ctx).unwrap().unwrap()
        check(raw.len() == 0)
        check(msg.head.subject == StatusCode.OK)
        check(msg.head.version == Version.HTTP_11)
        check(msg.head.headers.len() == 1)
        check(msg.head.headers["Access-Control-Allow-Credentials"] == "true")
    }

    @kotlin.test.Test
    public fun testParseRejectResponseWithSpacesBeforeColons() {
        val raw = BytesMut.from(RESPONSE_WITH_WHITESPACE_BETWEEN_HEADER_NAME_AND_COLON)
        val ctx = ParseContext(reqMethod = Method.GET, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h09Responses = false, onInformational = null, extensions = Extensions.default())
        Client.parse(raw, ctx).unwrapErr()
    }

    @kotlin.test.Test
    public fun testParsePreserveHeaderCaseInRequest() {
        val raw = BytesMut.from("GET / HTTP/1.1\r\nHost: ramaproxy.org\r\nX-PASTA: noodles\r\n\r\n")
        val ctx = ParseContext(reqMethod = null, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h09Responses = false, onInformational = null, extensions = Extensions.default())
        val parsedMessage = Server.parse(raw, ctx).unwrap().unwrap()
        var origHeaders =
            (parsedMessage.head.extensions
                .get<OriginalHttp1Headers>())!!
                .clone()
                .intoIter()
        check("Host" == origHeaders.next()!!)
        check("X-PASTA" == origHeaders.next()!!)
    }

    @kotlin.test.Test
    public fun testDecoderRequest() {
        fun parse(s: String): ParsedMessage<RequestLine> {
            val bytes = BytesMut.from(s)
            return Server.parse(bytes, ParseContext(reqMethod = null, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h09Responses = false, onInformational = null, extensions = Extensions.default())).expect("parse ok").expect("parse complete")
        }
        fun parseErr(s: String, comment: String): Parse<*> {
            val bytes = BytesMut.from(s)
            return Server.parse(bytes, ParseContext(reqMethod = null, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h09Responses = false, onInformational = null, extensions = Extensions.default())).expectErr(comment)
        }
        // no length or transfer-encoding means 0-length body
        check(parse("GET / HTTP/1.1\r\n\r\n").decode == DecodedLength.ZERO)
        check(parse("POST / HTTP/1.1\r\n\r\n").decode == DecodedLength.ZERO)
        // transfer-encoding: chunked
        check(parse("POST / HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n").decode == DecodedLength.CHUNKED)
        check(parse("POST / HTTP/1.1\r\ntransfer-encoding: gzip, chunked\r\n\r\n").decode == DecodedLength.CHUNKED)
        check(parse("POST / HTTP/1.1\r\ntransfer-encoding: gzip\r\ntransfer-encoding: chunked\r\n\r\n").decode == DecodedLength.CHUNKED)
        // content-length
        check(parse("POST / HTTP/1.1\r\ncontent-length: 10\r\n\r\n").decode == DecodedLength.new(10uL))
        // transfer-encoding and content-length = chunked
        check(parse("POST / HTTP/1.1\r\ncontent-length: 10\r\ntransfer-encoding: chunked\r\n\r\n").decode == DecodedLength.CHUNKED)
        check(parse("POST / HTTP/1.1\r\ntransfer-encoding: chunked\r\ncontent-length: 10\r\n\r\n").decode == DecodedLength.CHUNKED)
        check(parse("POST / HTTP/1.1\r\ntransfer-encoding: gzip\r\ncontent-length: 10\r\ntransfer-encoding: chunked\r\n\r\n").decode == DecodedLength.CHUNKED)
        // multiple content-lengths of same value are fine
        check(parse("POST / HTTP/1.1\r\ncontent-length: 10\r\ncontent-length: 10\r\n\r\n").decode == DecodedLength.new(10uL))
        // multiple content-lengths with different values is an error
        parseErr("POST / HTTP/1.1\r\ncontent-length: 10\r\ncontent-length: 11\r\n\r\n", "multiple content-lengths")
        // content-length with prefix is not allowed
        parseErr("POST / HTTP/1.1\r\ncontent-length: +10\r\n\r\n", "prefixed content-length")
        // transfer-encoding that isn't chunked is an error
        parseErr("POST / HTTP/1.1\r\ntransfer-encoding: gzip\r\n\r\n", "transfer-encoding but not chunked")
        parseErr("POST / HTTP/1.1\r\ntransfer-encoding: chunked, gzip\r\n\r\n", "transfer-encoding doesn't end in chunked")
        parseErr("POST / HTTP/1.1\r\ntransfer-encoding: chunked\r\ntransfer-encoding: afterlol\r\n\r\n", "transfer-encoding multiple lines doesn't end in chunked")
        // http/1.0
        check(parse("POST / HTTP/1.0\r\ncontent-length: 10\r\n\r\n").decode == DecodedLength.new(10uL))
        // 1.0 doesn't understand chunked, so its an error
        parseErr("POST / HTTP/1.0\r\ntransfer-encoding: chunked\r\n\r\n", "1.0 chunked")
    }

    @kotlin.test.Test
    public fun testDecoderResponseRequestExtensions() {
        val requestExts = Extensions.new()
        requestExts.insert(42uL)
        val bytes = BytesMut.from("HTTP/1.1 200 OK\r\n\r\n")
        val msg = Client.parse(bytes, ParseContext(reqMethod = Method.GET, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h09Responses = false, onInformational = null, extensions = requestExts)).expect("parse ok").expect("parse complete")
        check(42uL == ((msg.head.extensions
            .get<RequestExtensions>())!!
            .get<ULong>())!!)
    }

    @kotlin.test.Test
    public fun testDecoderResponse() {
        fun parse(s: String): ParsedMessage<StatusCode> {
            val msg = parseWithMethod(s, Method.GET)
            val size = msg.head.extensions.get<HeaderByteLength>()!!.first
            check(size == s.length)
            return msg
        }
        fun parseIgnores(s: String) {
            val bytes = BytesMut.from(s)
            check(Client.parse(bytes, ParseContext(reqMethod = Method.GET, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h09Responses = false, onInformational = null, extensions = Extensions.default())).expect("parse ok").isNone())
        }
        fun parseWithMethod(s: String, m: Method): ParsedMessage<StatusCode> {
            val bytes = BytesMut.from(s)
            return Client.parse(bytes, ParseContext(reqMethod = m, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h09Responses = false, onInformational = null, extensions = Extensions.default())).expect("parse ok").expect("parse complete")
        }
        fun parseErr(s: String): Parse<*> {
            val bytes = BytesMut.from(s)
            return Client.parse(bytes, ParseContext(reqMethod = Method.GET, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h09Responses = false, onInformational = null, extensions = Extensions.default())).expectErr("parse should err")
        }
        // no content-length or transfer-encoding means close-delimited
        check(parse("HTTP/1.1 200 OK\r\n\r\n").decode == DecodedLength.CLOSE_DELIMITED)
        // 204 and 304 never have a body
        check(parse("HTTP/1.1 204 No Content\r\n\r\n").decode == DecodedLength.ZERO)
        check(parse("HTTP/1.1 304 Not Modified\r\n\r\n").decode == DecodedLength.ZERO)
        // content-length
        check(parse("HTTP/1.1 200 OK\r\ncontent-length: 8\r\n\r\n").decode == DecodedLength.new(8uL))
        check(parse("HTTP/1.1 200 OK\r\ncontent-length: 8\r\ncontent-length: 8\r\n\r\n").decode == DecodedLength.new(8uL))
        parseErr("HTTP/1.1 200 OK\r\ncontent-length: 8\r\ncontent-length: 9\r\n\r\n")
        parseErr("HTTP/1.1 200 OK\r\ncontent-length: +8\r\n\r\n")
        // transfer-encoding: chunked
        check(parse("HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n").decode == DecodedLength.CHUNKED)
        // transfer-encoding not-chunked is close-delimited
        check(parse("HTTP/1.1 200 OK\r\ntransfer-encoding: yolo\r\n\r\n").decode == DecodedLength.CLOSE_DELIMITED)
        // transfer-encoding and content-length = chunked
        check(parse("HTTP/1.1 200 OK\r\ncontent-length: 10\r\ntransfer-encoding: chunked\r\n\r\n").decode == DecodedLength.CHUNKED)
        // HEAD can have content-length, but not body
        check(parseWithMethod("HTTP/1.1 200 OK\r\ncontent-length: 8\r\n\r\n", Method.HEAD).decode == DecodedLength.ZERO)
        // CONNECT with 200 never has body
        run {
            val msg = parseWithMethod("HTTP/1.1 200 OK\r\n\r\n", Method.CONNECT)
            check(msg.decode == DecodedLength.ZERO)
            check(!msg.keepAlive) { "should be upgrade" }
            check(msg.wantsUpgrade) { "should be upgrade" }
        }
        // CONNECT receiving non 200 can have a body
        check(parseWithMethod("HTTP/1.1 400 Bad Request\r\n\r\n", Method.CONNECT).decode == DecodedLength.CLOSE_DELIMITED)
        // 1xx status codes
        parseIgnores("HTTP/1.1 100 Continue\r\n\r\n")
        parseIgnores("HTTP/1.1 103 Early Hints\r\n\r\n")
        // 101 upgrade not supported yet
        run {
            val msg1 = parse("HTTP/1.1 101 Switching Protocols\r\n\r\n")
            check(msg1.decode == DecodedLength.ZERO)
            check(!msg1.keepAlive) { "should be last" }
            check(msg1.wantsUpgrade) { "should be upgrade" }
        }
        // http/1.0
        check(parse("HTTP/1.0 200 OK\r\n\r\n").decode == DecodedLength.CLOSE_DELIMITED)
        // 1.0 doesn't understand chunked
        parseErr("HTTP/1.0 200 OK\r\ntransfer-encoding: chunked\r\n\r\n")
        // keep-alive
        check(parse("HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n").keepAlive) { "HTTP/1.1 keep-alive is default" }
        check(!parse("HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: foo, close, bar\r\n\r\n").keepAlive) { "connection close is always close" }
        check(!parse("HTTP/1.0 200 OK\r\ncontent-length: 0\r\n\r\n").keepAlive) { "HTTP/1.0 close is default" }
        check(parse("HTTP/1.0 200 OK\r\ncontent-length: 0\r\nconnection: foo, keep-alive, bar\r\n\r\n").keepAlive) { "connection keep-alive is always keep-alive" }
    }

    @kotlin.test.Test
    public fun testClientObsFoldLine() {
        fun unfold(src: String): RustAllocString {
            val buf = Vec.from((src.encodeToByteArray().map { it.toUByte() }))
            val idx = HeaderIndices(name = Pair(0, 0), value = Pair(0, buf.len()))
            Client.obsFoldLine(buf, idx)
            return fromUtf8String(Vec.from(((buf).asSlice().subList(idx.value.first, idx.value.second)))).unwrap()
        }
        check(unfold("a normal line") == "a normal line")
        check(unfold("obs\r\n fold\r\n\t line") == "obs fold line")
    }

    @kotlin.test.Test
    public fun testClientRequestEncodeTitleCase() {
        var head = MessageHead.default()
        head.headers.insert("content-length", HeaderValue.fromStatic("10"))
        head.headers.insert("content-type", HeaderValue.fromStatic("application/json"))
        head.headers.insert("*-*", HeaderValue.fromStatic("o_o"))
        val vec = Vec.new<UByte>(PrimitiveLayouts.U8)
        Client.encode(Encode(head = EncodeHead(version = head.version, subject = head.subject, headers = head.headers, extensions = head.extensions), body = BodyLength.Known(10uL), keepAlive = true, reqMethod = null, titleCaseHeaders = true, dateHeader = true), vec).unwrap()
        check(vec == "GET / HTTP/1.1\r\nContent-Length: 10\r\nContent-Type: application/json\r\n*-*: o_o\r\n\r\n".encodeToByteArray().toVec())
    }

    @kotlin.test.Test
    public fun testClientRequestEncodeOrigCase() {
        var head = MessageHead.default()
        head.headers.insert("content-length", HeaderValue.fromStatic("10"))
        head.headers.insert("content-type", HeaderValue.fromStatic("application/json"))
        val origHeaders = OriginalHttp1Headers.default()
        origHeaders.push("CONTENT-LENGTH".parse().unwrap())
        head.extensions.insert(origHeaders)
        val vec = Vec.new<UByte>(PrimitiveLayouts.U8)
        Client.encode(Encode(head = EncodeHead(version = head.version, subject = head.subject, headers = head.headers, extensions = head.extensions), body = BodyLength.Known(10uL), keepAlive = true, reqMethod = null, titleCaseHeaders = false, dateHeader = true), vec).unwrap()
        check(vec == "GET / HTTP/1.1\r\nCONTENT-LENGTH: 10\r\ncontent-type: application/json\r\n\r\n".encodeToByteArray().asRef())
    }

    @kotlin.test.Test
    public fun testClientRequestEncodeOrigAndTitleCase() {
        var head = MessageHead.default()
        head.headers.insert("content-length", HeaderValue.fromStatic("10"))
        head.headers.insert("content-type", HeaderValue.fromStatic("application/json"))
        val origHeaders = OriginalHttp1Headers.default()
        origHeaders.push("CONTENT-LENGTH".parse().unwrap())
        head.extensions.insert(origHeaders)
        val vec = Vec.new<UByte>(PrimitiveLayouts.U8)
        Client.encode(Encode(head = EncodeHead(version = head.version, subject = head.subject, headers = head.headers, extensions = head.extensions), body = BodyLength.Known(10uL), keepAlive = true, reqMethod = null, titleCaseHeaders = true, dateHeader = true), vec).unwrap()
        check(vec == "GET / HTTP/1.1\r\nCONTENT-LENGTH: 10\r\nContent-Type: application/json\r\n\r\n".encodeToByteArray().asRef())
    }

    @kotlin.test.Test
    public fun testServerEncodeConnectMethod() {
        var head = MessageHead.default()
        val vec = Vec.new<UByte>(PrimitiveLayouts.U8)
        val encoder = Server.encode(Encode(head = EncodeHead(version = head.version, subject = head.subject, headers = head.headers, extensions = head.extensions), body = null, keepAlive = true, reqMethod = Method.CONNECT, titleCaseHeaders = false, dateHeader = true), vec).unwrap()
        check(encoder.isLast())
    }

    @kotlin.test.Test
    public fun testServerResponseEncodeTitleCase() {
        var head = MessageHead.default()
        head.headers.insert("content-length", HeaderValue.fromStatic("10"))
        head.headers.insert("content-type", HeaderValue.fromStatic("application/json"))
        head.headers.insert("weird--header", HeaderValue.fromStatic(""))
        val vec = Vec.new<UByte>(PrimitiveLayouts.U8)
        Server.encode(Encode(head = EncodeHead(version = head.version, subject = head.subject, headers = head.headers, extensions = head.extensions), body = BodyLength.Known(10uL), keepAlive = true, reqMethod = null, titleCaseHeaders = true, dateHeader = true), vec).unwrap()
        val expectedResponse = "HTTP/1.1 200 OK\r\nContent-Length: 10\r\nContent-Type: application/json\r\nWeird--Header: \r\n".encodeToByteArray()
        check(((vec).asSlice().subList(0, expectedResponse.size)) == expectedResponse)
    }

    @kotlin.test.Test
    public fun testServerResponseEncodeOrigCase() {
        var head = MessageHead.default()
        head.headers.insert("content-length", HeaderValue.fromStatic("10"))
        head.headers.insert("content-type", HeaderValue.fromStatic("application/json"))
        val origHeaders = OriginalHttp1Headers.default()
        origHeaders.push("CONTENT-LENGTH".parse().unwrap())
        head.extensions.insert(origHeaders)
        val vec = Vec.new<UByte>(PrimitiveLayouts.U8)
        Server.encode(Encode(head = EncodeHead(version = head.version, subject = head.subject, headers = head.headers, extensions = head.extensions), body = BodyLength.Known(10uL), keepAlive = true, reqMethod = null, titleCaseHeaders = false, dateHeader = true), vec).unwrap()
        val expectedResponse = "HTTP/1.1 200 OK\r\nCONTENT-LENGTH: 10\r\ncontent-type: application/json\r\ndate: ".encodeToByteArray()
        check(((vec).asSlice().subList(0, expectedResponse.size)) == expectedResponse)
    }

    @kotlin.test.Test
    public fun testServerResponseEncodeOrigAndTitleCase() {
        var head = MessageHead.default()
        head.headers.insert("content-length", HeaderValue.fromStatic("10"))
        head.headers.insert("content-type", HeaderValue.fromStatic("application/json"))
        val origHeaders = OriginalHttp1Headers.default()
        origHeaders.push("CONTENT-LENGTH".parse().unwrap())
        head.extensions.insert(origHeaders)
        val vec = Vec.new<UByte>(PrimitiveLayouts.U8)
        Server.encode(Encode(head = EncodeHead(version = head.version, subject = head.subject, headers = head.headers, extensions = head.extensions), body = BodyLength.Known(10uL), keepAlive = true, reqMethod = null, titleCaseHeaders = true, dateHeader = true), vec).unwrap()
        // this will also test that the date does exist
        val expectedResponse = "HTTP/1.1 200 OK\r\nCONTENT-LENGTH: 10\r\nContent-Type: application/json\r\nDate: ".encodeToByteArray()
        check(((vec).asSlice().subList(0, expectedResponse.size)) == expectedResponse)
    }

    @kotlin.test.Test
    public fun testDisabledDateHeader() {
        var head = MessageHead.default()
        head.headers.insert("content-length", HeaderValue.fromStatic("10"))
        head.headers.insert("content-type", HeaderValue.fromStatic("application/json"))
        val origHeaders = OriginalHttp1Headers.default()
        origHeaders.push("CONTENT-LENGTH".parse().unwrap())
        head.extensions.insert(origHeaders)
        val vec = Vec.new<UByte>(PrimitiveLayouts.U8)
        Server.encode(Encode(head = EncodeHead(version = head.version, subject = head.subject, headers = head.headers, extensions = head.extensions), body = BodyLength.Known(10uL), keepAlive = true, reqMethod = null, titleCaseHeaders = true, dateHeader = false), vec).unwrap()
        val expectedResponse = "HTTP/1.1 200 OK\r\nCONTENT-LENGTH: 10\r\nContent-Type: application/json\r\n\r\n".encodeToByteArray()
        check(vec == expectedResponse)
    }

    @kotlin.test.Test
    public fun parseHeaderHtabs() {
        val bytes = BytesMut.from("HTTP/1.1 200 OK\r\nserver: hello\tworld\r\n\r\n")
        val parsed = Client.parse(bytes, ParseContext(reqMethod = Method.GET, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h09Responses = false, onInformational = null, extensions = Extensions.default())).expect("parse ok").expect("parse complete")
        check(parsed.head.headers["server"] == "hello\tworld")
    }

    @kotlin.test.Test
    public fun parseTooLargeHeaders() {
        fun genReqWithHeaders(num: Int): RustAllocString {
            val req = RustAllocString.from("GET / HTTP/1.1\r\n")
            for (i in 0 until num) {
                req.pushStr((RustAllocString.from("key$i: val$i\r\n")).asStr())
            }
            req.pushStr("\r\n")
            return req
        }
        fun genRespWithHeaders(num: Int): RustAllocString {
            val req = RustAllocString.from("HTTP/1.1 200 OK\r\n")
            for (i in 0 until num) {
                req.pushStr((RustAllocString.from("key$i: val$i\r\n")).asStr())
            }
            req.pushStr("\r\n")
            return req
        }
        fun parse(maxHeaders: Int?, genSize: Int, shouldSuccess: Boolean) {
            run {
                // server side
                val bytes = BytesMut.from(genReqWithHeaders(genSize).asStr())
                val result = Server.parse(bytes, ParseContext(reqMethod = null, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = maxHeaders, h09Responses = false, onInformational = null, extensions = Extensions.default()))
                if (shouldSuccess) {
                    result.expect("parse ok").expect("parse complete")
                } else {
                    result.expectErr("parse should err")
                }
            }
            run {
                // client side
                val bytes1 = BytesMut.from(genRespWithHeaders(genSize).asStr())
                val result1 = Client.parse(bytes1, ParseContext(reqMethod = null, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = maxHeaders, h09Responses = false, onInformational = null, extensions = Extensions.default()))
                if (shouldSuccess) {
                    result1.expect("parse ok").expect("parse complete")
                } else {
                    result1.expectErr("parse should err")
                }
            }
        }
        // check generator
        check(genReqWithHeaders(0) == RustAllocString.from("GET / HTTP/1.1\r\n\r\n"))
        check(genReqWithHeaders(1) == RustAllocString.from("GET / HTTP/1.1\r\nkey0: val0\r\n\r\n"))
        check(genReqWithHeaders(2) == RustAllocString.from("GET / HTTP/1.1\r\nkey0: val0\r\nkey1: val1\r\n\r\n"))
        check(genReqWithHeaders(3) == RustAllocString.from("GET / HTTP/1.1\r\nkey0: val0\r\nkey1: val1\r\nkey2: val2\r\n\r\n"))
        // default maxHeaders is 100, so
        //
        // - less than or equal to 100, accepted
        //
        parse(null, 0, true)
        parse(null, 1, true)
        parse(null, 50, true)
        parse(null, 99, true)
        parse(null, 100, true)
        //
        // - more than 100, rejected
        //
        parse(null, 101, false)
        parse(null, 102, false)
        parse(null, 200, false)
        // maxHeaders is 0, parser will reject any headers
        //
        // - without header, accepted
        //
        parse(0, 0, true)
        //
        // - with header(s), rejected
        //
        parse(0, 1, false)
        parse(0, 100, false)
        // maxHeaders is 200
        //
        // - less than or equal to 200, accepted
        //
        parse(200, 0, true)
        parse(200, 1, true)
        parse(200, 100, true)
        parse(200, 200, true)
        //
        // - more than 200, rejected
        //
        parse(200, 201, false)
        parse(200, 210, false)
    }

    @kotlin.test.Test
    public fun testIsCompleteFast() {
        val s = "GET / HTTP/1.1\r\na: b\r\n\r\n".encodeToByteArray()
        for (n in 0 until s.size) {
            check(isCompleteFast(s, n)) { "$s; $n" }
        }
        val s1 = "GET / HTTP/1.1\na: b\n\n".encodeToByteArray()
        for (n1 in 0 until s1.size) {
            check(isCompleteFast(s1, n1))
        }
        // Not
        val s2 = "GET / HTTP/1.1\r\na: b\r\n\r".encodeToByteArray()
        for (n2 in 0 until s2.size) {
            check(!isCompleteFast(s2, n2))
        }
        val s3 = "GET / HTTP/1.1\na: b\n".encodeToByteArray()
        for (n3 in 0 until s3.size) {
            check(!isCompleteFast(s3, n3))
        }
    }

    @kotlin.test.Test
    public fun testWriteHeadersOrigCaseEmptyValue() {
        val headers = HeaderMap.new()
        val name = HeaderName.fromStatic("x-empty")
        headers.insert(name, "".parse().expect("parse empty"))
        val origCases = OriginalHttp1Headers.default()
        origCases.push("X-EmptY".parse().unwrap())
        val ext = Extensions.new()
        ext.insert(origCases)
        val dst = Vec.new<UByte>(PrimitiveLayouts.U8)
        val headers1 = writeH1Headers(headers, false, ext, dst)
        check(headers1.get("x-empty")!!.isEmpty())
        check(dst == "X-EmptY:\r\n".encodeToByteArray())
    }

    @kotlin.test.Test
    public fun testWriteHeadersOrigCaseMultipleEntries() {
        val headers = HeaderMap.new()
        val name = HeaderName.fromStatic("x-empty")
        headers.insert(name, "a".parse().unwrap())
        headers.append(name, "b".parse().unwrap())
        val origCases = OriginalHttp1Headers.default()
        origCases.push("X-Empty".parse().unwrap())
        origCases.push("X-EMPTY".parse().unwrap())
        val ext = Extensions.new()
        ext.insert(origCases)
        val dst = Vec.new<UByte>(PrimitiveLayouts.U8)
        val headers1 = writeH1Headers(headers, false, ext, dst)
        check("a" == (headers1
            .get("x-empty"))!!
            .toStr()
            .unwrap())
        val values = headers1.headers().getAll("x-empty").iter()
        check("a" == (values
            .next())!!
            .toStr()
            .unwrap())
        check("b" == (values
            .next())!!
            .toStr()
            .unwrap())
        check(values.next() == null)
        check(dst == "X-Empty: a\r\nX-EMPTY: b\r\n".encodeToByteArray())
    }
}
