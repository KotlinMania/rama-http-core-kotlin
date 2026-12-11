// port-lint: source proto/h1/role.rs
package io.github.kotlinmania.ramahttpcore.proto.h1.role

import io.github.kotlinmania.httparse.Header
import io.github.kotlinmania.httparse.Request
import io.github.kotlinmania.httparse.Response
import io.github.kotlinmania.httparse.Status
import io.github.kotlinmania.itoa.Buffer
import io.github.kotlinmania.ramacore.Extensions
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.bytes.BytesMut
import io.github.kotlinmania.ramacore.telemetry.traceSpan
import io.github.kotlinmania.ramahttp.proto.HeaderByteLength
import io.github.kotlinmania.ramahttp.proto.RequestExtensions
import io.github.kotlinmania.ramahttp.proto.RequestHeaders
import io.github.kotlinmania.ramahttpcore.body.length.DecodedLength
import io.github.kotlinmania.ramahttpcore.common.date.DATE_VALUE_LENGTH
import io.github.kotlinmania.ramahttpcore.common.date.update
import io.github.kotlinmania.ramahttpcore.error.Error
import io.github.kotlinmania.ramahttpcore.error.Kind
import io.github.kotlinmania.ramahttpcore.error.Parse
import io.github.kotlinmania.ramahttpcore.ext.h1reasonphrase.ReasonPhrase
import io.github.kotlinmania.ramahttpcore.headers.addChunked
import io.github.kotlinmania.ramahttpcore.headers.connectionClose
import io.github.kotlinmania.ramahttpcore.headers.connectionKeepAlive
import io.github.kotlinmania.ramahttpcore.headers.contentLengthParse
import io.github.kotlinmania.ramahttpcore.headers.contentLengthParseAll
import io.github.kotlinmania.ramahttpcore.headers.contentLengthParseAllValues
import io.github.kotlinmania.ramahttpcore.headers.isChunked
import io.github.kotlinmania.ramahttpcore.headers.transferEncodingIsChunked
import io.github.kotlinmania.ramahttpcore.proto.BodyLength
import io.github.kotlinmania.ramahttpcore.proto.MessageHead
import io.github.kotlinmania.ramahttpcore.proto.RequestLine
import io.github.kotlinmania.ramahttpcore.proto.h1.Encode
import io.github.kotlinmania.ramahttpcore.proto.h1.EncodeHead
import io.github.kotlinmania.ramahttpcore.proto.h1.Http1Transaction
import io.github.kotlinmania.ramahttpcore.proto.h1.ParseContext
import io.github.kotlinmania.ramahttpcore.proto.h1.ParseResult
import io.github.kotlinmania.ramahttpcore.proto.h1.ParsedMessage
import io.github.kotlinmania.ramahttpcore.proto.h1.encode.Encoder
import io.github.kotlinmania.ramahttpcore.proto.intoResponse
import io.github.kotlinmania.ramahttptypes.Method
import io.github.kotlinmania.ramahttptypes.StatusCode
import io.github.kotlinmania.ramahttptypes.Uri
import io.github.kotlinmania.ramahttptypes.Version
import io.github.kotlinmania.ramahttptypes.header
import io.github.kotlinmania.ramahttptypes.header.Connection
import io.github.kotlinmania.ramahttptypes.header.ContentLength
import io.github.kotlinmania.ramahttptypes.header.DATE
import io.github.kotlinmania.ramahttptypes.header.EXPECT
import io.github.kotlinmania.ramahttptypes.header.Entry
import io.github.kotlinmania.ramahttptypes.header.HeaderMap
import io.github.kotlinmania.ramahttptypes.header.HeaderValue
import io.github.kotlinmania.ramahttptypes.header.TRAILER
import io.github.kotlinmania.ramahttptypes.header.TRANSFER_ENCODING
import io.github.kotlinmania.ramahttptypes.header.UPGRADE
import io.github.kotlinmania.ramahttptypes.proto.h1.Http1HeaderMap
import io.github.kotlinmania.ramahttptypes.proto.h1.Http1HeaderName
import io.github.kotlinmania.ramautils.collections.smallvec.SmallVec
import io.github.kotlinmania.ramautils.collections.smallvec.smallvec
import io.github.kotlinmania.ramautils.collections.smallvec.smallvecInline
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.char.methods.eqIgnoreAsciiCase
import io.github.kotlinmania.rustlang.core.char.methods.isAsciiWhitespace
import io.github.kotlinmania.rustlang.core.char.methods.makeAsciiUppercase
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.Arguments
import io.github.kotlinmania.rustlang.core.fmt.write
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.mem.asPtr
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.mem.maybeuninit.MaybeUninit
import io.github.kotlinmania.rustlang.core.mem.maybeuninit.assumeInitMut
import io.github.kotlinmania.rustlang.core.mem.maybeuninit.assumeInitRef
import io.github.kotlinmania.rustlang.core.mem.take
import io.github.kotlinmania.rustlang.core.num.saturatingSub
import io.github.kotlinmania.rustlang.core.ops.range.Range
import io.github.kotlinmania.rustlang.core.ptr.constptr.asRef
import io.github.kotlinmania.rustlang.core.ptr.constptr.len
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.core.slice.chunks
import io.github.kotlinmania.rustlang.core.slice.copyFromSlice
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public val DEFAULT_MAX_HEADERS: Int = 100

public val AVERAGE_HEADER_SIZE: Int = 30

// totally scientific
public val MAX_URI_LEN: Int = (UShort.MAX_VALUE - 1u.toUShort()).toInt()

public fun <Incoming, Outgoing, T> parseHeaders(bytes: BytesMut, prevLen: Int?, ctx: ParseContext, parseTFn: (ParseStream) -> Result<T>): ParseResult<Incoming> where T : Http1Transaction<Incoming, Outgoing> {
    // If the buffer is empty, don't bother entering the span, it's just noise.
    if (bytes.isEmpty()) {
        return Result.Ok(null)
    }
    traceSpan("parse_headers")
    run {
        val matchVal = prevLen
        if (matchVal != null) {
            val prevLen1 = matchVal
            if (!isCompleteFast(bytes, prevLen1)) {
                return Result.Ok(null)
            } else {}
        } else {}
    }
    return parseTFn(bytes, ctx)
}

/**
 * A fast scan for the end of a message.
 * Used when there was a partial read, to skip full parsing on a
 * a slow connection.
 */
internal fun isCompleteFast(bytes: List<UByte>, prevLen: Int): Boolean {
    val start = prevLen.saturatingSub(3)
    val bytes1 = ((bytes).subList(start, (bytes).size))
    for ((i, b) in ArrayDeque(bytes1).mapIndexed { index, item -> Pair(index, item) }) {
        if (b == 13u.toUByte()) {
            if (((bytes1).subList(i + 1, (bytes1).size)).chunks(3).next().contentEquals("\n\r\n".encodeToByteArray())) {
                return true
            }
        } else if (b == 10u.toUByte() && bytes1.getOrNull(i + 1) == 10u.toUByte()) {
            return true
        }
    }
    return false
}

public fun <Incoming, Outgoing, T> encodeHeaders(enc: Encode<Outgoing>, dst: Vec<UByte, Global>, encodeTFn: (Encode<Outgoing>, Vec<UByte, Global>) -> io.github.kotlinmania.ramahttpcore.error.Result<Encoder>): io.github.kotlinmania.ramahttpcore.error.Result<Encoder> where T : Http1Transaction<Incoming, Outgoing> {
    traceSpan("encode_headers")
    return encodeTFn(enc, dst)
}

// There are 2 main roles, Client and Server.
public object Client : Http1Transaction<StatusCode, RequestLine> {
    public override val LOG: String = "{role=client}"

    public override fun parse(bytes: BytesMut, ctx: ParseContext): ParseResult<StatusCode> {
        check(!bytes.isEmpty()) { "parse called with empty buf" }
        // Loop to skip information status code headers (100 Continue, etc).
        while (true) {
            var headersIndices: SmallVec<MutableList<MaybeUninit<HeaderIndices>>> =
                when (val matchVal = ctx.h1MaxHeaders) {
                    null -> smallvecInline(MaybeUninit.uninit(NativeHandleTypeLayout<SmallVec<MutableList<MaybeUninit<HeaderIndices>>>>()), DEFAULT_MAX_HEADERS)
                    else -> {
                        val cap = matchVal
                        smallvec(MaybeUninit.uninit(NativeHandleTypeLayout<SmallVec<MutableList<MaybeUninit<HeaderIndices>>>>()), cap)
                    }
                }
            val (len1, status1, reason2, version1, headersLen1) = run {
                var headers: SmallVec<MutableList<MaybeUninit<Header>>> =
                    when (val matchVal1 = ctx.h1MaxHeaders) {
                        null -> smallvecInline(MaybeUninit.uninit(NativeHandleTypeLayout<SmallVec<MutableList<MaybeUninit<Header>>>>()), DEFAULT_MAX_HEADERS)
                        else -> {
                            val cap1 = matchVal1
                            smallvec(MaybeUninit.uninit(NativeHandleTypeLayout<SmallVec<MutableList<MaybeUninit<Header>>>>()), cap1)
                        }
                    }
                trace("Response.parse: bytes len = {}", bytes.len())
                val res = Response.new(mutableListOf())
                val bytes1 = bytes.asRef()
                run {
                    val matchVal2 = ctx.h1ParserConfig.parseResponseWithUninitHeaders(res, bytes1, headers)
                    when {
                        matchVal2 is Result.Ok && matchVal2.okValue() is Status.Complete -> {
                            val okValueVal = matchVal2.okValue()
                            check(okValueVal is Status.Complete)
                            val (len) = okValueVal
                            trace("Response.parse Complete({})", len)
                            val status = when (val tryResult = StatusCode.fromU16(res.code.unwrapOr(UShort.MAX_VALUE))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                            val reason1 = run {
                                val matchVal3 = res.reason
                                if (matchVal3 != null) {
                                    val reason = matchVal3
                                    if (reason != status.canonicalReason()) {
                                        Bytes.copyFromSlice(reason.encodeToByteArray().map { it.toUByte() })
                                    } else {
                                        null
                                    }
                                } else {
                                    null
                                }
                            }
                            val version =
                                if (res.version == 1) {
                                    Version.HTTP_11
                                } else {
                                    Version.HTTP_10
                                }
                            when (val tryResult = recordHeaderIndices(bytes1, res.headers, headersIndices)) {
                                is Result.Ok<*, *> -> tryResult.okValue()
                                is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                            }
                            val headersLen = res.headers.len()
                            listOf(len, status, reason1, version, headersLen)
                        }
                        matchVal2 is Result.Ok && matchVal2.okValue() is Status.Partial -> {
                            return Result.Ok(null)
                        }
                        matchVal2 is Result.Err && matchVal2.errValue() == io.github.kotlinmania.httparse.Error.Version && ctx.h09Responses -> {
                            trace("Response.parse accepted HTTP/0.9 response")
                            listOf(0, StatusCode.OK, null, Version.HTTP_09, 0)
                        }
                        matchVal2 is Result.Err -> {
                            val e = matchVal2.errValue()
                            return Result.Err(e.into())
                        }
                        else -> error("unreachable")
                    }
                }
            }
            val slice = bytes.splitTo(len1)
            if (ctx.h1ParserConfig.obsoleteMultilineHeadersInResponsesAreAllowed()) {
                for (header in headersIndices[0 until headersLen1]) {
                    // SAFETY: array is valid up to `headersLen`
                    val header1 = header.assumeInitMut()
                    Client.obsFoldLine(slice, header1)
                }
            }
            val slice1 = slice.freeze()
            var keepAlive = version1 == Version.HTTP_11
            val headers1 = Http1HeaderMap.withCapacity(headersLen1)
            for (header2 in headersIndices[0 until headersLen1]) {
                // SAFETY: array is valid up to `headersLen`
                val header3 = header2.assumeInitRef()
                val name =
                    when (val tryResult = Http1HeaderName.tryCopyFromSlice(slice1[header3.name.first until header3.name.second]).inspectErr({ err ->
                        debug("invalid http1 header: {err:?}")
                    }).mapErr({ Parse.Internal })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                val value = HeaderValue.fromMaybeSharedUnchecked(slice1.slice(header3.value.first until header3.value.second))
                if (Connection == name.headerName()) {
                    // keepAlive was previously set to default for Version
                    if (keepAlive) {
                        // HTTP/1.1
                        keepAlive = !connectionClose(value)
                    } else {
                        // HTTP/1.0
                        keepAlive = connectionKeepAlive(value)
                    }
                }
                headers1.append(name, value)
            }
            // Note we can do this without cloning in a lot of cases, but we need
            // to be careful with things like http 100
            var extensions =
                (ctx.extensions ?: run {
                    warn("extensions should always be set in ParseContext but it was missing; falling back to default; report bug in rama")
                    Default.default()
                })
            // Note remove but maybe needed for backwards comp for now...
            val reqExt = RequestExtensions.from(extensions.clone())
            extensions.insert(reqExt)
            val headers2 = headers1.consume(extensions)
            if (reason2 != null) {
                val reason3 = reason2
                // Safety: httparse ensures that only valid reason phrase bytes are present in this
                // field.
                val reason4 = ReasonPhrase.fromBytesUnchecked(reason3)
                extensions.insert(reason4)
            }
            extensions.insert(HeaderByteLength(len1))
            val head = MessageHead(version = version1, subject = status1, headers = headers2, extensions = extensions)
            when (val matchVal4 = when (val tryResult = Client.decoder(head, ctx.reqMethod)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
                null -> {}
                else -> {
                    val decode = matchVal4.first
                    val isUpgrade = matchVal4.second
                    return Result.Ok(ParsedMessage(head = head, decode = decode, expectContinue = false, keepAlive = keepAlive && !isUpgrade, wantsUpgrade = isUpgrade))
                }
            }
            if (head.subject.isInformational()) {
                run {
                    val matchVal5 = ctx.onInformational
                    if (matchVal5 != null) {
                        val callback = matchVal5
                        callback.call(head.intoResponse(Unit))
                    } else {}
                }
            } else {}
            // Parsing a 1xx response could have consumed the buffer, check if
            // it is empty now...
            if (bytes.isEmpty()) {
                return Result.Ok(null)
            }
        }
    }

    public override fun encode(enc: Encode<RequestLine>, dst: Vec<UByte, Global>): io.github.kotlinmania.ramahttpcore.error.Result<Encoder> {
        trace("encode method={:?}, body={:?}", enc.head.subject.field0, enc.body)
        enc.reqMethod = enc.head.subject.field0.clone()
        val body = Client.setLength(enc.head, enc.body)
        val initCap = 30 + enc.head.headers.len() * AVERAGE_HEADER_SIZE
        dst.reserve(initCap)
        extend(dst, enc.head.subject.field0.asStr().encodeToByteArray().map { it.toUByte() })
        extend(dst, " ".encodeToByteArray().map { it.toUByte() })
        // Note: add API to http.Uri to encode without std.fmt
        FastWrite(dst).append("${enc.head.subject.field1} ")
        when (val matchVal = enc.head.version) {
            Version.HTTP_10 -> extend(dst, "HTTP/1.0".encodeToByteArray().map { it.toUByte() })
            Version.HTTP_11 -> extend(dst, "HTTP/1.1".encodeToByteArray().map { it.toUByte() })
            Version.HTTP_2 -> {
                debug("request with HTTP2 version coerced to HTTP/1.1")
                extend(dst, "HTTP/1.1".encodeToByteArray().map { it.toUByte() })
            }
            else -> {
                val other = matchVal
                error("unexpected request version: $other")
            }
        }
        extend(dst, "\r\n".encodeToByteArray().map { it.toUByte() })
        val origHeaders = writeH1Headers(enc.head.headers, enc.titleCaseHeaders, enc.head.extensions, dst)
        enc.head.extensions.insert(RequestHeaders.from(origHeaders))
        extend(dst, "\r\n".encodeToByteArray().map { it.toUByte() })
        return Result.Ok<Encoder, Error>(body)
    }

    public override fun onError(err: Error): MessageHead<RequestLine>? {
        // we can't tell the server about any errors it creates
        return null
    }

    public override fun isClient(): Boolean = true

    /**
     * Returns Some(length, wantsUpgrade) if successful.
     *
     * Returns None if this message head should be skipped (like a 100 status).
     */
    public fun decoder(inc: MessageHead<StatusCode>, method: Method?): Result<Pair<DecodedLength, Boolean>?, Parse<*>> {
        // According to https://tools.ietf.org/html/rfc7230#section-3.3.3
        // 1. HEAD responses, and Status 1xx, 204, and 304 cannot have a body.
        // 2. Status 2xx to a CONNECT cannot have a body.
        // 3. Transfer-Encoding: chunked has a chunked body.
        // 4. If multiple differing Content-Length headers or invalid, close connection.
        // 5. Content-Length header has a sized body.
        // 6. (irrelevant to Response)
        // 7. Read till EOF.
        when (inc.subject.asU16()) {
            101 -> {
                return Result.Ok<Pair<DecodedLength, Boolean>?, Parse<*>>(Pair(DecodedLength.ZERO, true))
            }
            100, in 102..199 -> {
                trace("ignoring informational response: {}", inc.subject.asU16())
                return Result.Ok<Pair<DecodedLength, Boolean>?, Parse<*>>(null)
            }
            204, 304 -> {
                return Result.Ok<Pair<DecodedLength, Boolean>?, Parse<*>>(Pair(DecodedLength.ZERO, false))
            }
            else -> Unit
        }
        run {
            val matchVal = method!!
            when {
                matchVal != null && matchVal == Method.HEAD -> {
                    return Result.Ok<Pair<DecodedLength, Boolean>?, Parse<*>>(Pair(DecodedLength.ZERO, false))
                }
                matchVal != null && matchVal == Method.CONNECT -> {
                    if (inc.subject.asU16() in 200..299) {
                        return Result.Ok<Pair<DecodedLength, Boolean>?, Parse<*>>(Pair(DecodedLength.ZERO, true))
                    }
                }
                matchVal != null -> {}
                else -> {
                    trace("decoder is missing the Method")
                }
            }
        }
        return if (inc.headers.containsKey(TRANSFER_ENCODING)) {
            // https://tools.ietf.org/html/rfc7230#section-3.3.3
            // If Transfer-Encoding header is present, and `chunked` is
            // not the final encoding, and this is a Request, then it is
            // malformed. A server should respond with 400 Bad Request.
            if (inc.version == Version.HTTP_10) {
                debug("HTTP/1.0 cannot have Transfer-Encoding header")
                Result.Err<Pair<Any?, Boolean>?, Parse<*>>(Parse.transferEncodingUnexpected())
            } else if (transferEncodingIsChunked(inc.headers)) {
                Result.Ok<Pair<Any?, Boolean>?, Parse<*>>(Pair(DecodedLength.CHUNKED, false))
            } else {
                trace("not chunked, read till eof")
                Result.Ok<Pair<Any?, Boolean>?, Parse<*>>(Pair(DecodedLength.CLOSE_DELIMITED, false))
            }
        } else when (val matchVal1 = contentLengthParseAll(inc.headers)) {
            null -> {
                if (inc.headers.containsKey(ContentLength)) {
                    debug("illegal Content-Length header")
                    Result.Err<Pair<Any?, Boolean>?, Parse<*>>(Parse.contentLengthInvalid())
                } else {
                    trace("neither Transfer-Encoding nor Content-Length")
                    Result.Ok<Pair<Any?, Boolean>?, Parse<*>>(Pair(DecodedLength.CLOSE_DELIMITED, false))
                }
            }
            else -> {
                val len = matchVal1
                Result.Ok<Pair<Any?, Boolean>?, Parse<*>>(Pair((DecodedLength.tryCheckedNew(len) ?: return null), false))
            }
        }
    }

    public fun setLength(head: EncodeHead<RequestLine>, body: BodyLength?): Encoder {
        val body1 = body ?: run {
            head.headers.remove(TRANSFER_ENCODING)
            return Encoder.length(0uL)
        }
        // HTTP/1.0 doesn't know about chunked
        val canChunked = head.version == Version.HTTP_11
        val headers = head.headers
        // If the user already set specific headers, we should respect them, regardless
        // of what the Body knows about itself. They set them for a reason.
        // Because of the borrow checker, we can't check the for an existing
        // Content-Length header while holding an `Entry` for the Transfer-Encoding
        // header, so unfortunately, we must do the check here, first.
        val existingConLen = contentLengthParseAll(headers)
        var shouldRemoveConLen = false
        if (!canChunked) {
            // Chunked isn't legal, so if it is set, we need to remove it.
            if (headers.remove(TRANSFER_ENCODING) != null) {
                trace("removing illegal transfer-encoding header")
            }
            return if (existingConLen != null) {
                val len = existingConLen
                Encoder.length(len)
            } else if (body1 is BodyLength.Known) {
                val (len1) = body1
                setContentLength(headers, len1)
            } else {
                // HTTP/1.0 client requests without a content-length
                // cannot have any body at all.
                Encoder.length(0uL)
            }
        }
        // If the user set a transfer-encoding, respect that. Let's just
        // make sure `chunked` is the final encoding.
        val encoder =
            when (val matchVal = headers.entry(TRANSFER_ENCODING)) {
                is Entry.Occupied -> {
                    val (te) = matchVal
                    shouldRemoveConLen = true
                    if (isChunked(te.iter())) {
                        Encoder.chunked()
                    } else {
                        warn("user provided transfer-encoding does not end in 'chunked'")
                        // There's a Transfer-Encoding, but it doesn't end in `chunked`!
                        // An example that could trigger this:
                        //
                        // Transfer-Encoding: gzip
                        //
                        // This can be bad, depending on if this is a request or a
                        // response.
                        //
                        // - A request is illegal if there is a `Transfer - Encoding`
                        // but it doesn't end in `chunked`.
                        // - A response that has `Transfer - Encoding` but doesn't
                        // end in `chunked` isn't illegal, it just forces this
                        // to be close-delimited.
                        //
                        // We can try to repair this, by adding `chunked` ourselves.
                        addChunked(te)
                        Encoder.chunked()
                    }
                }
                is Entry.Vacant -> {
                    var (te1) = matchVal
                    try {
                        if (existingConLen != null) {
                            val len2 = existingConLen
                            Encoder.length(len2)
                        } else if (
                            when (body1) {
                                BodyLength.Unknown -> true
                                else -> false
                            }
                        ) {
                            // GET, HEAD, and CONNECT almost never have bodies.
                            //
                            // So instead of sending a "chunked" body with a 0-chunk,
                            // assume no body here. If you *must* send a body,
                            // set the headers explicitly.
                            when (head.subject.field0) {
                                Method.GET, Method.HEAD, Method.CONNECT -> Encoder.length(0uL)
                                else -> {
                                    te1.insert(HeaderValue.fromStatic("chunked"))
                                    Encoder.chunked()
                                }
                            }
                        } else {
                            null
                        }
                    } finally {
                                        matchVal.value = te1
                    }
                }
            }
        val encoder1 =
            encoder?.let(closure@{ enc ->
                if (enc.isChunked()) {
                    val allowedTrailerFields: Vec<HeaderValue, Global> =
                        Vec.from((headers
                            .getAll(TRAILER)
                            .iter()
                            .cloned()).toList(), NativeHandleTypeLayout<HeaderValue>())
                    if (!allowedTrailerFields.isEmpty()) {
                        return@closure enc.intoChunkedWithTrailingFields(allowedTrailerFields)
                    }
                }
                enc
            })
        // This is because we need a second mutable borrow to remove
        // content-length header.
        if (encoder1 != null) {
            val encoder2 = encoder1
            if (shouldRemoveConLen && existingConLen != null) {
                headers.remove(ContentLength)
            }
            return encoder2
        }
        // User didn't set transfer-encoding, AND we know body length,
        // so we can just set the Content-Length automatically.
        val len3 = when (val tryVariant = body1) { is BodyLength.Known -> tryVariant.value; else -> error("BodyLength::Unknown would set chunked") }
        return setContentLength(headers, len3)
    }

    public fun obsFoldLine(all: MutableList<UByte>, idx: HeaderIndices) {
        // not on standard slices because whatever, sigh
        fun trimStart(s: List<UByte>): List<UByte> {
            var s1 = s
            while (s1.size >= 1) {
                val first = s1[0]
                val rest = s1.subList(1, s1.size)
                if (first.isAsciiWhitespace()) {
                    s1 = rest
                } else {
                    break
                }
            }
            return s1
        }
        fun trimEnd(s: List<UByte>): List<UByte> {
            var s1 = s
            while (s1.size >= 1) {
                val rest = s1.subList(0, s1.size - 1)
                val last = s1[s1.size - 1]
                if (last.isAsciiWhitespace()) {
                    s1 = rest
                } else {
                    break
                }
            }
            return s1
        }
        fun trim(s: List<UByte>): List<UByte> = trimStart(trimEnd(s))
        // If the value has obs-folded text, then in-place shift the bytes out
        // of here.
        //
        // https://httpwg.org/specs/rfc9112.html#line.folding
        //
        // > A user agent that receives an obs-fold MUST replace each received
        // > obs-fold with one or more SP octets prior to interpreting the
        // > field value.
        //
        // This means strings like "\r\n\t foo" must replace the "\r\n\t " with
        // a single space.
        val buf = all.subList(idx.value.first, idx.value.second)
        // look for a newline, otherwise bail out
        val firstNl = buf.indexOfFirst({ b -> b == 10u.toUByte() }).takeIf { it >= 0 } ?: return
        // Note(perf): we could do the moves in-place, but this is so uncommon
        // that it shouldn't matter.
        val unfolded = Vec.from(trimEnd(((buf).subList(0, firstNl))))
        for (line in ((buf).subList(firstNl + 1, (buf).size)).split({ b -> b == 10u.toUByte() })) {
            unfolded.push(32u.toUByte())
            unfolded.extendFromSlice(trim(line))
        }
        run { val dstTmp1 = buf; val srcTmp1 = unfolded; for (idxTmp1 in srcTmp1.indices) dstTmp1[idxTmp1] = srcTmp1[idxTmp1] }
        idx.value = idx.value.copy(second = idx.value.first + unfolded.len())
    }
}

public object Server : Http1Transaction<RequestLine, StatusCode> {
    public override val LOG: String = "{role=server}"

    public override fun parse(bytes: BytesMut, ctx: ParseContext): ParseResult<RequestLine> {
        check(!bytes.isEmpty()) { "parse called with empty buf" }
        var keepAlive: Boolean
        val isHttp11: Boolean
        lateinit var subject: RequestLine
        val version: Any?
        val len: Any?
        val headersLen: Int
        val method: Any?
        lateinit var pathRange: Range<Int>
        // Both headersIndices and headers are using uninitialized memory,
        // but we *never* read any of it until after httparse has assigned
        // values into it. By not zeroing out the stack memory, this saves
        // a good ~5% on pipeline benchmarks.
        var headersIndices: SmallVec<MutableList<MaybeUninit<HeaderIndices>>> =
            when (val matchVal = ctx.h1MaxHeaders) {
                null -> smallvecInline(MaybeUninit.uninit(NativeHandleTypeLayout<SmallVec<MutableList<MaybeUninit<HeaderIndices>>>>()), DEFAULT_MAX_HEADERS)
                else -> {
                    val cap = matchVal
                    smallvec(MaybeUninit.uninit(NativeHandleTypeLayout<SmallVec<MutableList<MaybeUninit<HeaderIndices>>>>()), cap)
                }
            }
        run {
            var headers: SmallVec<MutableList<MaybeUninit<Header>>> =
                when (val matchVal1 = ctx.h1MaxHeaders) {
                    null -> smallvecInline(MaybeUninit.uninit(NativeHandleTypeLayout<SmallVec<MutableList<MaybeUninit<Header>>>>()), DEFAULT_MAX_HEADERS)
                    else -> {
                        val cap1 = matchVal1
                        smallvec(MaybeUninit.uninit(NativeHandleTypeLayout<SmallVec<MutableList<MaybeUninit<Header>>>>()), cap1)
                    }
                }
            trace("Request.parse: bytes = {}", bytes.len())
            val req = Request.new(mutableListOf())
            val bytes1 = bytes.asRef()
            run {
                val matchVal2 = req.parseWithUninitHeaders(bytes1, headers)
                when {
                    matchVal2 is Result.Ok && matchVal2.okValue() is Status.Complete -> {
                        val okValueVal = matchVal2.okValue()
                        check(okValueVal is Status.Complete)
                        val (parsedLen) = okValueVal
                        trace("Request.parse Complete({parsed_len})")
                        len = parsedLen
                        val uri = req.path ?: return Result.Err(Parse.Uri)
                        if (uri.len() > MAX_URI_LEN) {
                            return Result.Err(Parse.UriTooLong)
                        }
                        method = when (val tryResult = Method.fromBytes(req.method.map({ m -> m.encodeToByteArray().map { it.toUByte() } }).unwrapOrDefault())) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                        pathRange = Server.recordPathRange(bytes1, uri)
                        version = if (req.version == 1) {
                            keepAlive = true
                            isHttp11 = true
                            Version.HTTP_11
                        } else {
                            keepAlive = false
                            isHttp11 = false
                            Version.HTTP_10
                        }
                        when (val tryResult = recordHeaderIndices(bytes1, req.headers, headersIndices)) {
                            is Result.Ok<*, *> -> tryResult.okValue()
                            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                        }
                        headersLen = req.headers.len()
                    }
                    matchVal2 is Result.Ok && matchVal2.okValue() is Status.Partial -> {
                        return Result.Ok(null)
                    }
                    // if invalid Token, try to determine if for method or path
                    matchVal2 is Result.Err && matchVal2.errValue() == io.github.kotlinmania.httparse.Error.Token -> {
                        return Result.Err(if (req.method == null) {
                            Parse.Method
                        } else {
                            check(req.path == null)
                            Parse.Uri
                        })
                    }
                    matchVal2 is Result.Err -> {
                        val err = matchVal2.errValue()
                        return Result.Err(err.into())
                    }
                    else -> error("unreachable")
                }
            }
        }
        val slice = bytes.splitTo(len).freeze()
        val uri1 = run {
            val uriBytes = slice.sliceRef(slice[pathRange])
            // Note(lucab): switch to `Uri.fromShared()` once public.
            when (val tryResult = Uri.fromMaybeShared(uriBytes)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
        }
        subject = RequestLine(method, uri1)
        // According to https://tools.ietf.org/html/rfc7230#section-3.3.3
        // 1. (irrelevant to Request)
        // 2. (irrelevant to Request)
        // 3. Transfer-Encoding: chunked has a chunked body.
        // 4. If multiple differing Content-Length headers or invalid, close connection.
        // 5. Content-Length header has a sized body.
        // 6. Length 0.
        // 7. (irrelevant to Request)
        var decoder = DecodedLength.ZERO
        var expectContinue = false
        var conLen = null
        var isTe = false
        var isTeChunked = false
        var wantsUpgrade = subject.field0 == Method.CONNECT
        val headers1 = Http1HeaderMap.withCapacity(headersLen)
        for (header in headersIndices[0 until headersLen]) {
            // SAFETY: array is valid up to `headersLen`
            val header1 = header.assumeInitRef()
            val name =
                when (val tryResult = Http1HeaderName.tryCopyFromSlice(slice[header1.name.first until header1.name.second]).inspectErr({ err1 ->
                    debug("invalid http1 header: {err:?}")
                }).mapErr({ Parse.Internal })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
            val value = HeaderValue.fromMaybeSharedUnchecked(slice.slice(header1.value.first until header1.value.second))
            when (name.headerName()) {
                TRANSFER_ENCODING -> {
                    // https://tools.ietf.org/html/rfc7230#section-3.3.3
                    // If Transfer-Encoding header is present, and `chunked` is
                    // not the final encoding, and this is a Request, then it is
                    // malformed. A server should respond with 400 Bad Request.
                    if (!isHttp11) {
                        debug("HTTP/1.0 cannot have Transfer-Encoding header")
                        return Result.Err(Parse.transferEncodingUnexpected())
                    }
                    isTe = true
                    if (isChunked(value)) {
                        isTeChunked = true
                        decoder = DecodedLength.CHUNKED
                    } else {
                        isTeChunked = false
                    }
                }
                ContentLength -> {
                    if (isTe) {
                        continue
                    }
                    val len1 = when (val tryResult = (contentLengthParse(value)?.let { Result.Ok(it) } ?: Result.Err(Parse.contentLengthInvalid()))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                    if (conLen != null) {
                        val prev = conLen
                        if (prev != len1) {
                            debug("multiple Content-Length headers with different values: [{}, {}]", prev, len1)
                            return Result.Err(Parse.contentLengthInvalid())
                        }
                        // we don't need to append this secondary length
                        continue
                    }
                    decoder = when (val tryResult = DecodedLength.tryCheckedNew(len1)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                    conLen = len1
                }
                Connection -> {
                    // keepAlive was previously set to default for Version
                    if (keepAlive) {
                        // HTTP/1.1
                        keepAlive = !connectionClose(value)
                    } else {
                        // HTTP/1.0
                        keepAlive = connectionKeepAlive(value)
                    }
                }
                EXPECT -> {
                    // According to https://datatracker.ietf.org/doc/html/rfc2616#section-14.20
                    // Comparison of expectation values is case-insensitive for unquoted tokens
                    // (including the 100-continue token)
                    expectContinue = value.encodeToByteArray().map { it.toUByte() }.eqIgnoreAsciiCase("100-continue".encodeToByteArray().map { it.toUByte() })
                }
                UPGRADE -> {
                    // Upgrades are only allowed with HTTP/1.1
                    wantsUpgrade = isHttp11
                }
                else -> Unit
            }
            headers1.append(name, value)
        }
        if (isTe && !isTeChunked) {
            debug("request with transfer-encoding header, but not chunked, bad request")
            return Result.Err(Parse.transferEncodingInvalid())
        }
        var extensions =
            (ctx.extensions.also { ctx.extensions = null } ?: run {
                warn("extensions should always be set in ParseContext: was None: use default instead...")
                Default.default()
            })
        val headers2 = headers1.consume(extensions)
        ctx.reqMethod = subject.field0.clone()
        extensions.insert(HeaderByteLength(len))
        return Result.Ok(ParsedMessage(head = MessageHead(version = version, subject = subject, headers = headers2, extensions = extensions), decode = decoder, expectContinue = expectContinue, keepAlive = keepAlive, wantsUpgrade = wantsUpgrade))
    }

    public override fun encode(enc: Encode<StatusCode>, dst: Vec<UByte, Global>): io.github.kotlinmania.ramahttpcore.error.Result<Encoder> {
        trace("encode status={:?}, body={:?}, req_method={:?}", enc.head.subject, enc.body, enc.reqMethod)
        var wroteLen = false
        // hyper currently doesn't support returning 1xx status codes as a Response
        // This is because Service only allows returning a single Response, and
        // so if you try to reply with a e.g. 100 Continue, you have no way of
        // replying with the latter status code response.
        val (ret, isLast) =
            if (enc.head.subject == StatusCode.SWITCHING_PROTOCOLS) {
                Pair(Result.Ok<Encoder, Error>(Unit), true)
            } else if (enc.reqMethod == Method.CONNECT && enc.head.subject.isSuccess()) {
                // Sending content-length or transfer-encoding header on 2xx response
                // to CONNECT is forbidden in RFC 7231.
                wroteLen = true
                Pair(Result.Ok<Encoder, Error>(Unit), true)
            } else if (enc.head.subject.isInformational()) {
                warn("response with 1xx status code not supported")
                enc.head.subject = StatusCode.INTERNAL_SERVER_ERROR
                enc.body = null
                Pair(Result.Err<Encoder, Error>(Error.newUserUnsupportedStatusCode()), true)
            } else {
                Pair(Result.Ok<Encoder, Error>(Unit), !enc.keepAlive)
            }
        // In some error cases, we don't know about the invalid message until already
        // pushing some bytes onto the `dst`. In those cases, we don't want to send
        // the half-pushed message, so rewind to before.
        val origLen = dst.len()
        val initCap = 30 + enc.head.headers.len() * AVERAGE_HEADER_SIZE
        dst.reserve(initCap)
        val customReasonPhrase = enc.head.extensions.get<ReasonPhrase>()
        if (enc.head.version == Version.HTTP_11 && enc.head.subject == StatusCode.OK && customReasonPhrase == null) {
            extend(dst, "HTTP/1.1 200 OK\r\n".encodeToByteArray().map { it.toUByte() })
        } else {
            when (val matchVal = enc.head.version) {
                Version.HTTP_10 -> extend(dst, "HTTP/1.0 ".encodeToByteArray().map { it.toUByte() })
                Version.HTTP_11 -> extend(dst, "HTTP/1.1 ".encodeToByteArray().map { it.toUByte() })
                Version.HTTP_2 -> {
                    debug("response with HTTP2 version coerced to HTTP/1.1")
                    extend(dst, "HTTP/1.1 ".encodeToByteArray().map { it.toUByte() })
                }
                else -> {
                    val other = matchVal
                    error("unexpected response version: $other")
                }
            }
            extend(dst, enc.head.subject.asStr().encodeToByteArray().map { it.toUByte() })
            extend(dst, " ".encodeToByteArray().map { it.toUByte() })
            if (customReasonPhrase != null) {
                val reason = customReasonPhrase
                extend(dst, reason.encodeToByteArray().map { it.toUByte() })
            } else {
                // a reason MUST be written, as many parsers will expect it.
                extend(dst, enc.head.subject.canonicalReason().unwrapOr("<none>").encodeToByteArray().map { it.toUByte() })
            }
            extend(dst, "\r\n".encodeToByteArray().map { it.toUByte() })
        }
        val extensions = take(enc.head.extensions, { Extensions.default() })
        val encoder = when (val tryResult = Server.encodeH1Headers(enc, extensions, dst, isLast, origLen, wroteLen)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Encoder, Error>(tryResult.errValue()) }
        return ret.map({ encoder })
    }

    public override fun onError(err: Error): MessageHead<StatusCode>? {
        val status =
            run {
                val matchVal = err.kind()
                when {
                    matchVal is Kind.Parse<*> && (matchVal.value == Parse.Method || matchVal.value is Parse.Header || matchVal.value == Parse.Uri || matchVal.value == Parse.Version) -> {
                        StatusCode.BAD_REQUEST
                    }
                    matchVal is Kind.Parse<*> && matchVal.value == Parse.TooLarge -> StatusCode.REQUEST_HEADER_FIELDS_TOO_LARGE
                    matchVal is Kind.Parse<*> && matchVal.value == Parse.UriTooLong -> StatusCode.URI_TOO_LONG
                    else -> {
                        return null
                    }
                }
            }
        debug("sending automatic response ({}) for parse error", status)
        val msg = null.let { structBase2 -> MessageHead(version = structBase2.version, subject = status, headers = structBase2.headers, extensions = structBase2.extensions) }
        return msg
    }

    public override fun isServer(): Boolean = true

    public override fun updateDate() {
        update()
    }

    public fun canHaveBody(method: Method?, status: StatusCode): Boolean = Server.canChunked(method, status)

    public fun canChunked(method: Method?, status: StatusCode): Boolean =
        if (method == Method.HEAD || method == Method.CONNECT && status.isSuccess() || status.isInformational()) {
            false
        } else {
            !when (status) {
                StatusCode.NO_CONTENT, StatusCode.NOT_MODIFIED -> true
                else -> false
            }
        }

    public fun canHaveContentLength(method: Method?, status: StatusCode): Boolean =
        if (status.isInformational() || method == Method.CONNECT && status.isSuccess()) {
            false
        } else {
            !when (status) {
                StatusCode.NO_CONTENT, StatusCode.NOT_MODIFIED -> true
                else -> false
            }
        }

    public fun canHaveImplicitZeroContentLength(method: Method?, status: StatusCode): Boolean = Server.canHaveContentLength(method, status) && method != Method.HEAD

    public fun encodeH1Headers(msg: Encode<StatusCode>, ext: Extensions, dst: Vec<UByte, Global>, isLast: Boolean, origLen: Int, wroteLen: Boolean): io.github.kotlinmania.ramahttpcore.error.Result<Encoder> {
        open class OrigCaseWriter(
            public var titleCaseHeaders: Boolean,
        ) : HeaderNameWriter {
            public override fun writeFullHeaderLine(dst1: Vec<UByte, Global>, nameValuePair: Pair<Http1HeaderName, String>) {
                val (name, rest) = nameValuePair
                this.writeHeaderName(dst1, name)
                extend(dst1, rest.encodeToByteArray().map { it.toUByte() })
            }

            public override fun writeHeaderNameWithColon(dst1: Vec<UByte, Global>, name: Http1HeaderName) {
                this.writeHeaderName(dst1, name)
                extend(dst1, ": ".encodeToByteArray().map { it.toUByte() })
            }

            public override fun writeHeaderName(dst1: Vec<UByte, Global>, name: Http1HeaderName) {
                val titleCaseHeaders = this.titleCaseHeaders
                if (titleCaseHeaders) {
                    titleCase(dst1, name.asBytes())
                } else {
                    extend(dst1, name.asBytes())
                }
            }
        }
        val headerNameWriter = OrigCaseWriter(titleCaseHeaders = msg.titleCaseHeaders)
        return Server.encodeHeaders(msg, ext, dst, isLast, origLen, wroteLen, headerNameWriter)
    }

    public fun <W> encodeHeaders(msg: Encode<StatusCode>, ext: Extensions, dst: Vec<UByte, Global>, isLast: Boolean, origLen: Int, wroteLen: Boolean, headerNameWriter: W): io.github.kotlinmania.ramahttpcore.error.Result<Encoder> where W : HeaderNameWriter {
        var isLast1 = isLast
        var wroteLen1 = wroteLen
        // In some error cases, we don't know about the invalid message until already
        // pushing some bytes onto the `dst`. In those cases, we don't want to send
        // the half-pushed message, so rewind to before.
        val rewind =
            { dst1: Vec<UByte, Global> ->
                dst1.truncate(origLen)
            }
        var encoder = Encoder.length(0uL)
        var allowedTrailerFields: Vec<HeaderValue, Global>? = null
        var wroteDate = false
        var isNameWritten = false
        var mustWriteChunked = false
        var prevConLen = null
        val h1Headers = Http1HeaderMap.new(msg.head.headers, ext)
        for ((name, value) in h1Headers) {
            if (isNameWritten) {
                check(((dst).asSlice().subList(dst.len() - 2, (dst).len())) != "\r\n".encodeToByteArray())
                if (mustWriteChunked) {
                    extend(dst, ", chunked\r\n".encodeToByteArray().map { it.toUByte() })
                } else {
                    extend(dst, "\r\n".encodeToByteArray().map { it.toUByte() })
                }
            }
            isNameWritten = false
            when (name.headerName()) {
                ContentLength -> {
                    if (wroteLen1 && !isNameWritten) {
                        warn("unexpected content-length found, canceling")
                        rewind(dst)
                        return Result.Err<Encoder, Error>(Error.newUserHeader())
                    }
                    when (val matchVal = msg.body) {
                        is BodyLength.Known -> {
                            val (knownLen) = matchVal
                            // The Body claims to know a length, and
                            // the headers are already set. For performance
                            // reasons, we are just going to trust that
                            // the values match.
                            //
                            // In debug builds, we'll assert they are the
                            // same to help developers find bugs.
                            run {
                                val matchVal1 = contentLengthParse(value)
                                if (matchVal1 != null) {
                                    val len = matchVal1
                                    if (msg.reqMethod != Method.HEAD || knownLen != 0uL) {
                                        check(len == knownLen) { "payload claims content-length of $knownLen, custom content-length header claims $len" }
                                    } else {}
                                } else {}
                            }
                            if (!isNameWritten) {
                                encoder = Encoder.length(knownLen)
                                headerNameWriter.writeHeaderNameWithColon(dst, name)
                                extend(dst, value.encodeToByteArray().map { it.toUByte() })
                                wroteLen1 = true
                                isNameWritten = true
                            }
                            continue
                        }
                        BodyLength.Unknown -> {
                            // The Body impl didn't know how long the
                            // body is, but a length header was included.
                            // We have to parse the value to return our
                            // Encoder...
                            when (val matchVal2 = contentLengthParse(value)) {
                                null -> {
                                    warn("illegal Content-Length value: {:?}", value)
                                    rewind(dst)
                                    return Result.Err<Encoder, Error>(Error.newUserHeader())
                                }
                                else -> {
                                    val len1 = matchVal2
                                    if (prevConLen != null) {
                                        val prev = prevConLen
                                        if (prev != len1) {
                                            warn("multiple Content-Length values found: [{}, {}]", prev, len1)
                                            rewind(dst)
                                            return Result.Err<Encoder, Error>(Error.newUserHeader())
                                        }
                                        check(isNameWritten)
                                        continue
                                    } else {
                                        // we haven't written content-length yet!
                                        encoder = Encoder.length(len1)
                                        headerNameWriter.writeHeaderNameWithColon(dst, name)
                                        extend(dst, value.encodeToByteArray().map { it.toUByte() })
                                        wroteLen1 = true
                                        isNameWritten = true
                                        prevConLen = len1
                                        continue
                                    }
                                }
                            }
                        }
                        null -> {
                            // We have no body to actually send,
                            // but the headers claim a content-length.
                            // There's only 2 ways this makes sense:
                            //
                            // - The header says the length is `0`.
                            // - This is a response to a `HEAD` request.
                            if (msg.reqMethod == Method.HEAD) {
                                check(encoder == Encoder.length(0uL))
                            } else {
                                if (!(value.encodeToByteArray().map { it.toUByte() }).contentEquals("0".encodeToByteArray())) {
                                    warn("content-length value found, but empty body provided: {:?}", value)
                                }
                                continue
                            }
                        }
                    }
                    wroteLen1 = true
                }
                TRANSFER_ENCODING -> {
                    if (wroteLen1 && !isNameWritten) {
                        warn("unexpected transfer-encoding found, canceling")
                        rewind(dst)
                        return Result.Err<Encoder, Error>(Error.newUserHeader())
                    }
                    // check that we actually can send a chunked body...
                    if (msg.head.version == Version.HTTP_10 || !Server.canChunked(msg.reqMethod, msg.head.subject)) {
                        continue
                    }
                    wroteLen1 = true
                    // Must check each value, because `chunked` needs to be the
                    // last encoding, or else we add it.
                    mustWriteChunked = !isChunked(value)
                    if (!isNameWritten) {
                        encoder = Encoder.chunked()
                        isNameWritten = true
                        headerNameWriter.writeHeaderNameWithColon(dst, name)
                        extend(dst, value.encodeToByteArray().map { it.toUByte() })
                    } else {
                        extend(dst, ", ".encodeToByteArray().map { it.toUByte() })
                        extend(dst, value.encodeToByteArray().map { it.toUByte() })
                    }
                    continue
                }
                Connection -> {
                    if (!isLast1 && connectionClose(value)) {
                        isLast1 = true
                    }
                    if (!isNameWritten) {
                        isNameWritten = true
                        headerNameWriter.writeHeaderNameWithColon(dst, name)
                        extend(dst, value.encodeToByteArray().map { it.toUByte() })
                    } else {
                        extend(dst, ", ".encodeToByteArray().map { it.toUByte() })
                        extend(dst, value.encodeToByteArray().map { it.toUByte() })
                    }
                    continue
                }
                DATE -> {
                    wroteDate = true
                }
                TRAILER -> {
                    // check that we actually can send a chunked body...
                    if (msg.head.version == Version.HTTP_10 || !Server.canChunked(msg.reqMethod, msg.head.subject)) {
                        continue
                    }
                    if (!isNameWritten) {
                        isNameWritten = true
                        headerNameWriter.writeHeaderNameWithColon(dst, name)
                        extend(dst, value.encodeToByteArray().map { it.toUByte() })
                    } else {
                        extend(dst, ", ".encodeToByteArray().map { it.toUByte() })
                        extend(dst, value.encodeToByteArray().map { it.toUByte() })
                    }
                    when (allowedTrailerFields) {
                        null -> {
                            allowedTrailerFields = Vec.from(listOf(value), NativeHandleTypeLayout<HeaderValue>())
                        }
                        else -> {
                            var allowedTrailerFields1 = allowedTrailerFields
                            allowedTrailerFields1.push(value)
                        }
                    }
                    continue
                }
                else -> Unit
            }
            // Note: this should perhaps instead combine them into
            // single lines, as RFC7230 suggests is preferable.
            // non-special write Name and Value
            check(!isNameWritten) { "$name set is_name_written and didn't continue loop" }
            headerNameWriter.writeHeaderNameWithColon(dst, name)
            extend(dst, value.encodeToByteArray().map { it.toUByte() })
            extend(dst, "\r\n".encodeToByteArray().map { it.toUByte() })
        }
        if (isNameWritten) {
            check(((dst).asSlice().subList(dst.len() - 2, (dst).len())) != "\r\n".encodeToByteArray())
            if (mustWriteChunked) {
                extend(dst, ", chunked\r\n".encodeToByteArray().map { it.toUByte() })
            } else {
                extend(dst, "\r\n".encodeToByteArray().map { it.toUByte() })
            }
        }
        if (!wroteLen1) {
            encoder = run {
                val matchVal3 = msg.body
                when {
                    matchVal3 != null && matchVal3 == BodyLength.Unknown -> {
                        if (msg.head.version == Version.HTTP_10 || !Server.canChunked(msg.reqMethod, msg.head.subject)) {
                            Encoder.closeDelimited()
                        } else {
                            headerNameWriter.writeFullHeaderLine(dst, Pair(TRANSFER_ENCODING.into(), ": chunked\r\n"))
                            Encoder.chunked()
                        }
                    }
                    matchVal3 == null -> {
                        if (Server.canHaveImplicitZeroContentLength(msg.reqMethod, msg.head.subject)) {
                            headerNameWriter.writeFullHeaderLine(dst, Pair(ContentLength.into(), ": 0\r\n"))
                        }
                        Encoder.length(0uL)
                    }
                    matchVal3 != null && matchVal3 is BodyLength.Known && matchVal3.value == 0 -> {
                        if (Server.canHaveImplicitZeroContentLength(msg.reqMethod, msg.head.subject)) {
                            headerNameWriter.writeFullHeaderLine(dst, Pair(ContentLength.into(), ": 0\r\n"))
                        }
                        Encoder.length(0uL)
                    }
                    else -> {
                        val (len2) = matchVal3 as BodyLength.Known
                        if (!Server.canHaveContentLength(msg.reqMethod, msg.head.subject)) {
                            Encoder.length(0uL)
                        } else {
                            headerNameWriter.writeHeaderNameWithColon(dst, ContentLength.into())
                            extend(dst, Buffer.new().format(len2).encodeToByteArray().map { it.toUByte() })
                            extend(dst, "\r\n".encodeToByteArray().map { it.toUByte() })
                            Encoder.length(len2)
                        }
                    }
                }
            }
        }
        if (!Server.canHaveBody(msg.reqMethod, msg.head.subject)) {
            trace("server body forced to 0; method={:?}, status={:?}", msg.reqMethod, msg.head.subject)
            encoder = Encoder.length(0uL)
        }
        // cached date is much faster than formatting every request
        // don't force the write if disabled
        if (!wroteDate && msg.dateHeader) {
            dst.reserve(DATE_VALUE_LENGTH + 8)
            headerNameWriter.writeHeaderNameWithColon(dst, DATE.into())
            io.github.kotlinmania.ramahttpcore.common.date.extend(dst)
            extend(dst, "\r\n\r\n".encodeToByteArray().map { it.toUByte() })
        } else {
            extend(dst, "\r\n".encodeToByteArray().map { it.toUByte() })
        }
        if (encoder.isChunked()) {
            run {
                val matchVal4 = allowedTrailerFields
                if (matchVal4 != null) {
                    val allowedTrailerFields2 = matchVal4
                    encoder = encoder.intoChunkedWithTrailingFields(allowedTrailerFields2)
                } else {}
            }
        } else {}
        return Result.Ok<Encoder, Error>(encoder.setLast(isLast1))
    }

    /**
     * Helper for zero-copy parsing of request path URI.
     */
    public fun recordPathRange(bytes: List<UByte>, reqPath: String): Range<Int> {
        val bytesPtr = bytes.asPtr().rawAddress.toInt()
        val start = reqPath.encodeToByteArray().asPtr().rawAddress.toInt() - bytesPtr
        val end = start + reqPath.length
        return Range(start = start, end = end)
    }
}

public interface HeaderNameWriter {
    public fun writeFullHeaderLine(dst: Vec<UByte, Global>, nameValuePair: Pair<Http1HeaderName, String>)

    public fun writeHeaderNameWithColon(dst: Vec<UByte, Global>, name: Http1HeaderName)

    public fun writeHeaderName(dst: Vec<UByte, Global>, name: Http1HeaderName)
}

internal fun setContentLength(headers: HeaderMap, len: ULong): Encoder {
    // At this point, there should not be a valid Content-Length
    // header. However, since we'll be indexing in anyways, we can
    // warn the user if there was an existing illegal header.
    //
    // Or at least, we can in theory. It's actually a little bit slower,
    // so perhaps only do that while the user is developing/testing.
    return if (false) {
        when (val matchVal = headers.entry(ContentLength)) {
            is Entry.Occupied -> {
                var (cl) = matchVal
                try {
                    // Internal sanity check, we should have already determined
                    // that the header was illegal before calling this function.
                    check(contentLengthParseAllValues(cl.iter()) == null)
                    // Uh oh, the user set `Content - Length` headers, but set bad ones.
                    // This would be an illegal message anyways, so let's try to repair
                    // with our known good length.
                    error("user provided content-length header was invalid")
                    cl.insert(HeaderValue.from(len))
                    Encoder.length(len)
                } finally {
                                    matchVal.value = cl
                }
            }
            is Entry.Vacant -> {
                var (cl1) = matchVal
                try {
                    cl1.insert(HeaderValue.from(len))
                    Encoder.length(len)
                } finally {
                                    matchVal.value = cl1
                }
            }
        }
    } else {
        headers.insert(ContentLength, HeaderValue.from(len))
        Encoder.length(len)
    }
}

public open class HeaderIndices(
    public var name: Pair<Int, Int>,
    public var value: Pair<Int, Int>,
) {
    public open fun clone(): HeaderIndices = HeaderIndices(name, value)

    public companion object
}

internal fun recordHeaderIndices(bytes: List<UByte>, headers: List<Header>, indices: MutableList<MaybeUninit<HeaderIndices>>): Result<Unit, Parse<*>> {
    val bytesPtr = bytes.asPtr().rawAddress.toInt()
    for ((header, indices1) in (headers.zip(indices))) {
        if (header.name.len() >= (1 shl 16)) {
            debug("header name larger than 64kb: {:?}", header.name)
            return Result.Err<Unit, Parse<*>>(Parse.TooLarge)
        }
        val nameStart = header.name.asPtr().toInt() - bytesPtr
        val nameEnd = nameStart + header.name.len()
        val valueStart = header.value.asPtr().toInt() - bytesPtr
        val valueEnd = valueStart + header.value.len()
        indices1.write(HeaderIndices(name = Pair(nameStart, nameEnd), value = Pair(valueStart, valueEnd)))
    }
    return Result.Ok<Unit, Parse<*>>(Unit)
}

// Write header names as title case. The header name is assumed to be ASCII.
internal fun titleCase(dst: Vec<UByte, Global>, name: List<UByte>) {
    dst.reserve(name.size)
    // Ensure first character is uppercased
    var prev = 45u.toUByte()
    for (c in name) {
        if (prev == 45u.toUByte()) {
            c.makeAsciiUppercase()
        }
        dst.push(c)
        prev = c
    }
}

public fun writeHeadersTitleCase(headers: HeaderMap, dst: Vec<UByte, Global>) {
    for ((name, value) in headers) {
        titleCase(dst, name.encodeToByteArray().map { it.toUByte() })
        extend(dst, ": ".encodeToByteArray().map { it.toUByte() })
        extend(dst, value.encodeToByteArray().map { it.toUByte() })
        extend(dst, "\r\n".encodeToByteArray().map { it.toUByte() })
    }
}

public fun writeHeaders(headers: HeaderMap, dst: Vec<UByte, Global>) {
    for ((name, value) in headers) {
        extend(dst, name.encodeToByteArray().map { it.toUByte() })
        extend(dst, ": ".encodeToByteArray().map { it.toUByte() })
        extend(dst, value.encodeToByteArray().map { it.toUByte() })
        extend(dst, "\r\n".encodeToByteArray().map { it.toUByte() })
    }
}

internal fun writeH1Headers(headers: HeaderMap, titleCaseHeaders: Boolean, ext: Extensions, dst: Vec<UByte, Global>): Http1HeaderMap {
    val outH1Headers = Http1HeaderMap.withCapacity(headers.len())
    val h1Headers = Http1HeaderMap.new(headers, ext)
    for ((name, value) in h1Headers) {
        if (titleCaseHeaders) {
            titleCase(dst, name.encodeToByteArray().map { it.toUByte() })
        } else {
            extend(dst, name.encodeToByteArray().map { it.toUByte() })
        }
        // Wanted for curl test cases that send `X-Custom-Header:\r\n`
        if (value.isEmpty()) {
            extend(dst, ":\r\n".encodeToByteArray().map { it.toUByte() })
        } else {
            extend(dst, ": ".encodeToByteArray().map { it.toUByte() })
            extend(dst, value.encodeToByteArray().map { it.toUByte() })
            extend(dst, "\r\n".encodeToByteArray().map { it.toUByte() })
        }
        outH1Headers.append(name, value)
    }
    return outH1Headers
}

public open class FastWrite internal constructor(
    valueCtorArg: Vec<UByte, Global>,
) : Appendable {
    public var value: Vec<UByte, Global> = valueCtorArg
        internal set

    public var field0: Vec<UByte, Global>
        get() = value
        set(v) {
            value = v
        }

    public override fun append(value: CharSequence?): Appendable { this.writeStr(value?.toString() ?: "null"); return this }

    public override fun append(value: CharSequence?, startIndex: Int, endIndex: Int): Appendable { this.writeStr((value ?: "null").subSequence(startIndex, endIndex).toString()); return this }

    public override fun append(value: Char): Appendable { this.writeStr(value.toString()); return this }

    public open fun writeStr(s: String): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> {
        extend(this.value, s.encodeToByteArray().map { it.toUByte() })
        return Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
    }

    public open fun writeFmt(args: Arguments): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> = write(this, args)

    public companion object {
        public operator fun invoke(
            value: Vec<UByte, Global>,
        ): FastWrite = FastWrite(
            valueCtorArg = value,
        )
    }
}

internal fun extend(dst: Vec<UByte, Global>, data: List<UByte>) {
    dst.extendFromSlice(data)
}
