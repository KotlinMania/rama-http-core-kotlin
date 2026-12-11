// port-lint: source proto/h1/conn.rs
package io.github.kotlinmania.ramahttpcore.proto.h1.conn

import io.github.kotlinmania.httparse.ParserConfig
import io.github.kotlinmania.ramacore.Extensions
import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramacore.ExtensionsRef
import io.github.kotlinmania.ramacore.bytes.Buf
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramahttp.io.OnUpgrade
import io.github.kotlinmania.ramahttp.io.Pending
import io.github.kotlinmania.ramahttp.io.pending
import io.github.kotlinmania.ramahttpcore.body.length.DecodedLength
import io.github.kotlinmania.ramahttpcore.error.Error
import io.github.kotlinmania.ramahttpcore.ext.informational.OnInformational
import io.github.kotlinmania.ramahttpcore.h2.codec.pollFlush
import io.github.kotlinmania.ramahttpcore.headers.connectionKeepAlive
import io.github.kotlinmania.ramahttpcore.proto.BodyLength
import io.github.kotlinmania.ramahttpcore.proto.MessageHead
import io.github.kotlinmania.ramahttpcore.proto.h1.Encode
import io.github.kotlinmania.ramahttpcore.proto.h1.EncodeHead
import io.github.kotlinmania.ramahttpcore.proto.h1.Http1Transaction
import io.github.kotlinmania.ramahttpcore.proto.h1.ParseContext
import io.github.kotlinmania.ramahttpcore.proto.h1.Wants
import io.github.kotlinmania.ramahttpcore.proto.h1.decode.Decoder
import io.github.kotlinmania.ramahttpcore.proto.h1.encode.EncodedBuf
import io.github.kotlinmania.ramahttpcore.proto.h1.encode.Encoder
import io.github.kotlinmania.ramahttpcore.proto.h1.io.Buffered
import io.github.kotlinmania.ramahttpcore.proto.h1.io.extensions
import io.github.kotlinmania.ramahttpcore.proto.h1.role.encodeHeaders
import io.github.kotlinmania.ramahttptypes.HeaderMap
import io.github.kotlinmania.ramahttptypes.HeaderValue
import io.github.kotlinmania.ramahttptypes.Method
import io.github.kotlinmania.ramahttptypes.Version
import io.github.kotlinmania.ramahttptypes.body.Frame
import io.github.kotlinmania.ramahttptypes.header.Connection
import io.github.kotlinmania.ramahttptypes.header.TE
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.fmt.builders.debugTupleNew
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.mem.kmCompareValues
import io.github.kotlinmania.rustlang.core.ops.bit.BitAndAssign
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.tokio.time.Instant
import io.github.kotlinmania.tokio.time.Sleep
import io.github.kotlinmania.tokio.time.sleepUntil

public val H2_PREFACE: List<UByte> = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".encodeToByteArray().map { it.toUByte() }

/**
 * This handles a connection, which will have been established over an
 * `Read + Write` (like a socket), and will likely include multiple
 * `Transaction`s over HTTP.
 *
 * The connection will determine when a message begins and ends as well as
 * determine if this connection can be kept alive after the message,
 * or if it is complete.
 */
public open class Conn<I, B, T> internal constructor(
    ioCtorArg: Buffered<I, EncodedBuf<B>>,
    public var state: State,
    markerCtorArg: PhantomData<(T) -> Unit>,
) {
    public var io: Buffered<I, EncodedBuf<B>> = ioCtorArg
        internal set

    public var marker: PhantomData<(T) -> Unit> = markerCtorArg
        internal set

    // B and T are never pinned

    public companion object {
        public operator fun <I, B, T> invoke(
            io: Buffered<I, EncodedBuf<B>>,
            state: State,
            marker: PhantomData<(T) -> Unit>,
        ): Conn<I, B, T> = Conn<I, B, T>(
            ioCtorArg = io,
            state = state,
            markerCtorArg = marker,
        )

        public fun <Incoming, Outgoing, I, B, T> new(io: I): Conn<I, B, T> where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> = Conn<I, B, T>(io = Buffered.new(io), state = State(allowHalfClose = false, error = null, keepAlive = KA.Busy, method = null, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h1HeaderReadTimeout = null, h1HeaderReadTimeoutFut = null, h1HeaderReadTimeoutRunning = false, dateHeader = true, titleCaseHeaders = false, h09Responses = false, onInformational = null, notifyRead = false, reading = Reading.Init, writing = Writing.Init, encodedRequestExtensions = null, upgrade = null, version = Version.HTTP_11, allowTrailerFields = false), marker = PhantomData())
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setFlushPipeline(enabled: Boolean) where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.io.setFlushPipeline(enabled)
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setWriteStrategyQueue() where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.io.setWriteStrategyQueue()
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setMaxBufSize(max: Int) where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.io.setMaxBufSize(max)
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setReadBufExactSize(sz: Int) where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.io.setReadBufExactSize(sz)
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setWriteStrategyFlatten() where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.io.setWriteStrategyFlatten()
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setH1ParserConfig(parserConfig: ParserConfig) where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.state.h1ParserConfig = parserConfig
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setTitleCaseHeaders() where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.state.titleCaseHeaders = true
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setH09Responses() where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.state.h09Responses = true
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setHttp1MaxHeaders(value: Int) where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.state.h1MaxHeaders = value
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setHttp1HeaderReadTimeout(value: Duration) where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.state.h1HeaderReadTimeout = value
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.setAllowHalfClose() where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.state.allowHalfClose = true
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.disableDateHeader() where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.state.dateHeader = false
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.intoInner(): Pair<I, Bytes> where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> = this.io.intoInner()

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.pendingUpgrade(): Pending? where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> = this.state.upgrade.also { this.state.upgrade = null }

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.isReadClosed(): Boolean where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> = this.state.isReadClosed()

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.isWriteClosed(): Boolean where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> = this.state.isWriteClosed()

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.canReadHead(shouldReadFirstTFn: () -> Boolean): Boolean where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    if (
        !when (this.state.reading) {
            Reading.Init -> true
            else -> false
        }
    ) {
        return false
    }
    if (shouldReadFirstTFn()) {
        return true
    }
    return !when (this.state.writing) {
        Writing.Init -> true
        else -> false
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.canReadBody(): Boolean where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> =
    when (this.state.reading) {
        is Reading.Body -> true
        is Reading.Continue -> true
        else -> false
    }

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.hasInitialReadWriteState(): Boolean where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> =
    when (this.state.reading) {
        Reading.Init -> true
        else -> false
    } &&
    when (this.state.writing) {
        Writing.Init -> true
        else -> false
    } && this.io.readBuf().isEmpty()

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.shouldErrorOnEof(shouldErrorOnParseEofTFn: () -> Boolean): Boolean where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    // If we're idle, it's probably just the connection closing gracefully.
    return shouldErrorOnParseEofTFn() && !this.state.isIdle()
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.hasH2Prefix(): Boolean where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    val readBuf = this.io.readBuf()
    return readBuf.size >= 24 && ((readBuf).subList(0, 24)) == H2_PREFACE
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.pollReadHead(cx: Context, parseTFn: (ParseStream) -> Result<T>, logTVal: String = "", encodeTFn: (Encode<Outgoing>, Vec<UByte, Global>) -> io.github.kotlinmania.ramahttpcore.error.Result<Encoder>, isClientTFn: () -> Boolean, onErrorTFn: (Error) -> MessageHead<Outgoing>?, shouldErrorOnParseEofTFn: () -> Boolean, shouldReadFirstTFn: () -> Boolean, defaultOutgoingFn: () -> Outgoing): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Triple<MessageHead<Incoming>, DecodedLength, Wants>>?> where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(this.canReadHead(shouldReadFirstTFn))
    trace("Conn::read_head")
    if (!this.state.h1HeaderReadTimeoutRunning) {
        run {
            val matchVal = this.state.h1HeaderReadTimeout
            if (matchVal != null) {
                val h1HeaderReadTimeout = matchVal
                val deadline = Instant.now() + h1HeaderReadTimeout
                this.state.h1HeaderReadTimeoutRunning = true
                when (val matchVal1 = this.state.h1HeaderReadTimeoutFut) {
                    null -> {
                        trace("setting h1 header read timeout timer")
                        this.state.h1HeaderReadTimeoutFut = Box.pin(sleepUntil(deadline))
                    }
                    else -> {
                        var h1HeaderReadTimeoutFut = matchVal1
                        trace("resetting h1 header read timeout timer")
                        h1HeaderReadTimeoutFut = Box.pin(sleepUntil(deadline))
                    }
                }
            } else {}
        }
    } else {}
    val extensions =
        if (isClientTFn()) {
            if (this.state.encodedRequestExtensions == null) {
                error("encoded_request_extensions should never be none when receiving response headers")
            }
            this.state.encodedRequestExtensions
        } else {
            this.io.extensions().clone()
        }
    val msg1 =
        run {
            val matchVal2 = this.io.parse(cx, ParseContext(reqMethod = this.state.method, h1ParserConfig = this.state.h1ParserConfig.clone(), h1MaxHeaders = this.state.h1MaxHeaders, h09Responses = this.state.h09Responses, onInformational = this.state.onInformational, extensions = extensions), parseTFn)
            when {
                matchVal2 is Poll.Ready && matchVal2.value is Result.Ok -> {
                    val msg = matchVal2.value.okValue()
                    msg
                }
                matchVal2 is Poll.Ready && matchVal2.value is Result.Err -> {
                    val e = matchVal2.value.errValue()
                    return this.onReadHeadError(e, encodeTFn, onErrorTFn, shouldErrorOnParseEofTFn, shouldReadFirstTFn, defaultOutgoingFn)
                }
                else -> {
                    if (this.state.h1HeaderReadTimeoutRunning) {
                        run {
                            val matchVal3 = this.state.h1HeaderReadTimeoutFut
                            if (matchVal3 != null) {
                                var h1HeaderReadTimeoutFut1 = matchVal3
                                if (Pin.new(h1HeaderReadTimeoutFut1).poll(cx).isReady()) {
                                    this.state.h1HeaderReadTimeoutRunning = false
                                    warn("read header from client timeout")
                                    return Poll.Ready(Result.Err(Error.newHeaderTimeout()))
                                } else {}
                            } else {}
                        }
                    } else {}
                    return Poll.Pending
                }
            }
        }
    this.state.h1HeaderReadTimeoutRunning = false
    this.state.h1HeaderReadTimeoutFut = null
    // Note: don't deconstruct `msg` into local variables, it appears
    // the optimizer doesn't remove the extra copies.
    debug("incoming body is {}", msg1.decode)
    // Prevent accepting HTTP/0.9 responses after the initial one, if any.
    this.state.h09Responses = false
    // Drop any OnInformational callbacks, we're done there!
    this.state.onInformational = null
    this.state.busy()
    this.state.keepAlive = this.state.keepAlive and msg1.keepAlive
    this.state.version = msg1.head.version
    var wants =
        if (msg1.wantsUpgrade) {
            Wants.UPGRADE
        } else {
            Wants.EMPTY
        }
    if (msg1.decode == DecodedLength.ZERO) {
        if (msg1.expectContinue) {
            debug("ignoring expect-continue since body is empty")
        }
        this.state.reading = Reading.KeepAlive
        if (!shouldReadFirstTFn()) {
            this.tryKeepAlive(cx, logTVal, shouldReadFirstTFn)
        }
    } else if (msg1.expectContinue && (kmCompareValues(msg1.head.version, Version.HTTP_10) > 0)) {
        val h1MaxHeaderSize = null
        // Note: remove this when we land h1MaxHeaderSize support
        this.state.reading = Reading.Continue(Decoder.new(msg1.decode, this.state.h1MaxHeaders, h1MaxHeaderSize))
        wants = wants.add(Wants.EXPECT)
    } else {
        val h1MaxHeaderSize1 = null
        // Note: remove this when we land h1MaxHeaderSize support
        this.state.reading = Reading.Body(Decoder.new(msg1.decode, this.state.h1MaxHeaders, h1MaxHeaderSize1))
    }
    this.state.allowTrailerFields = (msg1.head.headers.get(TE)?.let({ teHeader -> teHeader == "trailers" }) == true)
    return Poll.Ready(Result.Ok(Triple(msg1.head, msg1.decode, wants)))
}

public fun <Incoming, Outgoing, I, B, T, Z> Conn<I, B, T>.onReadHeadError(e: Error, encodeTFn: (Encode<Outgoing>, Vec<UByte, Global>) -> io.github.kotlinmania.ramahttpcore.error.Result<Encoder>, onErrorTFn: (Error) -> MessageHead<Outgoing>?, shouldErrorOnParseEofTFn: () -> Boolean, shouldReadFirstTFn: () -> Boolean, defaultOutgoingFn: () -> Outgoing): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Z>?> where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    // If we are currently waiting on a message, then an empty
    // message should be reported as an error. If not, it is just
    // the connection closing gracefully.
    val mustError = this.shouldErrorOnEof(shouldErrorOnParseEofTFn)
    this.closeRead()
    this.io.consumeLeadingLines()
    val wasMidParse = e.isParse() || !this.io.readBuf().isEmpty()
    return if (wasMidParse || mustError) {
        // We check if the buf contains the h2 Preface
        debug("parse error ({}) with {} bytes", e, this.io.readBuf().size)
        run {
            val matchVal = this.onParseError(e, encodeTFn, onErrorTFn, shouldReadFirstTFn, defaultOutgoingFn)
            when (matchVal) { is Result.Ok<*, *> -> {
                Poll.Pending
            }; is Result.Err<*, *> -> {
                val e1 = matchVal.errValue()
                Poll.Ready(Result.Err(e1))
            } }
        }
    } else {
        debug("read eof")
        this.closeWrite()
        Poll.Ready(null)
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.pollReadBody(cx: Context, logTVal: String = "", shouldReadFirstTFn: () -> Boolean): Poll<Result<Frame<Bytes>, io.github.kotlinmania.rustlang.core.io.error.Error>?> where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(this.canReadBody())
    val (reading1, ret) =
        when (val matchVal = this.state.reading) {
            is Reading.Body -> {
                val (decoder) = matchVal
                run {
                    val matchVal1 = io.github.kotlinmania.ramahttpcore.h2.ready(decoder.decode(cx, this.io))
                    when (matchVal1) { is Result.Ok<*, *> -> {
                        val frame = matchVal1.okValue()
                        if (frame.isData()) {
                            val slice = frame.dataRef().unwrapOrElse({ error("unreachable") })
                            val (reading, maybeFrame) =
                                if (decoder.isEof()) {
                                    debug("incoming body completed")
                                    Pair(Reading.KeepAlive, if (!slice.isEmpty()) {
                                        Result.Ok(frame)
                                    } else {
                                        null
                                    })
                                } else if (slice.isEmpty()) {
                                    error("incoming body unexpectedly ended")
                                    // This should be unreachable, since all 3 decoders
                                    // either set eof=true or return an Err when reading
                                    // an empty slice...
                                    Pair(Reading.Closed, null)
                                } else {
                                    return Poll.Ready(Result.Ok(frame))
                                }
                            Pair(reading, Poll.Ready(maybeFrame))
                        } else if (frame.isTrailers()) {
                            Pair(Reading.Closed, Poll.Ready(Result.Ok(frame)))
                        } else {
                            trace("discarding unknown frame")
                            Pair(Reading.Closed, Poll.Ready(null))
                        }
                    }; is Result.Err<*, *> -> {
                        val e = matchVal1.errValue()
                        debug("incoming body decode error: {}", e)
                        Pair(Reading.Closed, Poll.Ready(Result.Err(e)))
                    } }
                }
            }
            is Reading.Continue -> {
                val (decoder1) = matchVal
                // Write the 100 Continue if not already responded...
                if (
                    when (this.state.writing) {
                        Writing.Init -> true
                        else -> false
                    }
                ) {
                    trace("automatically sending 100 Continue")
                    val cont = "HTTP/1.1 100 Continue\r\n\r\n".encodeToByteArray()
                    this.io.headersBuf().extendFromSlice(cont)
                }
                // And now recurse once in the Reading.Body state...
                this.state.reading = Reading.Body(decoder1.clone())
                return this.pollReadBody(cx, logTVal, shouldReadFirstTFn)
            }
            Reading.Closed, Reading.KeepAlive, Reading.Init -> {
                error("poll_read_body invalid state: ${this.state.reading}")
            }
        }
    this.state.reading = reading1
    this.tryKeepAlive(cx, logTVal, shouldReadFirstTFn)
    return ret
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.wantsReadAgain(): Boolean where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    val ret = this.state.notifyRead
    this.state.notifyRead = false
    return ret
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.pollReadKeepAlive(cx: Context, isClientTFn: () -> Boolean, shouldErrorOnParseEofTFn: () -> Boolean): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(!this.canReadHead() && !this.canReadBody())
    return if (this.isReadClosed()) {
        Poll.Pending
    } else if (this.isMidMessage()) {
        this.midMessageDetectEof(cx)
    } else {
        this.requireEmptyRead(cx, isClientTFn, shouldErrorOnParseEofTFn)
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.isMidMessage(): Boolean where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> =
    !run {
        val matchVal = Pair(this.state.reading, this.state.writing)
        when {
            matchVal.first == Reading.Init && matchVal.second == Writing.Init -> true
            else -> false
        }
    }

// This will check to make sure the io object read is empty.
//
// This should only be called for Clients wanting to enter the idle
// state.
public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.requireEmptyRead(cx: Context, isClientTFn: () -> Boolean, shouldErrorOnParseEofTFn: () -> Boolean): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(!this.canReadHead() && !this.canReadBody() && !this.isReadClosed())
    check(!this.isMidMessage())
    check(isClientTFn())
    if (!this.io.readBuf().isEmpty()) {
        debug("received an unexpected {} bytes", this.io.readBuf().size)
        return Poll.Ready(Result.Err(Error.newUnexpectedMessage()))
    }
    val numRead = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(this.forceIoRead(cx)).mapErr({ Error.newIo(it) })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
    if (numRead == 0) {
        val ret =
            if (this.shouldErrorOnEof(shouldErrorOnParseEofTFn)) {
                trace("found unexpected EOF on busy connection: {:?}", this.state)
                Poll.Ready(Result.Err(Error.newIncomplete()))
            } else {
                trace("found EOF on idle connection, closing")
                Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            }
        // order is important: shouldError needs state BEFORE closeRead
        this.state.closeRead()
        return ret
    }
    debug("received unexpected {} bytes on an idle connection", numRead)
    return Poll.Ready(Result.Err(Error.newUnexpectedMessage()))
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.midMessageDetectEof(cx: Context): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(!this.canReadHead() && !this.canReadBody() && !this.isReadClosed())
    check(this.isMidMessage())
    if (this.state.allowHalfClose || !this.io.readBuf().isEmpty()) {
        return Poll.Pending
    }
    val numRead = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(this.forceIoRead(cx)).mapErr({ Error.newIo(it) })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
    return if (numRead == 0) {
        trace("found unexpected EOF on busy connection: {:?}", this.state)
        this.state.closeRead()
        Poll.Ready(Result.Err(Error.newIncomplete()))
    } else {
        Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.forceIoRead(cx: Context): Poll<Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error>> where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(!this.state.isReadClosed())
    val result = io.github.kotlinmania.ramahttpcore.h2.ready(this.io.pollReadFromIo(cx))
    return Poll.Ready(result.mapErr({ e ->
        trace("force_io_read; io error: {e:?}")
        this.state.close()
        e
    }))
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.maybeNotify(cx: Context) where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    // its possible that we returned NotReady from poll() without having
    // exhausted the underlying Io. We would have done this when we
    // determined we couldn't keep reading until we knew how writing
    // would finish.
    when (this.state.reading) {
        is Reading.Continue -> {
            return
        }
        is Reading.Body -> {
            return
        }
        Reading.KeepAlive -> {
            return
        }
        Reading.Closed -> {
            return
        }
        Reading.Init -> Unit
    }
    when (this.state.writing) {
        is Writing.Body -> {
            return
        }
        Writing.Init, Writing.KeepAlive, Writing.Closed -> Unit
    }
    if (!this.io.isReadBlocked()) {
        if (this.io.readBuf().isEmpty()) {
            run {
                val matchVal2 = this.io.pollReadFromIo(cx)
                when {
                    matchVal2 is Poll.Ready && matchVal2.value is Result.Ok -> {
                        val n = matchVal2.value.okValue()
                        if (n == 0) {
                            trace("maybe_notify; read eof")
                            if (this.state.isIdle()) {
                                this.state.close()
                            } else {
                                this.closeRead()
                            }
                            return
                        }
                    }
                    matchVal2 == Poll.Pending -> {
                        trace("maybe_notify; read_from_io blocked")
                        return
                    }
                    matchVal2 is Poll.Ready && matchVal2.value is Result.Err -> {
                        val e = matchVal2.value.errValue()
                        trace("maybe_notify; read_from_io error: {}", e)
                        this.state.close()
                        this.state.error = Error.newIo(e)
                    }
                    else -> error("unreachable")
                }
            }
        }
        this.state.notifyRead = true
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.tryKeepAlive(cx: Context, logTVal: String = "", shouldReadFirstTFn: () -> Boolean) where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.state.tryKeepAlive<Incoming, Outgoing, T>(logTVal, shouldReadFirstTFn)
    this.maybeNotify(cx)
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.canWriteHead(shouldReadFirstTFn: () -> Boolean): Boolean where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    if (
        !shouldReadFirstTFn() &&
            when (this.state.reading) {
                Reading.Closed -> true
                else -> false
            }
    ) {
        return false
    }
    return when (this.state.writing) {
        Writing.Init -> this.io.canHeadersBuf()
        is Writing.Body -> false
        Writing.KeepAlive -> false
        Writing.Closed -> false
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.canWriteBody(): Boolean where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> =
    when (this.state.writing) {
        is Writing.Body -> true
        Writing.Init, Writing.KeepAlive, Writing.Closed -> false
    }

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.canBufferBody(): Boolean where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> = this.io.canBuffer()

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.writeHead(head: MessageHead<Outgoing>, body: BodyLength?, encodeTFn: (Encode<Outgoing>, Vec<UByte, Global>) -> io.github.kotlinmania.ramahttpcore.error.Result<Encoder>, shouldReadFirstTFn: () -> Boolean, defaultOutgoingFn: () -> Outgoing) where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    when (val matchVal = this.encodeHead(head, body, encodeTFn, shouldReadFirstTFn, defaultOutgoingFn)) {
        null -> {}
        else -> {
            val encoder = matchVal
            this.state.writing = if (!encoder.isEof()) {
                Writing.Body(encoder)
            } else if (encoder.isLast()) {
                Writing.Closed
            } else {
                Writing.KeepAlive
            }
        }
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.encodeHead(head: MessageHead<Outgoing>, body: BodyLength?, encodeTFn: (Encode<Outgoing>, Vec<UByte, Global>) -> io.github.kotlinmania.ramahttpcore.error.Result<Encoder>, shouldReadFirstTFn: () -> Boolean, defaultOutgoingFn: () -> Outgoing): Encoder? where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(this.canWriteHead(shouldReadFirstTFn))
    if (!shouldReadFirstTFn()) {
        this.state.busy()
    }
    this.enforceVersion(head, defaultOutgoingFn)
    val buf = this.io.headersBuf()
    return run {
        val matchVal = encodeHeaders<Incoming, Outgoing, T>(Encode(head = EncodeHead(version = head.version, subject = head.subject, headers = head.headers, extensions = head.extensions), body = body, keepAlive = this.state.wantsKeepAlive(), reqMethod = this.state.method, titleCaseHeaders = this.state.titleCaseHeaders, dateHeader = this.state.dateHeader), buf, encodeTFn)
        when (matchVal) { is Result.Ok<*, *> -> {
            val encoder = matchVal.okValue()
            this.state.onInformational = head.extensions.get<OnInformational>()
            this.state.encodedRequestExtensions = head.extensions
            encoder
        }; is Result.Err<*, *> -> {
            val err = matchVal.errValue()
            this.state.error = err
            this.state.writing = Writing.Closed
            null
        } }
    }
}

// Fix keep-alive when Connection: keep-alive header is not present
public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.fixKeepAlive(head: MessageHead<Outgoing>, defaultOutgoingFn: () -> Outgoing) where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    val outgoingIsKeepAlive = (head.headers.get(Connection)?.let(::connectionKeepAlive) == true)
    if (!outgoingIsKeepAlive) {
        when (head.version) {
            // If response is version 1.0 and keep-alive is not present in the response,
            // disable keep-alive so the server closes the connection
            Version.HTTP_10 -> this.state.disableKeepAlive()
            // If response is version 1.1 and keep-alive is wanted, add
            // Connection: keep-alive header when not present
            Version.HTTP_11 -> {
                if (this.state.wantsKeepAlive()) {
                    head.headers.insert(Connection, HeaderValue.fromStatic("keep-alive"))
                }
            }
            else -> Unit
        }
    }
}

// If we know the remote speaks an older version, we try to fix up any messages
// to work with our older peer.
public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.enforceVersion(head: MessageHead<Outgoing>, defaultOutgoingFn: () -> Outgoing) where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    when (this.state.version) {
        Version.HTTP_10 -> {
            // Fixes response or connection when keep-alive header is not present
            this.fixKeepAlive(head, defaultOutgoingFn)
            // If the remote only knows HTTP/1.0, we should force ourselves
            // to do only speak HTTP/1.0 as well.
            head.version = Version.HTTP_10
        }
        Version.HTTP_11 -> {
            if (
                when (this.state.keepAlive.status()) {
                    KA.Disabled -> true
                    else -> false
                }
            ) {
                head.headers.insert(Connection, HeaderValue.fromStatic("close"))
            }
        }
        else -> Unit
    }
    // If the remote speaks HTTP/1.1, then it *should* be fine with
    // both HTTP/1.0 and HTTP/1.1 from us. So again, we just let
    // the user's headers be.
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.writeBody(chunk: B) where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(this.canWriteBody() && this.canBufferBody())
    // empty chunks should be discarded at Dispatcher level
    check(chunk.remaining() != 0)
    val state =
        when (val matchVal = this.state.writing) {
            is Writing.Body -> {
                val (encoder) = matchVal
                this.io.buffer(encoder.encode(chunk))
                if (!encoder.isEof()) {
                    return
                }
                if (encoder.isLast()) {
                    Writing.Closed
                } else {
                    Writing.KeepAlive
                }
            }
            else -> error("write_body invalid state: ${this.state.writing}")
        }
    this.state.writing = state
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.writeTrailers(trailers: HeaderMap, isServerTFn: () -> Boolean) where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    if (isServerTFn() && !this.state.allowTrailerFields) {
        debug("trailers not allowed to be sent")
        return
    }
    check(this.canWriteBody() && this.canBufferBody())
    when (val matchVal = this.state.writing) {
        is Writing.Body -> {
            val (encoder) = matchVal
            when (val matchVal1 = encoder.encodeTrailers(trailers, this.state.titleCaseHeaders)) {
                null -> {}
                else -> {
                    val encBuf = matchVal1
                    this.io.buffer(encBuf)
                    this.state.writing = if (encoder.isLast() || encoder.isCloseDelimited()) {
                        Writing.Closed
                    } else {
                        Writing.KeepAlive
                    }
                }
            }
        }
        Writing.Closed, Writing.KeepAlive, Writing.Init -> {
            error("write_trailers invalid state: ${this.state.writing}")
        }
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.writeBodyAndEnd(chunk: B) where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(this.canWriteBody() && this.canBufferBody())
    // empty chunks should be discarded at Dispatcher level
    check(chunk.remaining() != 0)
    val state =
        when (val matchVal = this.state.writing) {
            is Writing.Body -> {
                val (encoder) = matchVal
                val canKeepAlive = encoder.encodeAndEnd(chunk, this.io.writeBuf())
                if (canKeepAlive) {
                    Writing.KeepAlive
                } else {
                    Writing.Closed
                }
            }
            Writing.Closed, Writing.KeepAlive, Writing.Init -> {
                error("write_body invalid state: ${this.state.writing}")
            }
        }
    this.state.writing = state
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.endBody(): io.github.kotlinmania.ramahttpcore.error.Result<Unit> where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    check(this.canWriteBody())
    val encoder = when (val tryVariant = this.state.writing) { is Writing.Body -> tryVariant.value; else -> return Result.Ok<Unit, Error>(Unit) }
    // end of stream, that means we should try to eof
    return run {
        val matchVal = encoder.end()
        when (matchVal) { is Result.Ok<*, *> -> {
            val end = matchVal.okValue()
            if (end != null) {
                val end1 = end
                this.io.buffer(end1)
            }
            this.state.writing = if (encoder.isLast() || encoder.isCloseDelimited()) {
                Writing.Closed
            } else {
                Writing.KeepAlive
            }
            Result.Ok<Unit, Error>(Unit)
        }; is Result.Err<*, *> -> {
            val notEof = matchVal.errValue()
            this.state.writing = Writing.Closed
            Result.Err<Unit, Error>(Error.newBodyWriteAborted().with(notEof))
        } }
    }
}

// When we get a parse error, depending on what side we are, we might be able
// to write a response before closing the connection.
//
// - Client: there is nothing we can do
// - Server: if Response hasn't been written yet, we can send a 4xx response
public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.onParseError(err: Error, encodeTFn: (Encode<Outgoing>, Vec<UByte, Global>) -> io.github.kotlinmania.ramahttpcore.error.Result<Encoder>, onErrorTFn: (Error) -> MessageHead<Outgoing>?, shouldReadFirstTFn: () -> Boolean, defaultOutgoingFn: () -> Outgoing): io.github.kotlinmania.ramahttpcore.error.Result<Unit> where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    if (
        when (this.state.writing) {
            Writing.Init -> true
            else -> false
        }
    ) {
        if (this.hasH2Prefix()) {
            return Result.Err<Unit, Error>(Error.newVersionH2())
        }
        when (val matchVal = onErrorTFn(err)) {
            null -> {}
            else -> {
                val msg = matchVal
                this.writeHead(msg, null, encodeTFn, shouldReadFirstTFn, defaultOutgoingFn)
                this.state.error = err
                return Result.Ok<Unit, Error>(Unit)
            }
        }
    }
    // fallback is pass the error back up
    return Result.Err<Unit, Error>(err)
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.pollFlush(cx: Context, logTVal: String = "", shouldReadFirstTFn: () -> Boolean): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(Pin.new(this.io).pollFlush(cx, logTVal))) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
    }
    this.tryKeepAlive(cx, logTVal, shouldReadFirstTFn)
    trace("flushed({}): {:?}", logTVal, this.state)
    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.pollShutdown(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> =
    run {
        val matchVal = io.github.kotlinmania.ramahttpcore.h2.ready(Pin.new(this.io.ioMut()).pollShutdown(cx))
        when (matchVal) { is Result.Ok<*, *> -> {
            trace("shut down IO complete")
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }; is Result.Err<*, *> -> {
            val e = matchVal.errValue()
            debug("error shutting down IO: {}", e)
            Poll.Ready(Result.Err(e))
        } }
    }

/**
 * If the read side can be cheaply drained, do so. Otherwise, close.
 */
public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.pollDrainOrCloseRead(cx: Context, logTVal: String = "", shouldReadFirstTFn: () -> Boolean) where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    when (val matchVal = this.state.reading) {
        is Reading.Continue -> {
            val (decoder) = matchVal
            // skip sending the 100-continue
            // just move forward to a read, in case a tiny body was included
            this.state.reading = Reading.Body(decoder.clone())
        }
        else -> {}
    }
    this.pollReadBody(cx, logTVal, shouldReadFirstTFn)
    // If still in Reading.Body, just give up
    when (this.state.reading) {
        Reading.Init, Reading.KeepAlive -> {
            trace("body drained")
        }
        else -> this.closeRead()
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.closeRead() where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.state.closeRead()
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.closeWrite() where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    this.state.closeWrite()
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.disableKeepAlive() where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    if (this.state.isIdle()) {
        trace("disable_keep_alive; closing idle connection")
        this.state.close()
    } else {
        trace("disable_keep_alive; in-progress connection")
        this.state.disableKeepAlive()
    }
}

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.takeError(): io.github.kotlinmania.ramahttpcore.error.Result<Unit> where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> =
    when (val matchVal = this.state.error.also { this.state.error = null }) {
        null -> {
            Result.Ok<Unit, Error>(Unit)
        }
        else -> {
            val err = matchVal
            Result.Err<Unit, Error>(err)
        }
    }

public fun <Incoming, Outgoing, I, B, T> Conn<I, B, T>.onUpgrade(logTVal: String = ""): OnUpgrade where I : AsyncRead, I : AsyncWrite, I : ExtensionsMut, B : Buf, T : Http1Transaction<Incoming, Outgoing> {
    trace("{}: prepare possible HTTP upgrade", logTVal)
    return this.state.prepareUpgrade()
}

public fun <I, B : Buf, T> Conn<I, B, T>.fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
    run {
        debugStructNew(f, "Conn")
            .field("state", this.state)
            .field("io", this.io)
            .finish()
        Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
    }

public open class State internal constructor(
    public var allowHalfClose: Boolean,
    /**
     * If an error occurs when there wasn't a direct way to return it
     * back to the user, this is set.
     */
    public var error: Error?,
    /**
     * Current keep-alive status.
     */
    public var keepAlive: KA,
    /**
     * If mid-message, the HTTP Method that started it.
     *
     * This is used to know things such as if the message can include
     * a body or not.
     */
    public var method: Method?,
    public var h1ParserConfig: ParserConfig,
    public var h1MaxHeaders: Int?,
    public var h1HeaderReadTimeout: Duration?,
    h1HeaderReadTimeoutFutCtorArg: Pin<Sleep>?,
    public var h1HeaderReadTimeoutRunning: Boolean,
    public var dateHeader: Boolean,
    public var titleCaseHeaders: Boolean,
    public var h09Responses: Boolean,
    /**
     * If set, called with each 1xx informational response received for
     * the current request. MUST be unset after a non-1xx response is
     * received.
     */
    public var onInformational: OnInformational?,
    /**
     * Set to true when the Dispatcher should poll read operations
     * again. See the `maybeNotify` method for more.
     */
    public var notifyRead: Boolean,
    /**
     * State of allowed reads
     */
    public var reading: Reading,
    /**
     * State of allowed writes
     */
    public var writing: Writing,
    /**
     * Last known request extensions encoded
     */
    public var encodedRequestExtensions: Extensions?,
    /**
     * An expected pending HTTP upgrade.
     */
    public var upgrade: Pending?,
    /**
     * Either HTTP/1.0 or 1.1 connection
     */
    public var version: Version,
    /**
     * Flag to track if trailer fields are allowed to be sent
     */
    public var allowTrailerFields: Boolean,
) {
    public var h1HeaderReadTimeoutFut: Pin<Sleep>? = h1HeaderReadTimeoutFutCtorArg
        internal set

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> {
        val builder = debugStructNew(f, "State")
        builder.field("reading", this.reading).field("writing", this.writing).field("keep_alive", this.keepAlive)
        // Only show error field if it's interesting...
        when (val matchVal = this.error) {
            null -> {}
            else -> {
                val error = matchVal
                builder.field("error", error)
            }
        }
        if (this.allowHalfClose) {
            builder.field("allow_half_close", true)
        }
        // Purposefully leaving off other fields..
        return run {
            builder.finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }
    }

    public open fun close() {
        trace("State::close()")
        this.reading = Reading.Closed
        this.writing = Writing.Closed
        this.keepAlive.disable()
    }

    public open fun closeRead() {
        trace("State::close_read()")
        this.reading = Reading.Closed
        this.keepAlive.disable()
    }

    public open fun closeWrite() {
        trace("State::close_write()")
        this.writing = Writing.Closed
        this.keepAlive.disable()
    }

    public open fun wantsKeepAlive(): Boolean =
        !when (this.keepAlive.status()) {
            KA.Disabled -> true
            else -> false
        }

    public open fun <Incoming, Outgoing, T : Http1Transaction<Incoming, Outgoing>> tryKeepAlive(logTVal: String = "", shouldReadFirstTFn: () -> Boolean) {
        run {
            val matchVal = Pair(this.reading, this.writing)
            when {
                matchVal.first == Reading.KeepAlive && matchVal.second == Writing.KeepAlive -> {
                    if (
                        when (this.keepAlive.status()) {
                            KA.Busy -> true
                            else -> false
                        }
                    ) {
                        this.idle<Incoming, Outgoing, T>(shouldReadFirstTFn)
                    } else {
                        trace("try_keep_alive({}): could keep-alive, but status = {:?}", logTVal, this.keepAlive)
                        this.close()
                    }
                }
                matchVal.first == Reading.Closed && matchVal.second == Writing.KeepAlive -> {
                    this.close()
                }
                matchVal.first == Reading.KeepAlive && matchVal.second == Writing.Closed -> {
                    this.close()
                }
                else -> Unit
            }
        }
    }

    public open fun disableKeepAlive() {
        this.keepAlive.disable()
    }

    public open fun busy() {
        if (
            when (this.keepAlive.status()) {
                KA.Disabled -> true
                else -> false
            }
        ) {
            return
        }
        this.keepAlive.busy()
    }

    public open fun <Incoming, Outgoing, T : Http1Transaction<Incoming, Outgoing>> idle(shouldReadFirstTFn: () -> Boolean) {
        check(!this.isIdle()) { "State::idle() called while idle" }
        this.method = null
        this.keepAlive.idle()
        if (!this.isIdle()) {
            this.close()
            return
        }
        this.reading = Reading.Init
        this.writing = Writing.Init
        // !T.shouldReadFirst() means Client.
        //
        // If Client connection has just gone idle, the Dispatcher
        // should try the poll loop one more time, so as to poll the
        // pending requests stream.
        if (!shouldReadFirstTFn()) {
            this.notifyRead = true
        }
        if (this.h1HeaderReadTimeout != null) {
            // Next read will start and poll the header read timeout,
            // so we can close the connection if another header isn't
            // received in a timely manner.
            this.notifyRead = true
        }
    }

    public open fun isIdle(): Boolean =
        when (this.keepAlive.status()) {
            KA.Idle -> true
            else -> false
        }

    public open fun isReadClosed(): Boolean =
        when (this.reading) {
            Reading.Closed -> true
            else -> false
        }

    public open fun isWriteClosed(): Boolean =
        when (this.writing) {
            Writing.Closed -> true
            else -> false
        }

    public open fun prepareUpgrade(): OnUpgrade {
        val (tx, rx) = pending()
        this.upgrade = tx
        return rx
    }

    public companion object {
        public operator fun invoke(
            allowHalfClose: Boolean,
            error: Error?,
            keepAlive: KA,
            method: Method?,
            h1ParserConfig: ParserConfig,
            h1MaxHeaders: Int?,
            h1HeaderReadTimeout: Duration?,
            h1HeaderReadTimeoutFut: Pin<Sleep>?,
            h1HeaderReadTimeoutRunning: Boolean,
            dateHeader: Boolean,
            titleCaseHeaders: Boolean,
            h09Responses: Boolean,
            onInformational: OnInformational?,
            notifyRead: Boolean,
            reading: Reading,
            writing: Writing,
            encodedRequestExtensions: Extensions?,
            upgrade: Pending?,
            version: Version,
            allowTrailerFields: Boolean,
        ): State = State(
            allowHalfClose = allowHalfClose,
            error = error,
            keepAlive = keepAlive,
            method = method,
            h1ParserConfig = h1ParserConfig,
            h1MaxHeaders = h1MaxHeaders,
            h1HeaderReadTimeout = h1HeaderReadTimeout,
            h1HeaderReadTimeoutFutCtorArg = h1HeaderReadTimeoutFut,
            h1HeaderReadTimeoutRunning = h1HeaderReadTimeoutRunning,
            dateHeader = dateHeader,
            titleCaseHeaders = titleCaseHeaders,
            h09Responses = h09Responses,
            onInformational = onInformational,
            notifyRead = notifyRead,
            reading = reading,
            writing = writing,
            encodedRequestExtensions = encodedRequestExtensions,
            upgrade = upgrade,
            version = version,
            allowTrailerFields = allowTrailerFields,
        )
    }
}

public sealed class Reading {
    public data object Init : Reading()
    public data class Continue(
        public var value: Decoder,
    ) : Reading()
    public data class Body(
        public var value: Decoder,
    ) : Reading()
    public data object KeepAlive : Reading()
    public data object Closed : Reading()
}

public sealed class Writing {
    public data object Init : Writing()
    public data class Body(
        public var value: Encoder,
    ) : Writing()
    public data object KeepAlive : Writing()
    public data object Closed : Writing()

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        when (this) {
            Writing.Init -> run {
                f.append("Init")
                Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
            }
            is Writing.Body -> {
                val (enc) = this
                run {
                    debugTupleNew(f, "Body").field(enc).finish()
                    Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
                }
            }
            Writing.KeepAlive -> run {
                f.append("KeepAlive")
                Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
            }
            Writing.Closed -> run {
                f.append("Closed")
                Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
            }
        }
}

public sealed class KA : BitAndAssign<Boolean> {
    public data object Idle : KA()
    public data object Busy : KA()
    public data object Disabled : KA()

    private fun kmDiscriminant(): Int =
        when (this) {
            Idle -> 0
            Busy -> 1
            Disabled -> 2
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()

    public override fun bitandAssign(rhs: Boolean) {
        var selfMut = this
        if (!rhs) {
            trace("remote disabling keep-alive")
            selfMut = KA.Disabled
        }
    }

    public open fun idle() {
        var selfMut = this
        selfMut = KA.Idle
    }

    public open fun busy() {
        var selfMut = this
        selfMut = KA.Busy
    }

    public open fun disable() {
        var selfMut = this
        selfMut = KA.Disabled
    }

    public open fun status(): KA = this
}
