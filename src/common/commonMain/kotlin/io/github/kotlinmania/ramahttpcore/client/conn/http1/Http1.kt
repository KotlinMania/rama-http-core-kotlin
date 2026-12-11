// port-lint: source client/conn/http1.rs
package io.github.kotlinmania.ramahttpcore.client.conn.http1

import io.github.kotlinmania.httparse.ParserConfig
import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.error.BoxError
import io.github.kotlinmania.ramacore.error.OpaqueError
import io.github.kotlinmania.ramahttp.StreamingBody
import io.github.kotlinmania.ramahttp.io.Upgraded
import io.github.kotlinmania.ramahttpcore.client.dispatch.Sender
import io.github.kotlinmania.ramahttpcore.client.dispatch.TrySendError
import io.github.kotlinmania.ramahttpcore.client.dispatch.channel
import io.github.kotlinmania.ramahttpcore.proto.Dispatched
import io.github.kotlinmania.ramahttpcore.proto.h1.ClientTransaction
import io.github.kotlinmania.ramahttpcore.proto.h1.conn.Conn
import io.github.kotlinmania.ramahttpcore.proto.h1.dispatch.Client
import io.github.kotlinmania.ramahttpcore.proto.h2.client.new
import io.github.kotlinmania.ramahttptypes.Request
import io.github.kotlinmania.ramahttptypes.Response
import io.github.kotlinmania.ramautils.macros.generateSetAndWith
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.std.future.pollFn
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.ramahttpcore.body.incoming.Incoming as IncomingBody

// HTTP/1 client connections

public typealias Dispatcher<T, B> = io.github.kotlinmania.ramahttpcore.proto.h1.dispatch.Dispatcher<Client<B>, B, T, ClientTransaction>

/**
 * The sender side of an established connection.
 */
public open class SendRequest<B> internal constructor(
    dispatchCtorArg: Sender<Request<B>, Response<IncomingBody>>,
) {
    public var dispatch: Sender<Request<B>, Response<IncomingBody>> = dispatchCtorArg
        internal set

    // ===== impl SendRequest

    /**
     * Polls to determine whether this sender can be used yet for a request.
     *
     * If the associated connection is closed, this returns an Error.
     */
    public open fun pollReady(cx: Context): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> = this.dispatch.pollReady(cx)

    /**
     * Waits until the dispatcher is ready
     *
     * If the associated connection is closed, this returns an Error.
     */
    public open fun ready(): io.github.kotlinmania.ramahttpcore.error.Result<Unit> = pollFn({ cx: Context -> this.pollReady(cx) })

    /**
     * Checks if the connection is currently ready to send a request.
     *
     * # Note
     *
     * This is mostly a hint. Due to inherent latency of networks, it is
     * possible that even after checking this is ready, sending a request
     * may still fail because the connection was closed in the meantime.
     */
    public open fun isReady(): Boolean = this.dispatch.isReady()

    /**
     * Checks if the connection side has been closed.
     */
    public open fun isClosed(): Boolean = this.dispatch.isClosed()

    public open fun fmt(f: StringBuilder): Result<Unit, Error> =
        run {
            debugStructNew(f, "SendRequest").finish()
            Result.Ok<Unit, Error>(Unit)
        }

    public companion object {
        public operator fun <B> invoke(
            dispatch: Sender<Request<B>, Response<IncomingBody>>,
        ): SendRequest<B> = SendRequest<B>(
            dispatchCtorArg = dispatch,
        )
    }
}

/**
 * Deconstructed parts of a `Connection`.
 *
 * This allows taking apart a `Connection` at a later time, in order to
 * reclaim the IO object, and additional related pieces.
 */
public open class Parts<T>(
    /**
     * The original IO object used in the handshake.
     */
    public var io: T,
    /**
     * A buffer of bytes that have been read but not processed as HTTP.
     *
     * For instance, if the `Connection` is used for an HTTP upgrade request,
     * it is possible the server sent back the first bytes of the new protocol
     * along with the response upgrade.
     *
     * You will want to check for any existing bytes if you plan to continue
     * communicating on the IO object.
     */
    public var readBuf: Bytes,
) {
    override fun toString(): String = "Parts(io=$io, readBuf=$readBuf)"

    public companion object
}

/**
 * A future that processes all HTTP state for the IO object.
 *
 * In most cases, this should just be spawned into an executor, so that it
 * can process incoming and outgoing messages, notice hangups, and the like.
 *
 * Instances of this type are typically created via the [handshake] function
 */
public open class Connection<T, B> internal constructor(
    innerCtorArg: Dispatcher<T, B>,
) where T : AsyncRead, T : AsyncWrite, B : StreamingBody {
    public var inner: Dispatcher<T, B> = innerCtorArg
        internal set

    // ===== impl Connection

    /**
     * Enable this connection to support higher-level HTTP upgrades.
     *
     * See [the `upgrade` module](upgrade) for more.
     */
    public open fun withUpgrades(): UpgradeableConnection<T, B> = UpgradeableConnection(inner = this)

    public open fun fmt(f: StringBuilder): Result<Unit, Error> =
        run {
            debugStructNew(f, "Connection").finish()
            Result.Ok<Unit, Error>(Unit)
        }

    public companion object {
        public operator fun <T, B> invoke(
            inner: Dispatcher<T, B>,
        ): Connection<T, B> where T : AsyncRead, T : AsyncWrite, B : StreamingBody = Connection<T, B>(
            innerCtorArg = inner,
        )
    }
}

/**
 * Return the inner IO object, and additional information.
 *
 * Only works for HTTP/1 connections. HTTP/2 connections will panic.
 */
public fun <T, B> Connection<T, B>.intoParts(): Parts<T> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : StreamingBody {
    val (io, readBuf, _) = this.inner.intoInner()
    return Parts(io = io, readBuf = readBuf)
}

/**
 * Poll the connection for completion, but without calling `shutdown`
 * on the underlying IO.
 *
 * This is useful to allow running a connection while doing an HTTP
 * upgrade. Once the upgrade is completed, the connection would be "done",
 * but it is not desired to actually shutdown the IO object. Instead you
 * would take it back using `intoParts`.
 *
 * Use [`pollFn`](https://docs.rs/futures/0.1.25/futures/future/fn.pollFn.html)
 * and [`tryReady`](https://docs.rs/futures/0.1.25/futures/macro.tryReady.html)
 * to work with this function; or use the `withoutShutdown` wrapper.
 */
public fun <T, B> Connection<T, B>.pollWithoutShutdown(cx: Context): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : StreamingBody = this.inner.pollWithoutShutdown(cx)

/**
 * Prevent shutdown of the underlying IO object at the end of service the request,
 * instead run `intoParts`. This is a convenience wrapper over `pollWithoutShutdown`.
 */
public fun <T, B> Connection<T, B>.withoutShutdown(newParseInternalErrorFn: () -> Error): io.github.kotlinmania.ramahttpcore.error.Result<Parts<T>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : StreamingBody {
    var thisRef: Connection<T, B>? = this
    return pollFn(closure@{ cx: Context ->
        when (val matchVal = thisRef) {
            null -> {
                Poll.Ready(Result.Err(newParseInternalErrorFn().withDisplay("h1 client connection w/o shutdown: poll: inner connection already taken: poll after ready?")))
            }
            else -> {
                val conn = matchVal
                when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(conn.pollWithoutShutdown(cx))) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return@closure Result.Err(tryResult.errValue())
                }
                val conn1 = (thisRef.also { thisRef = null } ?: error("inner h1 connection for without shutdown was Some above"))
                Poll.Ready(Result.Ok<Parts<T>, Error>(conn1.intoParts()))
            }
        }
    })
}

/**
 * A builder to configure an HTTP connection.
 *
 * After setting options, the builder is used to create a handshake future.
 *
 * **Note**: The default values of options are *not considered stable*. They
 * are subject to change at any time.
 */
public open class Builder(
    public var h09Responses: Boolean,
    public var h1ParserConfig: ParserConfig,
    public var h1Writev: Boolean?,
    public var h1TitleCaseHeaders: Boolean,
    public var h1MaxHeaders: Int?,
    public var h1ReadBufExactSize: Int?,
    public var h1MaxBufSize: Int?,
) {
    public open fun clone(): Builder = Builder(h09Responses, h1ParserConfig, h1Writev, h1TitleCaseHeaders, h1MaxHeaders, h1ReadBufExactSize, h1MaxBufSize)

    override fun toString(): String = "Builder(h09Responses=$h09Responses, h1ParserConfig=$h1ParserConfig, h1Writev=$h1Writev, h1TitleCaseHeaders=$h1TitleCaseHeaders, h1MaxHeaders=$h1MaxHeaders, h1ReadBufExactSize=$h1ReadBufExactSize, h1MaxBufSize=$h1MaxBufSize)"

    init {
        generateSetAndWith(doc, " Set whether HTTP/0.9 responses should be tolerated.", doc, "", doc, " Default is `false`.", http09Responses, this, enabled, Builder, this, h09Responses, enabled, this)
    }

    init {
        generateSetAndWith(doc, " Set whether HTTP/1 connections will accept spaces between header names", doc, " and the colon that follow them in responses.", doc, "", doc, " You probably don't need this, here is what [RFC 7230 Section 3.2.4.] has", doc, " to say about it:", doc, "", doc, " > No whitespace is allowed between the header field-name and colon. In", doc, " > the past, differences in the handling of such whitespace have led to", doc, " > security vulnerabilities in request routing and response handling. A", doc, " > server MUST reject any received request message that contains", doc, " > whitespace between a header field-name and colon with a response code", doc, " > of 400 (Bad Request). A proxy MUST remove any such whitespace from a", doc, " > response message before forwarding the message downstream.", doc, "", doc, " Default is `false`.", doc, "", doc, " [RFC 7230 Section 3.2.4.]: https://tools.ietf.org/html/rfc7230#section-3.2.4", allowSpacesAfterHeaderNameInResponses, this, enabled, Builder, this, h1ParserConfig, allowSpacesAfterHeaderNameInResponses, enabled, this)
    }

    init {
        generateSetAndWith(doc, " Set whether HTTP/1 connections will accept obsolete line folding for", doc, " header values.", doc, "", doc, " Newline codepoints (`\\r` and `\\n`) will be transformed to spaces when", doc, " parsing.", doc, "", doc, " You probably don't need this, here is what [RFC 7230 Section 3.2.4.] has", doc, " to say about it:", doc, "", doc, " > A server that receives an obs-fold in a request message that is not", doc, " > within a message/http container MUST either reject the message by", doc, " > sending a 400 (Bad Request), preferably with a representation", doc, " > explaining that obsolete line folding is unacceptable, or replace", doc, " > each received obs-fold with one or more SP octets prior to", doc, " > interpreting the field value or forwarding the message downstream.", doc, "", doc, " > A proxy or gateway that receives an obs-fold in a response message", doc, " > that is not within a message/http container MUST either discard the", doc, " > message and replace it with a 502 (Bad Gateway) response, preferably", doc, " > with a representation explaining that unacceptable line folding was", doc, " > received, or replace each received obs-fold with one or more SP", doc, " > octets prior to interpreting the field value or forwarding the", doc, " > message downstream.", doc, "", doc, " > A user agent that receives an obs-fold in a response message that is", doc, " > not within a message/http container MUST replace each received", doc, " > obs-fold with one or more SP octets prior to interpreting the field", doc, " > value.", doc, "", doc, " Default is `false`.", doc, "", doc, " [RFC 7230 Section 3.2.4.]: https://tools.ietf.org/html/rfc7230#section-3.2.4", allowObsoleteMultilineHeadersInResponses, this, enabled, Builder, this, h1ParserConfig, allowObsoleteMultilineHeadersInResponses, enabled, this)
    }

    init {
        generateSetAndWith(doc, " Set whether HTTP/1 connections will silently ignored malformed header lines.", doc, "", doc, " If this is enabled and a header line does not start with a valid header", doc, " name, or does not include a colon at all, the line will be silently ignored", doc, " and no error will be reported.", doc, "", doc, " Default is `false`.", ignoreInvalidHeaders, this, enabled, Builder, this, h1ParserConfig, ignoreInvalidHeadersInResponses, enabled, this)
    }

    init {
        generateSetAndWith(doc, " Set whether HTTP/1 connections should try to use vectored writes,", doc, " or always flatten into a single buffer.", doc, "", doc, " Note that setting this to false may mean more copies of body data,", doc, " but may also improve performance when an IO transport doesn't", doc, " support vectored writes well, such as most TLS implementations.", doc, "", doc, " Setting this to true will force rama_http_core to use queued strategy", doc, " which may eliminate unnecessary cloning on some TLS backends", doc, "", doc, " Default is `auto`. In this mode rama_http_core will try to guess which", doc, " mode to use", writev, this, enabled, Builder, this, h1Writev, Some, enabled, this)
    }

    init {
        generateSetAndWith(doc, " Set whether HTTP/1 connections will write header names as title case at", doc, " the socket level.", doc, "", doc, " Default is `false`.", titleCaseHeaders, this, enabled, Builder, this, h1TitleCaseHeaders, enabled, this)
    }

    init {
        generateSetAndWith(doc, " Set the maximum number of headers.", doc, "", doc, " When a response is received, the parser will reserve a buffer to store headers for optimal", doc, " performance.", doc, "", doc, " If client receives more headers than the buffer size, the error \"message header too large\"", doc, " is returned.", doc, "", doc, " Note that headers is allocated on the stack by default, which has higher performance. After", doc, " setting this value, headers will be allocated in heap memory, that is, heap memory", doc, " allocation will occur for each response, and there will be a performance drop of about 5%.", doc, "", doc, " Default is 100.", maxHeaders, this, value, Builder, this, h1MaxHeaders, Some, value, this)
    }

    init {
        generateSetAndWith(doc, " Sets the exact size of the read buffer to *always* use.", doc, "", doc, " Note that setting this option unsets the `max_buf_size` option.", doc, "", doc, " Default is an adaptive read buffer.", readBufExactSize, this, sz, Option, Builder, this, h1ReadBufExactSize, sz, this, h1MaxBufSize, None, this)
    }

    init {
        generateSetAndWith(doc, " Set the maximum buffer size for the connection.", doc, "", doc, " Default is ~400kb.", doc, "", doc, " Note that setting this option unsets the `read_exact_buf_size` option.", doc, "", doc, " # Error", doc, "", doc, " The minimum value allowed is 8192. This method errors if the passed `max` is less than the minimum.", maxBufSize, this, max, Result, Builder, OpaqueError, max, proto, h1, MINIMUM_MAX_BUFFER_SIZE, Err, OpaqueError, fromDisplay, "the max_buf_size cannot be smaller than the minimum that h1 specifies.", this, h1MaxBufSize, Some, max, this, h1ReadBufExactSize, None, Ok, this)
    }

    /**
     * Constructs a connection with the configured options and IO.
     * See [`client.conn`](client.conn) for more.
     *
     * Note, if [Connection] is not `await`-ed, [SendRequest] will
     * do nothing.
     */
    public open fun <T, B> handshake(io: T): Future<io.github.kotlinmania.ramahttpcore.error.Result<Pair<SendRequest<B>, Connection<T, B>>>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : StreamingBody {
        val opts = this.clone()
        return run {
            trace("client handshake HTTP/1")
            val (tx, rx) = channel()
            val conn = Conn.new(io)
            conn.setH1ParserConfig(opts.h1ParserConfig)
            when (val matchVal = opts.h1Writev) {
                null -> {}
                else -> {
                    val writev = matchVal
                    if (writev) {
                        conn.setWriteStrategyQueue()
                    } else {
                        conn.setWriteStrategyFlatten()
                    }
                }
            }
            if (opts.h1TitleCaseHeaders) {
                conn.setTitleCaseHeaders()
            }
            when (val matchVal1 = opts.h1MaxHeaders) {
                null -> {}
                else -> {
                    val maxHeaders = matchVal1
                    conn.setHttp1MaxHeaders(maxHeaders)
                }
            }
            if (opts.h09Responses) {
                conn.setH09Responses()
            }
            when (val matchVal2 = opts.h1ReadBufExactSize) {
                null -> {}
                else -> {
                    val sz = matchVal2
                    conn.setReadBufExactSize(sz)
                }
            }
            when (val matchVal3 = opts.h1MaxBufSize) {
                null -> {}
                else -> {
                    val max = matchVal3
                    conn.setMaxBufSize(max)
                }
            }
            val cd = Client.new(rx)
            val proto = io.github.kotlinmania.ramahttpcore.proto.h1.dispatch.Dispatcher.new(cd, conn)
            Result.Ok(Pair(SendRequest(dispatch = tx), Connection(inner = proto)))
        }
    }

    public companion object {
        // ===== impl Builder
        public fun default(): Builder = Builder.new()

        /**
         * Creates a new connection builder.
         */
        public fun new(): Builder = Builder(h09Responses = false, h1Writev = null, h1ReadBufExactSize = null, h1ParserConfig = ParserConfig.default(), h1TitleCaseHeaders = false, h1MaxHeaders = null, h1MaxBufSize = null)
    }
}

/**
 * Returns a handshake future over some IO.
 *
 * This is a shortcut for `Builder.new().handshake(io)`.
 * See [`client.conn`](client.conn) for more.
 */
public fun <T, B> handshake(io: T): io.github.kotlinmania.ramahttpcore.error.Result<Pair<SendRequest<B>, Connection<T, B>>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : StreamingBody = Builder.new().handshake(io)

/**
 * Sends a `Request` on the associated connection.
 *
 * Returns a future that if successful, yields the `Response`.
 *
 * `req` must have a `Host` header.
 *
 * # Uri
 *
 * The `Uri` of the request is serialized as-is.
 *
 * - Usually you want origin-form (`/ path query`).
 * - For sending to an HTTP proxy, you want to send in absolute-form.
 *
 * This is however not enforced or validated and it is up to the user
 * of this method to ensure the `Uri` is correct for their intended purpose.
 */
public fun <B> SendRequest<B>.sendRequest(req: Request<B>, newCanceledErrorFn: () -> Error): Future<io.github.kotlinmania.ramahttpcore.error.Result<Response<IncomingBody>>> where B : StreamingBody {
    val sent = this.dispatch.send(req)
    return when (sent) { is Result.Ok<*, *> -> {
        val rx = sent.okValue()
        when {
            rx is Result.Ok && rx.okValue() is Result.Ok -> {
                val okValueVal = rx.okValue()
                val resp = okValueVal.okValue()
                Result.Ok(resp)
            }
            rx is Result.Ok && rx.okValue() is Result.Err -> {
                val okValueVal1 = rx.okValue()
                val err = okValueVal1.errValue()
                Result.Err(err)
            }
            // this is definite bug if it happens, but it shouldn't happen!
            rx is Result.Err -> error("dispatch dropped without returning error")
            else -> error("unreachable")
        }
    }; is Result.Err<*, *> -> {
        val req1 = sent.errValue()
        debug("connection was not ready")
        Result.Err(newCanceledErrorFn().with("connection was not ready"))
    } }
}

/**
 * Sends a `Request` on the associated connection.
 *
 * Returns a future that if successful, yields the `Response`.
 *
 * # Error
 *
 * If there was an error before trying to serialize the request to the
 * connection, the message will be returned as part of this error.
 */
public fun <B> SendRequest<B>.trySendRequest(req: Request<B>, newCanceledErrorFn: () -> Error): Future<Result<Response<IncomingBody>, TrySendError<Request<B>>>> where B : StreamingBody {
    val sent = this.dispatch.trySend(req)
    return when (sent) { is Result.Ok<*, *> -> {
        val rx = sent.okValue()
        when {
            rx is Result.Ok && rx.okValue() is Result.Ok -> {
                val okValueVal = rx.okValue()
                val res = okValueVal.okValue()
                Result.Ok(res)
            }
            rx is Result.Ok && rx.okValue() is Result.Err -> {
                val okValueVal1 = rx.okValue()
                val err = okValueVal1.errValue()
                Result.Err(err)
            }
            // this is definite bug if it happens, but it shouldn't happen!
            rx is Result.Err -> error("dispatch dropped without returning error")
            else -> error("unreachable")
        }
    }; is Result.Err<*, *> -> {
        val req1 = sent.errValue()
        debug("connection was not ready")
        val error = newCanceledErrorFn().with("connection was not ready")
        Result.Err(TrySendError(error = error, message = req1))
    } }
}

public fun <T, B> Connection<T, B>.poll(cx: Context): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : StreamingBody {
    return when (val matchVal = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(Pin.new(this.inner).poll(cx))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
        Dispatched.Shutdown -> Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        is Dispatched.Upgrade -> {
            val (pending) = matchVal
            // With no `Send` bound on `I`, we can't try to do
            // upgrades here. In case a user was trying to use
            // `upgrade` with this API, send a special
            // error letting them know about that.
            pending.manual()
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }
    }
}

// A future binding a connection with a Service with Upgrade support.
//
// This type is unnameable outside the crate.
public open class UpgradeableConnection<T, B> internal constructor(
    innerCtorArg: Connection<T, B>?,
) : Future<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where T : AsyncRead, T : AsyncWrite, B : StreamingBody {
    public var inner: Connection<T, B>? = innerCtorArg
        internal set

    public open fun poll(cx: Context, newParseInternalErrorFn: () -> Error): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> =
        Poll.Ready(when (val matchVal = this.inner) {
            null -> {
                Result.Err(newParseInternalErrorFn().withDisplay("h1 client upgradeable connection: poll: inner connection already taken: poll after ready?"))
            }
            else -> {
                val inner = matchVal
                run {
                    val matchVal1 = io.github.kotlinmania.ramahttpcore.h2.ready(Pin.new(inner.inner).poll(cx))
                    when {
                        matchVal1 is Result.Ok && matchVal1.okValue() == Dispatched.Shutdown -> Result.Ok<Unit, Any?>(Unit)
                        matchVal1 is Result.Ok && matchVal1.okValue() is Dispatched.Upgrade -> {
                            val okValueVal1 = matchVal1.okValue()
                            val (pending) = okValueVal1 as Dispatched.Upgrade
                            val inner1 = (this.inner.also { this.inner = null } ?: error("inner h1 connection for upgradeable connection was Some above"))
                            val structVal = inner1.intoParts()
                            val io = structVal.io
                            val readBuf = structVal.readBuf
                            pending.fulfill(Upgraded.new(io, readBuf))
                            Result.Ok<Unit, Any?>(Unit)
                        }
                        matchVal1 is Result.Err -> {
                            val e = matchVal1.errValue()
                            Result.Err(e)
                        }
                        else -> error("unreachable")
                    }
                }
            }
        })

    public companion object {
        public operator fun <T, B> invoke(
            inner: Connection<T, B>?,
        ): UpgradeableConnection<T, B> where T : AsyncRead, T : AsyncWrite, B : StreamingBody = UpgradeableConnection<T, B>(
            innerCtorArg = inner,
        )
    }
}
