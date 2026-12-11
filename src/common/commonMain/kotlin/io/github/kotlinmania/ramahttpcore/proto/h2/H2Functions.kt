package io.github.kotlinmania.ramahttpcore.proto.h2

import io.github.kotlinmania.ramacore.bytes.Buf
import io.github.kotlinmania.ramacore.error.BoxError
import io.github.kotlinmania.ramahttp.StreamingBody
import io.github.kotlinmania.ramahttpcore.error.Error
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.streams.sendData
import io.github.kotlinmania.ramahttpcore.h2.share.SendStream
import io.github.kotlinmania.ramahttptypes.HeaderMap
import io.github.kotlinmania.ramahttptypes.header.Connection
import io.github.kotlinmania.ramahttptypes.header.TE
import io.github.kotlinmania.ramahttptypes.proto.h1.headers.original.OriginalHttp1Headers
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.str.fromUtf8
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

internal fun stripConnectionHeaders(headers: HeaderMap, isRequest: Boolean) {
    for (header in CONNECTION_HEADERS) {
        if (headers.remove(header) != null) {
            debug("Connection header illegal in HTTP/2: {}", header.asStr())
        }
    }
    if (isRequest) {
        if ((headers.get(TE)?.let({ teHeader -> teHeader != "trailers" }) == true)) {
            debug("TE headers not set to \"trailers\" are illegal in HTTP/2 requests")
            headers.remove(TE)
        }
    } else if (headers.remove(TE) != null) {
        debug("TE headers illegal in HTTP/2 responses")
    }
    when (val matchVal = headers.remove(Connection)) {
        null -> {}
        else -> {
            val header1 = matchVal
            debug("Connection header illegal in HTTP/2: {}", Connection)
            // A `Connection` header may have a comma-separated list of names of other headers that
            // are meant for only this specific connection.
            //
            // Iterate these names and remove them as headers. Connection-specific headers are
            // forbidden in HTTP2, as that information has been moved into frame types of the h2
            // protocol.
            for (name in header1.encodeToByteArray().map { it.toUByte() }.split({ b -> b == 44u.toUByte() })) {
                run {
                    val matchVal1 = fromUtf8(name.trimAscii())
                    when (matchVal1) { is Result.Ok<*, *> -> {
                        val nameStr = matchVal1.okValue()
                        if (headers.remove(nameStr) != null) {
                            debug("removed header {name_str} as it was mentioned in connection header")
                        }
                    }; is Result.Err<*, *> -> {
                        val err = matchVal1.errValue()
                        debug("ignore non-utf8 header '{name:x?}' in conn header value: {err}")
                    } }
                }
            }
        }
    }
}

public fun <S> PipeToSendStream.Companion.new(stream: S, tx: SendStream<SendBuf<Data>>): PipeToSendStream<S> where S : StreamingBody = PipeToSendStream(bodyTx = tx, dataDone = false, stream = stream)

public fun <S> PipeToSendStream<S>.poll(cx: Context, fromErrorFn: (Any?) -> Error, newBodyWriteErrorFn: (String) -> Any?): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> where S : StreamingBody {
    val me = this.project()
    while (true) {
        // we don't have the next chunk of data yet, so just reserve 1 byte to make
        // sure there's some capacity available. h2 will handle the capacity management
        // for the actual body chunk.
        me.bodyTx.reserveCapacity(1)
        if (me.bodyTx.capacity() == 0) {
            while (true) {
                run {
                    val matchVal = io.github.kotlinmania.ramahttpcore.h2.ready(me.bodyTx.pollCapacity(cx))
                    when {
                        matchVal != null && matchVal is Result.Ok && matchVal.okValue() == 0 -> {}
                        matchVal != null && matchVal is Result.Ok -> {
                            break
                        }
                        matchVal != null && matchVal is Result.Err -> {
                            val e = matchVal.errValue()
                            return Poll.Ready(Result.Err(newBodyWriteErrorFn(e)))
                        }
                        else -> {
                            // None means the stream is no longer in a
                            // streaming state, we either finished it
                            // somehow, or the remote reset us.
                            return Poll.Ready(Result.Err(newBodyWriteErrorFn("send stream capacity unexpectedly closed")))
                        }
                    }
                }
            }
        } else when (val matchVal1 = when (val tryResult = me.bodyTx.pollReset(cx).mapErr({ newBodyWriteErrorFn(it) })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
            is Poll.Ready -> {
                val (reason) = matchVal1
                debug("stream received RST_STREAM: {:?}", reason)
                return Poll.Ready(Result.Err(newBodyWriteErrorFn(io.github.kotlinmania.ramahttpcore.h2.error.Error.from(reason))))
            }
            else -> {}
        }
        when (val matchVal2 = io.github.kotlinmania.ramahttpcore.h2.ready(me.stream.asMut().pollFrame(cx))) {
            is Result.Ok -> {
                val frame = matchVal2.okValue()
                // NOTE: should we ever fork http crate we can make a more convenient API here,
                // or perhaps we can try to first fix it upstream...
                run {
                    val matchVal3 = frame.intoData()
                    when (matchVal3) { is Result.Ok<*, *> -> {
                        val chunk = matchVal3.okValue()
                        val isEos = me.stream.isEndStream()
                        trace("send body chunk: {} bytes, eos={}", chunk.remaining(), isEos)
                        val buf = SendBuf.Buf(chunk)
                        when (val tryResult = me.bodyTx.sendData(buf, isEos).mapErr({ newBodyWriteErrorFn(it) })) {
                            is Result.Ok<*, *> -> tryResult.okValue()
                            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                        }
                        if (isEos) {
                            return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                        }
                    }; is Result.Err<*, *> -> {
                        val frame1 = matchVal3.errValue()
                        run {
                            val matchVal4 = frame1.intoTrailers()
                            when (matchVal4) { is Result.Ok<*, *> -> {
                                val trailers = matchVal4.okValue()
                                // no more DATA, so give any capacity back
                                me.bodyTx.reserveCapacity(0)
                                when (val tryResult = me.bodyTx.sendTrailers(trailers, OriginalHttp1Headers.new()).mapErr({ newBodyWriteErrorFn(it) })) {
                                    is Result.Ok<*, *> -> tryResult.okValue()
                                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                                }
                                return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                            }; is Result.Err<*, *> -> {
                                trace("discarding unknown frame")
                            } }
                        }
                    } }
                }
            }
            is Result.Err -> {
                val e1 = matchVal2.errValue()
                return Poll.Ready(Result.Err(me.bodyTx.onUserErr(e1)))
            }
            null -> {
                // no more frames means we're done here
                // but at this point, we haven't sent an EOS DATA, or
                // any trailers, so send an empty EOS DATA.
                return Poll.Ready(me.bodyTx.sendEosFrame())
            }
        }
    }
}

public fun <B : Buf> SendStream<SendBuf<B>>.onUserErr(err: BoxError): Error {
    val err1 = Error.newUserBody(err)
    debug("send body user stream error: {:?}", err1)
    this.sendReset(err1.h2Reason())
    return err1
}

public fun <B : Buf> SendStream<SendBuf<B>>.sendEosFrame(): io.github.kotlinmania.ramahttpcore.error.Result<Unit> {
    trace("send body eos")
    return this.sendData(SendBuf.None(), true).mapErr({ Error.newBodyWrite(it) })
}
