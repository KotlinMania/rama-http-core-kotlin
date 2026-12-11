// port-lint: source proto/h2/upgrade.rs
package io.github.kotlinmania.ramahttpcore.proto.h2.upgrade

import io.github.kotlinmania.futureschannel.mpsc
import io.github.kotlinmania.futureschannel.mpsc.channel
import io.github.kotlinmania.futureschannel.oneshot
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.ramacore.Extensions
import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramacore.ExtensionsRef
import io.github.kotlinmania.ramacore.bytes.Buf
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.futures.Ready
import io.github.kotlinmania.ramacore.stream.Stream
import io.github.kotlinmania.ramahttpcore.body.incoming.Sender
import io.github.kotlinmania.ramahttpcore.client.dispatch.Receiver
import io.github.kotlinmania.ramahttpcore.error.Error
import io.github.kotlinmania.ramahttpcore.h2.codec.startSend
import io.github.kotlinmania.ramahttpcore.h2.proto.streams.streams.sendData
import io.github.kotlinmania.ramahttpcore.h2.share.RecvStream
import io.github.kotlinmania.ramahttpcore.h2.share.SendStream
import io.github.kotlinmania.ramahttpcore.proto.h2.SendBuf
import io.github.kotlinmania.ramahttpcore.proto.h2.ping.Recorder
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.alloc.io.error.other
import io.github.kotlinmania.rustlang.core.io.cursor.Cursor
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.tokio.io.ReadBuf

public fun <B> pair(sendStream: SendStream<SendBuf<B>>, recvStream: RecvStream, ping: Recorder, extensions: Extensions): Pair<H2Upgraded, UpgradedSendStreamTask<B>> {
    val (tx, rx) = channel(1)
    val (errorTx, errorRx) = io.github.kotlinmania.futureschannel.oneshot.channel()
    return Pair(H2Upgraded(sendStream = UpgradedSendStreamBridge(tx = tx, errorRx = errorRx), recvStream = recvStream, ping = ping, buf = Bytes.new(), extensions = extensions), UpgradedSendStreamTask(h2Tx = sendStream, rx = rx, errorTx = errorTx))
}

public open class H2Upgraded(
    public var ping: Recorder,
    public var sendStream: UpgradedSendStreamBridge,
    public var recvStream: RecvStream,
    public var buf: Bytes,
    internal var extensions: Extensions,
) : ExtensionsRef,
    ExtensionsMut,
    AsyncRead,
    AsyncWrite {
    public open fun extensions(): Extensions = this.extensions

    public open fun extensionsMut(): Extensions = this.extensions

    // ===== impl H2Upgraded =====
    public open fun pollRead(cx: Context, readBuf: ReadBuf): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> {
        if (this.buf.isEmpty()) {
            this.buf = run loopBlock0@{
                while (true) {
                    run {
                        val matchVal = io.github.kotlinmania.ramahttpcore.h2.ready(this.recvStream.pollData(cx))
                        when {
                            matchVal == null -> {
                                return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                            }
                            matchVal != null && matchVal is Result.Ok && matchVal.okValue().isEmpty() && !this.recvStream.isEndStream() -> Unit
                            matchVal != null && matchVal is Result.Ok -> {
                                val buf = matchVal.okValue()
                                this.ping.recordData(buf.len())
                                return@loopBlock0 buf
                            }
                            else -> {
                                val e = matchVal.errValue()
                                return Poll.Ready(when (e.reason()) {
                                    Reason.NO_ERROR, Reason.CANCEL -> Result.Ok<Unit, Any?>(Unit)
                                    Reason.STREAM_CLOSED -> {
                                        Result.Err(io.github.kotlinmania.rustlang.core.io.error.Error.new(ErrorKind.BrokenPipe, e))
                                    }
                                    else -> Result.Err(h2ToIoError(e))
                                })
                            }
                        }
                    }
                }
                error("unreachable")
            }
        }
        val cnt = minOf(this.buf.len(), readBuf.remaining())
        readBuf.putSlice(this.buf[0 until cnt])
        this.buf.advance(cnt)
        this.recvStream.flowControl().get().releaseCapacity(cnt)
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }

    public open fun pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error>> {
        if (buf.isEmpty()) {
            return Poll.Ready(Result.Ok(0))
        }
        run {
            val matchVal = this.sendStream.tx.pollReady(cx)
            when {
                matchVal is Poll.Ready && matchVal.value is Result.Ok -> {}
                matchVal is Poll.Ready && matchVal.value is Result.Err -> {
                    // if the task dropped, check if there was an error
                    // otherwise i guess its a broken pipe
                    return run {
                        val matchVal1 = Pin.new(this.sendStream.errorRx).poll(cx)
                        when {
                            matchVal1 is Poll.Ready && matchVal1.value is Result.Ok -> {
                                val reason = matchVal1.value.okValue()
                                Poll.Ready(Result.Err(ioError(reason)))
                            }
                            matchVal1 is Poll.Ready && matchVal1.value is Result.Err -> {
                                Poll.Ready(Result.Err(ErrorKind.BrokenPipe.into()))
                            }
                            else -> Poll.Pending
                        }
                    }
                }
                else -> {
                    return Poll.Pending
                }
            }
        }
        val n = buf.size
        return run {
            val matchVal2 = this.sendStream.tx.startSend(Cursor.new(buf.into()))
            when (matchVal2) { is Result.Ok<*, *> -> {
                Poll.Ready(Result.Ok(n))
            }; is Result.Err<*, *> -> {
                val taskDropped = matchVal2.errValue()
                // if the task dropped, check if there was an error
                // otherwise i guess its a broken pipe
                run {
                    val matchVal3 = Pin.new(this.sendStream.errorRx).poll(cx)
                    when {
                        matchVal3 is Poll.Ready && matchVal3.value is Result.Ok -> {
                            val reason1 = matchVal3.value.okValue()
                            Poll.Ready(Result.Err(ioError(reason1)))
                        }
                        matchVal3 is Poll.Ready && matchVal3.value is Result.Err -> {
                            Poll.Ready(Result.Err(ErrorKind.BrokenPipe.into()))
                        }
                        else -> Poll.Pending
                    }
                }
            } }
        }
    }

    public open fun pollFlush(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> =
        run {
            val matchVal = this.sendStream.tx.pollReady(cx)
            when {
                matchVal is Poll.Ready && matchVal.value is Result.Ok -> Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                matchVal is Poll.Ready && matchVal.value is Result.Err -> {
                    // if the task dropped, check if there was an error
                    // otherwise it was a clean close
                    run {
                        val matchVal1 = Pin.new(this.sendStream.errorRx).poll(cx)
                        when {
                            matchVal1 is Poll.Ready && matchVal1.value is Result.Ok -> {
                                val reason = matchVal1.value.okValue()
                                Poll.Ready(Result.Err(ioError(reason)))
                            }
                            matchVal1 is Poll.Ready && matchVal1.value is Result.Err -> Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                            else -> Poll.Pending
                        }
                    }
                }
                else -> Poll.Pending
            }
        }

    public open fun pollShutdown(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> {
        this.sendStream.tx.closeChannel()
        return run {
            val matchVal = Pin.new(this.sendStream.errorRx).poll(cx)
            when {
                matchVal is Poll.Ready && matchVal.value is Result.Ok -> {
                    val reason = matchVal.value.okValue()
                    Poll.Ready(Result.Err(ioError(reason)))
                }
                matchVal is Poll.Ready && matchVal.value is Result.Err -> Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                else -> Poll.Pending
            }
        }
    }

    public companion object
}

public open class UpgradedSendStreamBridge internal constructor(
    txCtorArg: io.github.kotlinmania.futureschannel.mpsc.Sender<Cursor<List<UByte>>>,
    errorRxCtorArg: io.github.kotlinmania.futureschannel.oneshot.Receiver<Error>,
) {
    public var tx: io.github.kotlinmania.futureschannel.mpsc.Sender<Cursor<List<UByte>>> = txCtorArg
        internal set

    public var errorRx: io.github.kotlinmania.futureschannel.oneshot.Receiver<Error> = errorRxCtorArg
        internal set

    public companion object {
        public operator fun invoke(
            tx: io.github.kotlinmania.futureschannel.mpsc.Sender<Cursor<List<UByte>>>,
            errorRx: io.github.kotlinmania.futureschannel.oneshot.Receiver<Error>,
        ): UpgradedSendStreamBridge = UpgradedSendStreamBridge(
            txCtorArg = tx,
            errorRxCtorArg = errorRx,
        )
    }
}

// ===== impl UpgradedSendStreamTask =====
public fun <B> UpgradedSendStreamTask<B>.tick(cx: Context): Poll<Result<Unit, Error>> where B : Buf {
    val me = this.project()
    // this is a manual `select()` over 3 "futures", so we always need
    // to be sure they are ready and/or we are waiting notification of
    // one of the sides hanging up, so the task doesn't live around
    // longer than it's meant to.
    while (true) {
        // we don't have the next chunk of data yet, so just reserve 1 byte to make
        // sure there's some capacity available. h2 will handle the capacity management
        // for the actual body chunk.
        me.h2Tx.reserveCapacity(1)
        if (me.h2Tx.capacity() == 0) {
            // pollCapacity oddly needs a loop
            while (true) {
                run {
                    val matchVal = me.h2Tx.pollCapacity(cx)
                    when {
                        matchVal is Poll.Ready && matchVal.value != null && matchVal.value is Result.Ok && (matchVal.value as Result.Ok<*, *>).okValue() == 0 -> {}
                        matchVal is Poll.Ready && matchVal.value != null && matchVal.value is Result.Ok -> {
                            break
                        }
                        matchVal is Poll.Ready && matchVal.value != null && matchVal.value is Result.Err -> {
                            val e = (matchVal.value!!).errValue()
                            return Poll.Ready(Result.Err(Error.newBodyWrite(e)))
                        }
                        matchVal is Poll.Ready && matchVal.value == null -> {
                            // None means the stream is no longer in a
                            // streaming state, we either finished it
                            // somehow, or the remote reset us.
                            return Poll.Ready(Result.Err(Error.newBodyWrite("send stream capacity unexpectedly closed")))
                        }
                        else -> {
                            break
                        }
                    }
                }
            }
        }
        run {
            val matchVal1 = me.h2Tx.pollReset(cx)
            when {
                matchVal1 is Poll.Ready && matchVal1.value is Result.Ok -> {
                    val reason = matchVal1.value.okValue()
                    trace("stream received RST_STREAM: {:?}", reason)
                    return Poll.Ready(Result.Err(Error.newBodyWrite(io.github.kotlinmania.ramahttpcore.h2.error.Error.from(reason))))
                }
                matchVal1 is Poll.Ready && matchVal1.value is Result.Err -> {
                    val err = matchVal1.value.errValue()
                    return Poll.Ready(Result.Err(Error.newBodyWrite(err)))
                }
                else -> Unit
            }
        }
        run {
            val matchVal2 = me.rx.asMut().pollNext(cx)
            when {
                matchVal2 is Poll.Ready && matchVal2.value != null -> {
                    val cursor = matchVal2.value!!
                    when (val tryResult = me.h2Tx.sendData(SendBuf.Cursor(cursor), false).mapErr({ Error.newBodyWrite(it) })) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                    }
                }
                matchVal2 is Poll.Ready && matchVal2.value == null -> {
                    when (val tryResult = me.h2Tx.sendData(SendBuf.None(), true).mapErr({ Error.newBodyWrite(it) })) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                    }
                    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                }
                else -> {
                    return Poll.Pending
                }
            }
        }
    }
}

public fun <B> UpgradedSendStreamTask<B>.poll(cx: Context): Poll<Unit> where B : Buf =
    run {
        val matchVal = this.asMut().tick(cx)
        when {
            matchVal is Poll.Ready && matchVal.value is Result.Ok -> Poll.Ready(Unit)
            matchVal is Poll.Ready && matchVal.value is Result.Err -> {
                val err = matchVal.value.errValue()
                when (val matchVal1 = this.errorTx.also { this.errorTx = null }) {
                    null -> {}
                    else -> {
                        val tx = matchVal1
                        tx.send(err)
                    }
                }
                Poll.Ready(Unit)
            }
            else -> Poll.Pending
        }
    }

internal fun ioError(e: Error): io.github.kotlinmania.rustlang.core.io.error.Error = e.other()

internal fun h2ToIoError(e: io.github.kotlinmania.ramahttpcore.h2.error.Error): io.github.kotlinmania.rustlang.core.io.error.Error = e.forceIntoIo()
