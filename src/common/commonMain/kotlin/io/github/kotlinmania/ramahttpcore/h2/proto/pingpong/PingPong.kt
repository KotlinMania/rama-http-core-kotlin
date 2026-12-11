// port-lint: source h2/proto/ping_pong.rs
package io.github.kotlinmania.ramahttpcore.h2.proto.pingpong

import io.github.kotlinmania.atomicwaker.AtomicWaker
import io.github.kotlinmania.ramacore.bytes.Buf
import io.github.kotlinmania.ramacore.telemetry.tracing.trace
import io.github.kotlinmania.ramacore.telemetry.tracing.warn
import io.github.kotlinmania.ramahttpcore.h2.codec.Codec
import io.github.kotlinmania.ramahttpcore.h2.codec.buffer
import io.github.kotlinmania.ramahttpcore.h2.codec.pollReady
import io.github.kotlinmania.ramahttpcore.h2.proto.PingPayload
import io.github.kotlinmania.ramahttpcore.h2.proto.error.Error
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Ping
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicUsize
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.compareExchange
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.store
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tokio.io.AsyncWrite

/**
 * Acknowledges ping requests from the remote.
 */
public open class PingPong(
    public var pendingPing: PendingPing?,
    public var pendingPong: PingPayload?,
    public var userPings: UserPingsRx?,
) {
    override fun toString(): String = "PingPong(pendingPing=$pendingPing, pendingPong=$pendingPong, userPings=$userPings)"

    // ===== impl PingPong =====

    /**
     * Can only be called once. If called a second time, returns `None`.
     */
    public open fun takeUserPings(): UserPings? {
        if (this.userPings != null) {
            return null
        }
        val userPings = UserPingsInner(state = AtomicUsize.new(USER_STATE_EMPTY), pingTask = AtomicWaker.new(), pongTask = AtomicWaker.new())
        this.userPings = UserPingsRx(userPings.clone())
        return UserPings(userPings)
    }

    public open fun pingShutdown() {
        check(this.pendingPing == null)
        this.pendingPing = PendingPing(payload = Ping.Shutdown, sent = false)
    }

    /**
     * Process a ping
     */
    public open fun recvPing(ping: Ping): ReceivedPing {
        // The caller should always check that `sendPongs` returns ready before
        // calling `recvPing`.
        check(this.pendingPong == null)
        return if (ping.isAck()) {
            when (val matchVal = this.pendingPing.also { this.pendingPing = null }) {
                null -> {}
                else -> {
                    val pending = matchVal
                    if (pending.payload == ping.payload()) {
                        check(pending.payload == Ping.Shutdown)
                        trace("recv PING SHUTDOWN ack")
                        return ReceivedPing.Shutdown
                    }
                    // if not the payload we expected, put it back.
                    this.pendingPing = pending
                }
            }
            run {
                val matchVal1 = this.userPings
                if (matchVal1 != null) {
                    val users = matchVal1
                    if (ping.payload() == Ping.USER) {
                        if (users.receivePong()) {
                            trace("recv PING USER ack")
                            return ReceivedPing.Unknown
                        } else {}
                    } else {}
                } else {}
            }
            // else we were acked a ping we didn't send?
            // The spec doesn't require us to do anything about this,
            // so for resiliency, just ignore it for now.
            warn("recv PING ack that we never sent: {:?}", ping)
            ReceivedPing.Unknown
        } else {
            // Save the ping's payload to be sent as an acknowledgement.
            this.pendingPong = ping.intoPayload()
            ReceivedPing.MustAck
        }
    }

    /**
     * Send any pending pongs.
     */
    public open fun <T, B> sendPendingPong(cx: Context, dst: Codec<T, B>): Poll<Result<Unit, Error>> where T : AsyncWrite, B : Buf {
        when (val matchVal = this.pendingPong.also { this.pendingPong = null }) {
            null -> {}
            else -> {
                val pong = matchVal
                if (!when (val tryResult = dst.pollReady(cx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }.isReady()) {
                    this.pendingPong = pong
                    return Poll.Pending
                }
                when (val tryResult = dst.buffer(Ping.pong(pong).into())) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
            }
        }
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }

    /**
     * Send any pending pings.
     */
    public open fun <T, B> sendPendingPing(cx: Context, dst: Codec<T, B>): Poll<Result<Unit, Error>> where T : AsyncWrite, B : Buf {
        when (val matchVal1 = this.pendingPing) {
            null -> {
                when (val matchVal = this.userPings) {
                    null -> {}
                    else -> {
                        val users = matchVal
                        if (users.value.state.load(Ordering.Acquire) == USER_STATE_PENDING_PING) {
                            if (!when (val tryResult = dst.pollReady(cx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }.isReady()) {
                                return Poll.Pending
                            }
                            when (val tryResult = dst.buffer(Ping.new(Ping.USER).into())) {
                                is Result.Ok<*, *> -> tryResult.okValue()
                                is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                            }
                            users.value.state.store(USER_STATE_PENDING_PONG, Ordering.Release)
                        } else {
                            users.value.pingTask.register(cx.waker())
                        }
                    }
                }
            }
            else -> {
                val ping = matchVal1
                if (!ping.sent) {
                    if (!when (val tryResult = dst.pollReady(cx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }.isReady()) {
                        return Poll.Pending
                    }
                    when (val tryResult = dst.buffer(Ping.new(ping.payload).into())) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                    }
                    ping.sent = true
                }
            }
        }
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }

    public companion object {
        public fun new(): PingPong = PingPong(pendingPing = null, pendingPong = null, userPings = null)
    }
}

public open class UserPings(
    public var value: UserPingsInner,
) {
    public var field0: UserPingsInner
        get() = value
        set(v) {
            value = v
        }

    override fun toString(): String = "UserPings(value=$value)"

    // ===== impl UserPings =====
    public open fun sendPing(): Result<Unit, Error?> {
        val prev = this.value.state.compareExchange(USER_STATE_EMPTY, USER_STATE_PENDING_PING, Ordering.AcqRel, Ordering.Acquire).unwrapOrElse({ v -> v })
        return when (prev) {
            USER_STATE_EMPTY -> {
                this.value.pingTask.wake()
                Result.Ok<Unit, Error?>(Unit)
            }
            USER_STATE_CLOSED -> Result.Err<Unit, Error?>(Error.from(brokenPipe()))
            else -> {
                // Was already pending, user error!
                Result.Err<Unit, Error?>(null)
            }
        }
    }

    public open fun pollPong(cx: Context): Poll<Result<Unit, Error>> {
        // Must register before checking state, in case state were to change
        // before we could register, and then the ping would just be lost.
        this.value.pongTask.register(cx.waker())
        val prev = this.value.state.compareExchange(USER_STATE_RECEIVED_PONG, USER_STATE_EMPTY, Ordering.AcqRel, Ordering.Acquire).unwrapOrElse({ v -> v })
        return when (prev) {
            USER_STATE_RECEIVED_PONG -> Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            USER_STATE_CLOSED -> Poll.Ready(Result.Err(brokenPipe().into()))
            else -> Poll.Pending
        }
    }

    public companion object
}

public open class UserPingsRx(
    public var value: UserPingsInner,
) : AutoCloseable {
    public var field0: UserPingsInner
        get() = value
        set(v) {
            value = v
        }

    override fun toString(): String = "UserPingsRx(value=$value)"

    override fun close() {
        this.drop()
    }

    // ===== impl UserPingsRx =====
    public open fun receivePong(): Boolean {
        val prev = this.value.state.compareExchange(USER_STATE_PENDING_PONG, USER_STATE_RECEIVED_PONG, Ordering.AcqRel, Ordering.Acquire).unwrapOrElse({ v -> v })
        return if (prev == USER_STATE_PENDING_PONG) {
            this.value.pongTask.wake()
            true
        } else {
            false
        }
    }

    public open fun drop() {
        this.value.state.store(USER_STATE_CLOSED, Ordering.Release)
        this.value.pongTask.wake()
    }

    public companion object
}

public open class UserPingsInner(
    public var state: AtomicUsize,
    /**
     * Task to wake up the main `Connection`.
     */
    public var pingTask: AtomicWaker,
    /**
     * Task to wake up `share.PingPong.pollPong`.
     */
    public var pongTask: AtomicWaker,
) {
    override fun toString(): String = "UserPingsInner(state=$state, pingTask=$pingTask, pongTask=$pongTask)"

    public companion object
}

public open class PendingPing(
    public var payload: PingPayload,
    public var sent: Boolean,
) {
    override fun toString(): String = "PendingPing(payload=$payload, sent=$sent)"

    public companion object
}

/**
 * Status returned from `PingPong.recvPing`.
 */
public sealed class ReceivedPing {
    public data object MustAck : ReceivedPing()
    public data object Unknown : ReceivedPing()
    public data object Shutdown : ReceivedPing()

    private fun kmDiscriminant(): Int =
        when (this) {
            MustAck -> 0
            Unknown -> 1
            Shutdown -> 2
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()

    public open fun isShutdown(): Boolean =
        when (this) {
            ReceivedPing.Shutdown -> true
            else -> false
        }
}

/**
 * No user ping pending.
 */
public val USER_STATE_EMPTY: Int = 0

/**
 * User has called `sendPing`, but PING hasn't been written yet.
 */
public val USER_STATE_PENDING_PING: Int = 1

/**
 * User PING has been written, waiting for PONG.
 */
public val USER_STATE_PENDING_PONG: Int = 2

/**
 * We've received user PONG, waiting for user to `pollPong`.
 */
public val USER_STATE_RECEIVED_PONG: Int = 3

/**
 * The connection is closed.
 */
public val USER_STATE_CLOSED: Int = 4

internal fun brokenPipe(): io.github.kotlinmania.rustlang.core.io.error.Error = io.github.kotlinmania.rustlang.core.io.error.Error.from(ErrorKind.BrokenPipe)
