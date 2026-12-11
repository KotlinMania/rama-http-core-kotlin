// port-lint: source client/dispatch.rs
package io.github.kotlinmania.ramahttpcore.client.dispatch

import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.ramacore.error.BoxError
import io.github.kotlinmania.ramacore.rt.future.nowOrNever
import io.github.kotlinmania.ramacore.telemetry.tracing
import io.github.kotlinmania.ramacore.telemetry.tracing.debug
import io.github.kotlinmania.ramacore.telemetry.tracing.warn
import io.github.kotlinmania.ramahttpcore.error.Error
import io.github.kotlinmania.ramahttptypes.Request
import io.github.kotlinmania.ramahttptypes.Response
import io.github.kotlinmania.ramahttptypes.StreamingBody
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.mem.manuallydrop.ManuallyDrop
import io.github.kotlinmania.rustlang.core.option.Option
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicBool
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.intoInner
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.swap
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.std.thread.functions.panicking
import io.github.kotlinmania.tokio.sync.mpsc.UnboundedReceiver
import io.github.kotlinmania.tokio.sync.mpsc.unboundedChannel
import io.github.kotlinmania.want.Giver
import io.github.kotlinmania.want.SharedGiver
import io.github.kotlinmania.want.Taker
import io.github.kotlinmania.want.new

public typealias RetryPromise<T, U> = io.github.kotlinmania.tokio.sync.oneshot.Receiver<Result<U, TrySendError<T>>>

public typealias Promise<T> = io.github.kotlinmania.tokio.sync.oneshot.Receiver<Result<T, Error>>

/**
 * An error when calling `trySendRequest`.
 *
 * There is a possibility of an error occurring on a connection in-between the
 * time that a request is queued and when it is actually written to the IO
 * transport. If that happens, it is safe to return the request back to the
 * caller, as it was never fully sent.
 */
public open class TrySendError<T>(
    public var error: Error,
    public var message: T?,
) {
    override fun toString(): String = "TrySendError(error=$error, message=$message)"

    /**
     * Take the message from this error.
     *
     * The message will not always have been recovered. If an error occurs
     * after the message has been serialized onto the connection, it will not
     * be available here.
     */
    public open fun takeMessage(): T? = this.message.also { this.message = null }

    /**
     * Consumes this to return the inner error.
     */
    public open fun intoError(): Error = this.error

    public companion object
}

public fun <T, U> channel(): Pair<Sender<T, U>, Receiver<T, U>> {
    val (tx, rx) = unboundedChannel()
    val (giver, taker) = new()
    val tx1 = Sender(bufferedOnce = AtomicBool.new(false), giver = giver, inner = tx)
    val rx1 = Receiver(inner = rx, taker = taker)
    return Pair(tx1, rx1)
}

/**
 * A bounded sender of requests and callbacks for when responses are ready.
 *
 * While the inner sender is unbounded, the Giver is used to determine
 * if the Receiver is ready for another request.
 */
public open class Sender<T, U> internal constructor(
    /**
     * One message is always allowed, even if the Receiver hasn't asked
     * for it yet. This boolean keeps track of whether we've sent one
     * without notice.
     */
    public var bufferedOnce: AtomicBool,
    /**
     * The Giver helps watch that the Receiver side has been polled
     * when the queue is empty. This helps us know when a request and
     * response have been fully processed, and a connection is ready
     * for more.
     */
    public var giver: Giver,
    innerCtorArg: io.github.kotlinmania.tokio.sync.mpsc.UnboundedSender<Envelope<T, U>>,
) {
    /**
     * Actually bounded by the Giver, plus `bufferedOnce`.
     */
    public var inner: io.github.kotlinmania.tokio.sync.mpsc.UnboundedSender<Envelope<T, U>> = innerCtorArg
        internal set

    public open fun pollReady(cx: Context): Poll<io.github.kotlinmania.ramahttpcore.error.Result<Unit>> = this.giver.pollWant(cx).mapErr({ Error.newClosed() })

    public open fun isReady(): Boolean = this.giver.isWanting()

    public open fun isClosed(): Boolean = this.giver.isCanceled()

    public open fun canSend(): Boolean {
        // If the receiver is ready *now*, then of course we can send.
        //
        // If the receiver isn't ready yet, but we don't have anything
        // in the channel yet, then allow one message.
        return this.giver.give() || !this.bufferedOnce.swap(true, Ordering.AcqRel)
    }

    public open fun trySend(value: T): Result<RetryPromise<T, U>, T> {
        if (!this.canSend()) {
            return Result.Err<RetryPromise<T, U>, T>(value)
        }
        val (tx, rx) = io.github.kotlinmania.tokio.sync.oneshot.channel()
        return this.inner.send(Envelope.new(value, Callback.retry(tx))).map({ rx }).mapErr({ param0 -> env.intoValue() })
    }

    public open fun send(value: T): Result<Promise<U>, T> {
        if (!this.canSend()) {
            return Result.Err<Promise<U>, T>(value)
        }
        val (tx, rx) = io.github.kotlinmania.tokio.sync.oneshot.channel()
        return this.inner.send(Envelope.new(value, Callback.noRetry<T, U>(tx))).map({ rx }).mapErr({ param0 -> env.intoValue() })
    }

    public open fun unbound(): UnboundedSender<T, U> = UnboundedSender(giver = this.giver.shared(), inner = this.inner)

    public companion object {
        public operator fun <T, U> invoke(
            bufferedOnce: AtomicBool,
            giver: Giver,
            inner: io.github.kotlinmania.tokio.sync.mpsc.UnboundedSender<Envelope<T, U>>,
        ): Sender<T, U> = Sender<T, U>(
            bufferedOnce = bufferedOnce,
            giver = giver,
            innerCtorArg = inner,
        )
    }
}

/**
 * An unbounded version.
 *
 * Cannot poll the Giver, but can still use it to determine if the Receiver
 * has been dropped. However, this version can be cloned.
 */
public open class UnboundedSender<T, U> internal constructor(
    /**
     * Only used for `isClosed`, since mpsc.UnboundedSender cannot be checked.
     */
    public var giver: SharedGiver,
    innerCtorArg: io.github.kotlinmania.tokio.sync.mpsc.UnboundedSender<Envelope<T, U>>,
) {
    public var inner: io.github.kotlinmania.tokio.sync.mpsc.UnboundedSender<Envelope<T, U>> = innerCtorArg
        internal set

    public open fun isReady(): Boolean = !this.giver.isCanceled()

    public open fun isClosed(): Boolean = this.giver.isCanceled()

    public open fun trySend(value: T): Result<RetryPromise<T, U>, T> {
        val (tx, rx) = io.github.kotlinmania.tokio.sync.oneshot.channel()
        return this.inner.send(Envelope.new(value, Callback.retry(tx))).map({ rx }).mapErr({ param0 -> env.intoValue() })
    }

    public open fun send(value: T): Result<Promise<U>, T> {
        val (tx, rx) = io.github.kotlinmania.tokio.sync.oneshot.channel()
        return this.inner.send(Envelope.new(value, Callback.noRetry<T, U>(tx))).map({ rx }).mapErr({ param0 -> env.intoValue() })
    }

    public open fun clone(): UnboundedSender<T, U> = UnboundedSender(giver = this.giver.clone(), inner = this.inner.clone())

    public companion object {
        public operator fun <T, U> invoke(
            giver: SharedGiver,
            inner: io.github.kotlinmania.tokio.sync.mpsc.UnboundedSender<Envelope<T, U>>,
        ): UnboundedSender<T, U> = UnboundedSender<T, U>(
            giver = giver,
            innerCtorArg = inner,
        )
    }
}

public open class Receiver<T, U> internal constructor(
    innerCtorArg: UnboundedReceiver<Envelope<T, U>>,
    public var taker: Taker,
) {
    public var inner: UnboundedReceiver<Envelope<T, U>> = innerCtorArg
        internal set

    public open fun pollRecv(cx: Context): Poll<Pair<T, Callback<T, U>>?> =
        when (val matchVal = this.inner.pollRecv(cx)) {
            is Poll.Ready -> {
                val (item) = matchVal
                Poll.Ready(item.map({ env -> env.intoInner() }))
            }
            Poll.Pending -> {
                this.taker.want()
                Poll.Pending
            }
        }

    public open fun close() {
        this.taker.cancel()
        this.inner.close()
    }

    public open fun tryRecv(): Pair<T, Callback<T, U>>? =
        run {
            val matchVal = nowOrNever(this.inner.recv())
            when {
                matchVal is Option.Some && matchVal.value != null -> {
                    val env = matchVal.value!!
                    env.intoInner()
                }
                else -> null
            }
        }

    public open fun drop() {
        // Notify the giver about the closure first, before dropping
        // the mpsc.Receiver.
        this.taker.cancel()
    }

    public companion object {
        public operator fun <T, U> invoke(
            inner: UnboundedReceiver<Envelope<T, U>>,
            taker: Taker,
        ): Receiver<T, U> = Receiver<T, U>(
            innerCtorArg = inner,
            taker = taker,
        )
    }
}

public open class Envelope<T, U> internal constructor(
    dataCtorArg: ManuallyDrop<Pair<T, Callback<T, U>>>,
    public var used: Boolean,
) : AutoCloseable {
    public var data: ManuallyDrop<Pair<T, Callback<T, U>>> = dataCtorArg
        internal set

    override fun close() {
        this.drop()
    }

    public open fun intoInner(): Pair<T, Callback<T, U>> {
        check(!this.used) { "SAFETY: not used used at this point" }
        this.used = true
        return ManuallyDrop.take(this.data)
    }

    public open fun intoValue(): T = this.intoInner().first

    public open fun drop() {
        if (!this.used) {
            // SAFETY: only if consumed it will be used,
            // otherwise not taken yet and we can do so now
            val (value, cb) = ManuallyDrop.take(this.data)
            cb.send(Result.Err(TrySendError(error = Error.newCanceled().with("connection closed"), message = value)))
        }
    }

    public companion object {
        public operator fun <T, U> invoke(
            data: ManuallyDrop<Pair<T, Callback<T, U>>>,
            used: Boolean,
        ): Envelope<T, U> = Envelope<T, U>(
            dataCtorArg = data,
            used = used,
        )

        public fun <T, U> new(value: T, cb: Callback<T, U>): Envelope<T, U> = Envelope(data = ManuallyDrop.new(Pair(value, cb)), used = false)
    }
}

public open class Callback<T, U> internal constructor(
    cbCtorArg: ManuallyDrop<InnerCallback<T, U>>,
    public var used: Boolean,
) : AutoCloseable {
    public var cb: ManuallyDrop<InnerCallback<T, U>> = cbCtorArg
        internal set

    override fun close() {
        this.drop()
    }

    public open fun drop() {
        if (!this.used) {
            // SAFETY: guaranteed by API to be not yet used
            val cb = ManuallyDrop.take(this.cb)
            cb.send(Result.Err(TrySendError(error = dispatchGone(), message = null)))
        }
    }

    public open fun isCanceled(): Boolean =
        when (val matchVal = this.cb) {
            is InnerCallback.Retry<*, *> -> {
                val (tx) = matchVal as InnerCallback.Retry<T, U>
                tx.isClosed()
            }
            is InnerCallback.NoRetry<*, *> -> {
                val (tx1) = matchVal as InnerCallback.NoRetry<T, U>
                tx1.isClosed()
            }
        }

    public open fun pollCanceled(cx: Context): Poll<Unit> =
        when (val matchVal = this.cb) {
            is InnerCallback.Retry<*, *> -> {
                val (tx) = matchVal as InnerCallback.Retry<T, U>
                tx.pollClosed(cx)
            }
            is InnerCallback.NoRetry<*, *> -> {
                val (tx1) = matchVal as InnerCallback.NoRetry<T, U>
                tx1.pollClosed(cx)
            }
        }

    public open fun send(value: Result<U, TrySendError<T>>) {
        check(!this.used) { "SAFETY: not used used at this point" }
        this.used = true
        val cb = ManuallyDrop.take(this.cb)
        cb.send(value)
    }

    public companion object {
        public operator fun <T, U> invoke(
            cb: ManuallyDrop<InnerCallback<T, U>>,
            used: Boolean,
        ): Callback<T, U> = Callback<T, U>(
            cbCtorArg = cb,
            used = used,
        )

        public fun <T, U> retry(tx: io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, TrySendError<T>>>): Callback<T, U> = Callback(cb = ManuallyDrop.new(InnerCallback.Retry(tx)), used = false)

        public fun <T, U> noRetry(tx: io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, Error>>): Callback<T, U> = Callback(cb = ManuallyDrop.new(InnerCallback.NoRetry(tx)), used = false)
    }
}

public sealed class InnerCallback<T, U> {
    public class Retry<T, U> internal constructor(valueCtorArg: io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, TrySendError<T>>>) : InnerCallback<T, U>() {
        public var value: io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, TrySendError<T>>> = valueCtorArg
            internal set

        public operator fun component1(): io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, TrySendError<T>>> = this.value

        public fun copy(value: io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, TrySendError<T>>> = this.value): Retry<T, U> = Retry<T, U>(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Retry<*, *>) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = this.value.hashCode()

        public companion object {
            public operator fun <T, U> invoke(
                value: io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, TrySendError<T>>>,
            ): Retry<T, U> = Retry<T, U>(
                valueCtorArg = value,
            )
        }
    }
    public class NoRetry<T, U> internal constructor(valueCtorArg: io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, Error>>) : InnerCallback<T, U>() {
        public var value: io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, Error>> = valueCtorArg
            internal set

        public operator fun component1(): io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, Error>> = this.value

        public fun copy(value: io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, Error>> = this.value): NoRetry<T, U> = NoRetry<T, U>(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is NoRetry<*, *>) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = this.value.hashCode()

        public companion object {
            public operator fun <T, U> invoke(
                value: io.github.kotlinmania.tokio.sync.oneshot.Sender<Result<U, Error>>,
            ): NoRetry<T, U> = NoRetry<T, U>(
                valueCtorArg = value,
            )
        }
    }

    public open fun send(value: Result<U, TrySendError<T>>) {
        when (this) {
            is InnerCallback.Retry<*, *> -> {
                val (tx) = this as InnerCallback.Retry<T, U>
                if (tx.send(value).isErr()) {
                    debug("client dispatch Callback::Retry: failed to send")
                }
            }
            is InnerCallback.NoRetry<*, *> -> {
                val (tx1) = this as InnerCallback.NoRetry<T, U>
                if (tx1.send(value.mapErr({ e -> e.error })).isErr()) {
                    debug("client dispatch Callback::NoRetry: failed to send")
                }
            }
        }
    }
}

internal fun dispatchGone(): Error {
    // Note(nox): What errors do we want here?
    return Error.newUserDispatchGone().with(
        if (panicking()) {
            "user code panicked"
        } else {
            "runtime dropped the dispatch task"
        },
    )
}

public fun <B> SendWhen<B>.poll(cx: Context): Poll<Unit> where B : StreamingBody {
    val thisRef = this.project()
    var callBack = thisRef.callBack.take() ?: run {
        warn("client::SendWhen: polled after complete: please report bug in rama repo")
        return Poll.Ready(Unit)
    }
    return run {
        val matchVal = Pin.new(thisRef.whenBranch).poll(cx)
        when {
            matchVal is Poll.Ready && matchVal.value is Result.Ok -> {
                val res = matchVal.value.okValue()
                callBack.send(Result.Ok(res))
                Poll.Ready(Unit)
            }
            matchVal == Poll.Pending -> {
                // check if the callback is canceled
                when (val matchVal1 = callBack.pollCanceled(cx)) {
                    is Poll.Ready -> {
                        val (v) = matchVal1
                        v
                    }
                    Poll.Pending -> {
                        // Move callBack back to struct before return
                        thisRef.callBack.set(callBack)
                        return Poll.Pending
                    }
                }
                trace("send_when canceled")
                Poll.Ready(Unit)
            }
            matchVal is Poll.Ready && matchVal.value is Result.Err -> {
                val errValueVal = matchVal.value.errValue()
                val error = errValueVal.first
                val message = errValueVal.second
                callBack.send(Result.Err(TrySendError(error = error, message = message)))
                Poll.Ready(Unit)
            }
            else -> error("unreachable")
        }
    }
}
