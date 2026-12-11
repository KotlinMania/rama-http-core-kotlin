// port-lint: source proto/h1/io.rs
package io.github.kotlinmania.ramahttpcore.proto.h1.io

import io.github.kotlinmania.ramacore.Extensions
import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramacore.ExtensionsRef
import io.github.kotlinmania.ramacore.bytes.Buf
import io.github.kotlinmania.ramacore.bytes.BufMut
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.bytes.BytesMut
import io.github.kotlinmania.ramahttpcore.common.buf.BufList
import io.github.kotlinmania.ramahttpcore.common.buf.advance
import io.github.kotlinmania.ramahttpcore.common.buf.chunk
import io.github.kotlinmania.ramahttpcore.common.buf.chunksVectored
import io.github.kotlinmania.ramahttpcore.common.buf.remaining
import io.github.kotlinmania.ramahttpcore.h2.codec.framedwrite.pollRead
import io.github.kotlinmania.ramahttpcore.h2.codec.pollFlush
import io.github.kotlinmania.ramahttpcore.proto.h1.Http1Transaction
import io.github.kotlinmania.ramahttpcore.proto.h1.ParseContext
import io.github.kotlinmania.ramahttpcore.proto.h1.ParsedMessage
import io.github.kotlinmania.ramahttpcore.proto.h1.role.parseHeaders
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.withCapacity
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.cmp.Ordering
import io.github.kotlinmania.rustlang.core.cmp.max
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.mem.kmCompareValues
import io.github.kotlinmania.rustlang.core.num.leadingZeros
import io.github.kotlinmania.rustlang.core.num.saturatingMul
import io.github.kotlinmania.rustlang.core.ops.range.Bound
import io.github.kotlinmania.rustlang.core.ops.range.RangeBounds
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.tokio.io.ReadBuf

/**
 * The initial buffer size allocated before trying to read from IO.
 */
public val INIT_BUFFER_SIZE: Int = 8192

/**
 * The minimum value that can be set to max buffer size.
 */
public val MINIMUM_MAX_BUFFER_SIZE: Int = INIT_BUFFER_SIZE

// Note: if this changes, update server.conn.Http.maxBufSize docs.

/**
 * The default maximum read buffer size. If the buffer gets this big and
 * a message is still not complete, a `TooLarge` error is triggered.
 */
public val DEFAULT_MAX_BUFFER_SIZE: Int = 8192 + 4096 * 100

/**
 * The maximum number of distinct `Buf`s to hold in a list before requiring
 * a flush. Only affects when the buffer strategy is to queue buffers.
 *
 * Note that a flush can happen before reaching the maximum. This simply
 * forces a flush if the queue gets this big.
 */
public val MAX_BUF_LIST_BUFFERS: Int = 16

public open class Buffered<T, B>(
    @set:kotlin.jvm.JvmName("assignFlushPipelineField") public var flushPipeline: Boolean,
    public var io: T,
    public var partialLen: Int?,
    public var readBlocked: Boolean,
    internal var readBuf: BytesMut,
    public var readBufStrategy: ReadStrategy,
    internal var writeBuf: WriteBuf<B>,
) {
    // The `B` is a `Buf`, we never project a pin to it

    public companion object {
        public fun <T, B> new(io: T): Buffered<T, B> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf {
            val strategy =
                if (io.isWriteVectored()) {
                    WriteStrategy.Queue
                } else {
                    WriteStrategy.Flatten
                }
            val writeBuf = WriteBuf.new<B>(strategy)
            return Buffered(flushPipeline = false, io = io, partialLen = null, readBlocked = false, readBuf = BytesMut.withCapacity(0), readBufStrategy = ReadStrategy.default(), writeBuf = writeBuf)
        }
    }
}

public fun <T, B> Buffered<T, B>.fmt(f: StringBuilder): Result<Unit, Error> where B : Buf =
    run {
        debugStructNew(f, "Buffered")
            .field("read_buf", this.readBuf)
            .field("write_buf", this.writeBuf)
            .finish()
        Result.Ok<Unit, Error>(Unit)
    }

public fun <T : ExtensionsRef, B> Buffered<T, B>.extensions(): Extensions = this.io.extensions()

public fun <T : ExtensionsMut, B> Buffered<T, B>.extensionsMut(): Extensions = this.io.extensionsMut()

public fun <T, B> Buffered<T, B>.setFlushPipeline(enabled: Boolean) where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf {
    check(!this.writeBuf.hasRemaining())
    this.flushPipeline = enabled
    if (enabled) {
        this.setWriteStrategyFlatten()
    }
}

public fun <T, B> Buffered<T, B>.setMaxBufSize(max: Int) where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf {
    check(max >= MINIMUM_MAX_BUFFER_SIZE) { "The max_buf_size cannot be smaller than $minimumMaxBufferSize." }
    this.readBufStrategy = ReadStrategy.withMax(max)
    this.writeBuf.maxBufSize = max
}

public fun <T, B> Buffered<T, B>.setReadBufExactSize(sz: Int) where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf {
    this.readBufStrategy = ReadStrategy.Exact(sz)
}

public fun <T, B> Buffered<T, B>.setWriteStrategyFlatten() where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf {
    // this should always be called only at construction time,
    // so this assert is here to catch myself
    check(this.writeBuf.queue.bufsCnt() == 0)
    this.writeBuf.setStrategy(WriteStrategy.Flatten)
}

public fun <T, B> Buffered<T, B>.setWriteStrategyQueue() where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf {
    // this should always be called only at construction time,
    // so this assert is here to catch myself
    check(this.writeBuf.queue.bufsCnt() == 0)
    this.writeBuf.setStrategy(WriteStrategy.Queue)
}

public fun <T, B> Buffered<T, B>.readBuf(): List<UByte> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf = this.readBuf.asRef()

/**
 * Return the "allocated" available space, not the potential space
 * that could be allocated in the future.
 */
public fun <T, B> Buffered<T, B>.readBufRemainingMut(): Int where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf = this.readBuf.capacity() - this.readBuf.len()

/**
 * Return whether we can append to the headers buffer.
 *
 * Reasons we can't:
 * - The write buf is in queue mode, and some of the past body is still
 *   needing to be flushed.
 */
public fun <T, B> Buffered<T, B>.canHeadersBuf(): Boolean where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf = !this.writeBuf.queue.hasRemaining()

public fun <T, B> Buffered<T, B>.headersBuf(): Vec<UByte, Global> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf {
    val buf = this.writeBuf.headersMut()
    return buf.bytes
}

public fun <T, B> Buffered<T, B>.writeBuf(): kotlin.reflect.KMutableProperty0<WriteBuf<B>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf {
    return this::writeBuf
}

public fun <T, B, BB : Buf> Buffered<T, B>.buffer(buf: BB) where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf {
    this.writeBuf.buffer(buf)
}

public fun <T, B> Buffered<T, B>.canBuffer(): Boolean where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf = this.flushPipeline || this.writeBuf.canBuffer()

public fun <T, B> Buffered<T, B>.consumeLeadingLines() where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf {
    if (!this.readBuf.isEmpty()) {
        var i = 0
        while (i < this.readBuf.len()) {
            when (this.readBuf[i]) {
                13u.toUByte(), 10u.toUByte() -> i += 1
                else -> {
                    break
                }
            }
        }
        this.readBuf.advance(i)
    }
}

public fun <Incoming, Outgoing, T, B, S> Buffered<T, B>.parse(cx: Context, parseCtx: ParseContext, parseSFn: (ParseStream) -> Result<S>): Poll<io.github.kotlinmania.ramahttpcore.error.Result<ParsedMessage<Incoming>>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf, S : Http1Transaction<Incoming, Outgoing> {
    while (true) {
        when (val matchVal = when (val tryResult = parseHeaders<Incoming, Outgoing, S>(this.readBuf, this.partialLen, ParseContext(reqMethod = parseCtx.reqMethod, h1ParserConfig = parseCtx.h1ParserConfig.clone(), h1MaxHeaders = parseCtx.h1MaxHeaders, h09Responses = parseCtx.h09Responses, onInformational = parseCtx.onInformational, extensions = parseCtx.extensions), parseSFn)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()); else -> error("Unexpected Result variant: $tryResult") }) {
            null -> {
                val max = this.readBufStrategy.max()
                val currLen = this.readBuf.len()
                if (currLen >= max) {
                    debug("max_buf_size ({}) reached, closing", max)
                    return Poll.Ready(Result.Err(io.github.kotlinmania.ramahttpcore.error.Error.newTooLarge()))
                }
                if (currLen > 0) {
                    trace("partial headers; {} bytes so far", currLen)
                    this.partialLen = currLen
                } else {
                    // 1xx gobled some bytes
                    this.partialLen = null
                }
            }
            else -> {
                val msg = matchVal
                debug("parsed {} headers", msg.head.headers.len())
                this.partialLen = null
                return Poll.Ready(Result.Ok(msg))
            }
        }
        if (when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(this.pollReadFromIo(cx)).mapErr({ io.github.kotlinmania.ramahttpcore.error.Error.newIo(it) })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) } == 0) {
            trace("parse eof")
            return Poll.Ready(Result.Err(io.github.kotlinmania.ramahttpcore.error.Error.newIncomplete()))
        }
    }
}

public fun <T, B> Buffered<T, B>.pollReadFromIo(cx: Context): Poll<Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf {
    this.readBlocked = false
    val next = this.readBufStrategy.next()
    if (this.readBufRemainingMut() < next) {
        this.readBuf.reserve(next)
    }
    // SAFETY: ReadBuf and pollRead promise not to set any uninitialized
    // bytes onto `dst`.
    val dst = this.readBuf.chunkMut().asUninitSliceMut()
    val buf = ReadBuf.uninit(dst)
    return run {
        val matchVal = Pin.new(this.io).pollRead(cx, buf)
        when {
            matchVal is Poll.Ready && matchVal.value is Result.Ok -> {
                val n = buf.filled().len()
                trace("received {} bytes", n)
                run {
                    // Safety: we just read that many bytes into the
                    // uninitialized part of the buffer, so this is okay.
                    // @tokio pls give me back `pollReadBuf` thanks
                    this.readBuf.advanceMut(n)
                }
                this.readBufStrategy.record(n)
                Poll.Ready(Result.Ok(n))
            }
            matchVal == Poll.Pending -> {
                this.readBlocked = true
                Poll.Pending
            }
            matchVal is Poll.Ready && matchVal.value is Result.Err -> {
                val e = matchVal.value.errValue()
                Poll.Ready(Result.Err(e))
            }
            else -> error("unreachable")
        }
    }
}

public fun <T, B> Buffered<T, B>.intoInner(): Pair<T, Bytes> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf = Pair(this.io, this.readBuf.freeze())

public fun <T, B> Buffered<T, B>.ioMut(): kotlin.reflect.KMutableProperty0<T> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf {
    return this::io
}

public fun <T, B> Buffered<T, B>.isReadBlocked(): Boolean where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf = this.readBlocked

public fun <T, B> Buffered<T, B>.pollFlush(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf {
    return if (this.flushPipeline && !this.readBuf.isEmpty()) {
        Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    } else if (this.writeBuf.remaining() == 0) {
        Pin.new(this.io).pollFlush(cx)
    } else {
        val MAX_WRITEV_BUFS: Int = 64
        if (
            when (this.writeBuf.strategy) {
                WriteStrategy.Flatten -> true
                else -> false
            }
        ) {
            return this.pollFlushFlattened(cx)
        }
        while (true) {
            val n = run {
                val iovs = run { val repeatElem0 = IoSlice.new(listOf()); MutableList(MAX_WRITEV_BUFS) { repeatElem0 } }
                val len = this.writeBuf.chunksVectored(iovs)
                when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(Pin.new(this.io).pollWriteVectored(cx, iovs[0 until len]))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
            }
            // Note(eliza): we have to do this manually because
            // `pollWriteBuf` doesn't exist in Tokio 0.3 yet...when
            // `pollWriteBuf` comes back, the manual advance will need to leave!
            this.writeBuf.advance(n)
            debug("flushed {} bytes", n)
            if (this.writeBuf.remaining() == 0) {
                break
            } else if (n == 0) {
                trace("write returned zero, but {} bytes remaining", this.writeBuf.remaining())
                return Poll.Ready(Result.Err(ErrorKind.WriteZero.into()))
            }
        }
        Pin.new(this.io).pollFlush(cx)
    }
}

/**
 * Specialized version of `flush` when strategy is Flatten.
 *
 * Since all buffered bytes are flattened into the single headers buffer,
 * that skips some bookkeeping around using multiple buffers.
 */
public fun <T, B> Buffered<T, B>.pollFlushFlattened(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf {
    while (true) {
        val n = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(Pin.new(this.io).pollWrite(cx, this.writeBuf.headers.chunk()))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
        debug("flushed {} bytes", n)
        this.writeBuf.headers.advance(n)
        if (this.writeBuf.headers.remaining() == 0) {
            this.writeBuf.headers.reset()
            break
        } else if (n == 0) {
            trace("write returned zero, but {} bytes remaining", this.writeBuf.remaining())
            return Poll.Ready(Result.Err(ErrorKind.WriteZero.into()))
        }
    }
    return Pin.new(this.io).pollFlush(cx)
}

// Note: This trait is old... at least rename to PollBytes or something...
public interface MemRead {
    public fun readMem(cx: Context, len: Int): Poll<Result<Bytes, io.github.kotlinmania.rustlang.core.io.error.Error>>
}

public fun <T, B> Buffered<T, B>.readMem(cx: Context, len: Int): Poll<Result<Bytes, io.github.kotlinmania.rustlang.core.io.error.Error>> where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf {
    return if (!this.readBuf.isEmpty()) {
        val n = minOf(len, this.readBuf.len())
        Poll.Ready(Result.Ok(this.readBuf.splitTo(n).freeze()))
    } else {
        val n1 = when (val tryResult = io.github.kotlinmania.ramahttpcore.h2.ready(this.pollReadFromIo(cx))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
        Poll.Ready(Result.Ok(this.readBuf.splitTo(minOf(len, n1)).freeze()))
    }
}

public class BufferedMemReadAdapter<T, B>(
    public val value: Buffered<T, B>,
) : MemRead where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf {
    public override fun readMem(cx: Context, len: Int): Poll<Result<Bytes, io.github.kotlinmania.rustlang.core.io.error.Error>> = this.value.readMem(cx, len)
}

public fun <T, B> Buffered<T, B>.asMemRead(): MemRead where T : AsyncRead, T : AsyncWrite, T : ExtensionsMut, B : Buf = BufferedMemReadAdapter<T, B>(this)

public sealed class ReadStrategy {
    public data class Adaptive(
        public var decreaseNow: Boolean,
        public var next: Int,
        public var max: Int,
    ) : ReadStrategy()
    public data class Exact(
        public var value: Int,
    ) : ReadStrategy()

    public open fun next(): Int =
        when (this) {
            is ReadStrategy.Adaptive -> {
                val next = this.next
                next
            }
            is ReadStrategy.Exact -> {
                val (exact) = this
                exact
            }
        }

    public open fun max(): Int =
        when (this) {
            is ReadStrategy.Adaptive -> {
                val max = this.max
                max
            }
            is ReadStrategy.Exact -> {
                val (exact) = this
                exact
            }
        }

    public open fun record(bytesRead: Int) {
        when (this) {
            is ReadStrategy.Adaptive -> {
                var decreaseNow = this.decreaseNow
                var next = this.next
                val max = this.max
                if (bytesRead >= next) {
                    next = minOf(incrPowerOfTwo(next), max)
                    decreaseNow = false
                } else {
                    val decrTo = prevPowerOfTwo(next)
                    if (bytesRead < decrTo) {
                        if (decreaseNow) {
                            next = maxOf(decrTo, INIT_BUFFER_SIZE)
                            decreaseNow = false
                        } else {
                            // Decreasing is a two "record" process.
                            decreaseNow = true
                        }
                    } else {
                        // A read within the current range should cancel
                        // a potential decrease, since we just saw proof
                        // that we still need this size.
                        decreaseNow = false
                    }
                }
            }
            is ReadStrategy.Exact -> Unit
        }
    }

    public companion object {
        public fun withMax(max: Int): ReadStrategy = ReadStrategy.Adaptive(decreaseNow = false, next = INIT_BUFFER_SIZE, max = max)

        public fun default(): ReadStrategy = ReadStrategy.withMax(DEFAULT_MAX_BUFFER_SIZE)
    }
}

internal fun incrPowerOfTwo(n: Int): Int = n.saturatingMul(2)

internal fun prevPowerOfTwo(n: Int): Int {
    // Only way this shift can underflow is if n is less than 4.
    // (Which would means `Int.MAX >> 64` and underflowed!)
    check(n >= 4)
    return ((UInt.MAX_VALUE shr (n.leadingZeros() + 2u).toInt()).toInt()) + 1
}

public open class Cursor<T>(
    public var bytes: T,
    public var pos: Int,
) {
    public open fun clone(): Cursor<T> = Cursor(bytes, pos)

    public companion object {
        public fun new(bytes: List<UByte>): Cursor<List<UByte>> = Cursor(bytes = bytes, pos = 0)
    }
}

/**
 * If we've advanced the position a bit in this cursor, and wish to
 * extend the underlying vector, we may wish to unshift the "read" bytes
 * off, and move everything else over.
 */
public fun Cursor<Vec<UByte, Global>>.maybeUnshift(additional: Int) {
    if (this.pos == 0) {
        // nothing to do
        return
    }
    if (this.bytes.capacity() - this.bytes.len() >= additional) {
        // there's room!
        return
    }
    this.bytes.drain(run { val rStart: Int = 0; val rEnd: Int = this.pos; object : RangeBounds<Int> { override fun startBound(): Bound<Int> = Bound.Included(rStart); override fun endBound(): Bound<Int> = Bound.Excluded(rEnd) } })
    this.pos = 0
}

public fun Cursor<Vec<UByte, Global>>.reset() {
    this.pos = 0
    this.bytes.clear()
}

public fun Cursor<List<UByte>>.fmt(f: StringBuilder): Result<Unit, Error> =
    run {
        debugStructNew(f, "Cursor")
            .field("pos", this.pos)
            .field("len", this.bytes.len())
            .finish()
        Result.Ok<Unit, Error>(Unit)
    }

public fun Cursor<List<UByte>>.remaining(): Int = this.bytes.len() - this.pos

public fun Cursor<List<UByte>>.chunk(): List<UByte> = this.bytes[this.pos until this.bytes.size]

public fun Cursor<List<UByte>>.advance(cnt: Int) {
    check(this.pos + cnt <= this.bytes.len())
    this.pos += cnt
}

// an internal buffer to collect writes before flushes
public open class WriteBuf<B> internal constructor(
    headersCtorArg: Cursor<Vec<UByte, Global>>,
    public var maxBufSize: Int,
    /**
     * Deque of user buffers if strategy is Queue
     */
    public var queue: BufList<B>,
    @set:kotlin.jvm.JvmName("assignStrategyField") public var strategy: WriteStrategy,
) {
    /**
     * Re-usable buffer that holds message headers
     */
    public var headers: Cursor<Vec<UByte, Global>> = headersCtorArg
        internal set

    public companion object {
        public operator fun <B> invoke(
            headers: Cursor<Vec<UByte, Global>>,
            maxBufSize: Int,
            queue: BufList<B>,
            strategy: WriteStrategy,
        ): WriteBuf<B> = WriteBuf<B>(
            headersCtorArg = headers,
            maxBufSize = maxBufSize,
            queue = queue,
            strategy = strategy,
        )

        public fun <B : Buf> new(strategy: WriteStrategy): WriteBuf<B> = WriteBuf(headers = Cursor.new(Vec.withCapacity(INIT_BUFFER_SIZE)), maxBufSize = DEFAULT_MAX_BUFFER_SIZE, queue = BufList.new(), strategy = strategy)
    }
}

public fun <B> WriteBuf<B>.setStrategy(strategy: WriteStrategy) where B : Buf {
    this.strategy = strategy
}

public fun <B, BB : Buf> WriteBuf<B>.buffer(buf: BB) where B : Buf {
    check(buf.hasRemaining())
    when (this.strategy) {
        WriteStrategy.Flatten -> {
            val head = this.headersMut()
            head.maybeUnshift(buf.remaining())
            trace("buffer.flatten: head.remaining = {}; buf.remaining: {}", head.remaining(), buf.remaining())
            // perf: This is a little faster than <Vec as BufMut>>::put,
            // but accomplishes the same result.
            while (true) {
                val adv = run {
                    val slice = buf.chunk()
                    if (slice.isEmpty()) {
                        return
                    }
                    head.bytes.extendFromSlice(slice)
                    slice.len()
                }
                buf.advance(adv)
            }
        }
        WriteStrategy.Queue -> {
            trace("buffer.queue: head.remaining = {}; buf.remaining: {}", this.remaining(), buf.remaining())
            this.queue.push(buf.into())
        }
    }
}

public fun <B> WriteBuf<B>.canBuffer(): Boolean where B : Buf =
    when (this.strategy) {
        WriteStrategy.Flatten -> this.remaining() < this.maxBufSize
        WriteStrategy.Queue -> {
            this.queue.bufsCnt() < MAX_BUF_LIST_BUFFERS && this.remaining() < this.maxBufSize
        }
    }

public fun <B> WriteBuf<B>.headersMut(): Cursor<Vec<UByte, Global>> where B : Buf {
    check(!this.queue.hasRemaining())
    return this.headers
}

public fun <B : Buf> WriteBuf<B>.fmt(f: StringBuilder): Result<Unit, Error> =
    run {
        debugStructNew(f, "WriteBuf")
            .field("remaining", this.remaining())
            .field("strategy", this.strategy)
            .finish()
        Result.Ok<Unit, Error>(Unit)
    }

public fun <B : Buf> WriteBuf<B>.remaining(): Int = this.headers.remaining() + this.queue.remaining()

public fun <B : Buf> WriteBuf<B>.chunk(): List<UByte> {
    val headers = this.headers.chunk()
    return if (!headers.isEmpty()) {
        headers
    } else {
        this.queue.chunk()
    }
}

public fun <B : Buf> WriteBuf<B>.advance(cnt: Int) {
    val hrem = this.headers.remaining()
    when (kmCompareValues(hrem, cnt).let { cmpSign ->
        when {
            cmpSign < 0 -> Ordering.Less
            cmpSign > 0 -> Ordering.Greater
            else -> Ordering.Equal
        }
    }) {
        Ordering.Equal -> this.headers.reset()
        Ordering.Greater -> this.headers.advance(cnt)
        Ordering.Less -> {
            val qcnt = cnt - hrem
            this.headers.reset()
            this.queue.advance(qcnt)
        }
    }
}

public fun <B : Buf> WriteBuf<B>.chunksVectored(dst: MutableList<IoSlice>): Int {
    val n = this.headers.chunksVectored(dst)
    return this.queue.chunksVectored(dst.subList(n, dst.size)) + n
}

public sealed class WriteStrategy {
    public data object Flatten : WriteStrategy()
    public data object Queue : WriteStrategy()

    private fun kmDiscriminant(): Int =
        when (this) {
            Flatten -> 0
            Queue -> 1
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()
}
