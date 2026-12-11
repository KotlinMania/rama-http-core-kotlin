// port-lint: source h2/proto/streams/flow_control.rs
package io.github.kotlinmania.ramahttpcore.h2.proto.streams.flowcontrol

import io.github.kotlinmania.ramacore.telemetry.tracing.trace
import io.github.kotlinmania.ramahttpcore.h2.proto.MAX_WINDOW_SIZE
import io.github.kotlinmania.ramahttpcore.h2.proto.WindowSize
import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.rustlang.core.cmp.Ordering
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.mem.kmPartialCompareValues
import io.github.kotlinmania.rustlang.core.num.checkedAdd
import io.github.kotlinmania.rustlang.core.num.checkedSub
import io.github.kotlinmania.rustlang.core.num.overflowingAdd
import io.github.kotlinmania.rustlang.core.result.Result

// We don't want to send WINDOW_UPDATE frames for tiny changes, but instead
// aggregate them when the changes are significant. Many implementations do
// this by keeping a "ratio" of the update version the allowed window size.
//
// While some may wish to represent this ratio as percentage, using a f32,
// we skip having to deal with float math and stick to integers. To do so,
// the "ratio" is represented by 2 i32s, split into the numerator and
// denominator. For example, a 50% ratio is simply represented as 1/2.
//
// An example applying this ratio: If a stream has an allowed window size of
// 100 bytes, WINDOW_UPDATE frames are scheduled when the unclaimed change
// becomes greater than 1/2, or 50 bytes.
public val UNCLAIMED_NUMERATOR: Int = 1

public val UNCLAIMED_DENOMINATOR: Int = 2

public open class FlowControl(
    /**
     * Window the peer knows about.
     *
     * This can go negative if a SETTINGS_INITIAL_WINDOW_SIZE is received.
     *
     * For example, say the peer sends a request and uses 32kb of the window.
     * We send a SETTINGS_INITIAL_WINDOW_SIZE of 16kb. The peer has to adjust
     * its understanding of the capacity of the window, and that would be:
     *
     * ```kotlin
     * default(64kb) - used(32kb) - settingsDiff(64kb - 16kb): - 16kb
     * ```
     */
    internal var windowSize: Window,
    /**
     * Window that we know about.
     *
     * This can go negative if a user declares a smaller target window than
     * the peer knows about.
     */
    internal var available: Window,
) {
    public open fun clone(): FlowControl = FlowControl(windowSize, available)

    override fun toString(): String = "FlowControl(windowSize=$windowSize, available=$available)"

    /**
     * Returns the window size as known by the peer
     */
    public open fun windowSize(): WindowSize = this.windowSize.asSize()

    /**
     * Returns the window size available to the consumer
     */
    public open fun available(): Window = this.available

    /**
     * Returns true if there is unavailable window capacity
     */
    public open fun hasUnavailable(): Boolean {
        if (this.windowSize < 0) {
            return false
        }
        return this.windowSize > this.available
    }

    public open fun claimCapacity(capacity: WindowSize): Result<Unit, Reason> = this.available.decreaseBy(capacity)

    public open fun assignCapacity(capacity: WindowSize): Result<Unit, Reason> = this.available.increaseBy(capacity)

    /**
     * If a WINDOW_UPDATE frame should be sent, returns a positive number
     * representing the increment to be used.
     *
     * If there is no available bytes to be reclaimed, or the number of
     * available bytes does not reach the threshold, this returns `None`.
     *
     * This represents pending outbound WINDOW_UPDATE frames.
     */
    public open fun unclaimedCapacity(): WindowSize? {
        val available = this.available
        if (this.windowSize >= available) {
            return null
        }
        val unclaimed = available.value - this.windowSize.value
        val threshold = this.windowSize.value / UNCLAIMED_DENOMINATOR * UNCLAIMED_NUMERATOR
        return if (unclaimed < threshold) {
            null
        } else {
            unclaimed.toUInt()
        }
    }

    /**
     * Increase the window size.
     *
     * This is called after receiving a WINDOW_UPDATE frame
     */
    public open fun incWindow(sz: WindowSize): Result<Unit, Reason> {
        val (value, overflow) = this.windowSize.value.overflowingAdd(sz.toInt())
        if (overflow) {
            return Result.Err<Unit, Reason>(Reason.FLOW_CONTROL_ERROR)
        }
        if (value > MAX_WINDOW_SIZE.toInt()) {
            return Result.Err<Unit, Reason>(Reason.FLOW_CONTROL_ERROR)
        }
        trace("inc_window; sz={}; old={}; new={}", sz, this.windowSize, value)
        this.windowSize = Window(value)
        return Result.Ok<Unit, Reason>(Unit)
    }

    /**
     * Decrement the send-side window size.
     *
     * This is called after receiving a SETTINGS frame with a lower
     * INITIAL_WINDOW_SIZE value.
     */
    public open fun decSendWindow(sz: WindowSize): Result<Unit, Reason> {
        trace("dec_window; sz={}; window={}, available={}", sz, this.windowSize, this.available)
        // ~~This should not be able to overflow `windowSize` from the bottom.~~ wrong. it can.
        when (val tryResult = this.windowSize.decreaseBy(sz)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, Reason>(tryResult.errValue())
        }
        return Result.Ok<Unit, Reason>(Unit)
    }

    /**
     * Decrement the recv-side window size.
     *
     * This is called after receiving a SETTINGS ACK frame with a lower
     * INITIAL_WINDOW_SIZE value.
     */
    public open fun decRecvWindow(sz: WindowSize): Result<Unit, Reason> {
        trace("dec_recv_window; sz={}; window={}, available={}", sz, this.windowSize, this.available)
        // This should not be able to overflow `windowSize` from the bottom.
        when (val tryResult = this.windowSize.decreaseBy(sz)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, Reason>(tryResult.errValue())
        }
        when (val tryResult = this.available.decreaseBy(sz)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, Reason>(tryResult.errValue())
        }
        return Result.Ok<Unit, Reason>(Unit)
    }

    /**
     * Decrements the window reflecting data has actually been sent. The caller
     * must ensure that the window has capacity.
     */
    public open fun sendData(sz: WindowSize): Result<Unit, Reason> {
        trace("send_data; sz={}; window={}; available={}", sz, this.windowSize, this.available)
        // If send size is zero it's meaningless to update flow control window
        if (sz > 0u) {
            // Ensure that the argument is correct
            check(this.windowSize.value >= sz.toInt())
            // Update values
            when (val tryResult = this.windowSize.decreaseBy(sz)) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err<Unit, Reason>(tryResult.errValue())
            }
            when (val tryResult = this.available.decreaseBy(sz)) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err<Unit, Reason>(tryResult.errValue())
            }
        }
        return Result.Ok<Unit, Reason>(Unit)
    }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<FlowControl> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "FlowControl",
                    fields = listOf(
                        FieldSpec("windowSize", 4L, 4L),
                        FieldSpec("available", 4L, 4L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    FlowControl(
                        (Window.typeLayout()).readNative(addr),
                        (Window.typeLayout()).readNative(addr + 4L),
                    )
                },
                { addr, value ->
                    (Window.typeLayout()).writeNative(addr, value.windowSize)
                    (Window.typeLayout()).writeNative(addr + 4L, value.available)
                },
            )

        public fun typeLayout(): StructTypeLayout<FlowControl> = TYPE_LAYOUT

        public fun new(): FlowControl = FlowControl(windowSize = Window(0), available = Window(0))
    }
}

/**
 * The current capacity of a flow-controlled Window.
 *
 * This number can go negative when either side has used a certain amount
 * of capacity when the other side advertises a reduction in size.
 *
 * This type tries to centralize the knowledge of addition and subtraction
 * to this capacity, instead of having integer casts throughout the source.
 */
public open class Window(
    public var value: Int,
) {
    public var field0: Int
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): Window = Window(value)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other is Int) return this.eq(other)
        if (other !is Window) return false
        if (this.value != other.value) return false
        return true
    }

    override fun hashCode(): Int = this.value.hashCode()

    public open fun asSize(): WindowSize =
        if (this.value < 0) {
            0u
        } else {
            this.value.toUInt()
        }

    public open fun checkedSize(): WindowSize {
        check(this.value >= 0) { "negative Window" }
        return this.value.toUInt()
    }

    public open fun decreaseBy(other: WindowSize): Result<Unit, Reason> =
        when (val matchVal = this.value.checkedSub(other.toInt())) {
            null -> {
                Result.Err<Unit, Reason>(Reason.FLOW_CONTROL_ERROR)
            }
            else -> {
                val v = matchVal
                this.value = v
                Result.Ok<Unit, Reason>(Unit)
            }
        }

    public open fun increaseBy(other: WindowSize): Result<Unit, Reason> {
        val other1 = when (val tryResult = this.add(other)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, Reason>(tryResult.errValue()) }
        this.value = other1.value
        return Result.Ok<Unit, Reason>(Unit)
    }

    public open fun add(other: WindowSize): Result<Window, Reason> =
        when (val matchVal = this.value.checkedAdd(other.toInt())) {
            null -> {
                Result.Err<Window, Reason>(Reason.FLOW_CONTROL_ERROR)
            }
            else -> {
                val v = matchVal
                Result.Ok<Window, Reason>(Window(v))
            }
        }

    public open fun eq(other: Int): Boolean =
        if (this.value < 0) {
            false
        } else {
            ((this.value) == other)
        }

    public open fun partialCmp(other: Int): Ordering? =
        if (this.value < 0) {
            Ordering.Less
        } else {
            kmPartialCompareValues((this.value), other)?.let { cmpSign ->
                when {
                    cmpSign < 0 -> Ordering.Less
                    cmpSign > 0 -> Ordering.Greater
                    else -> Ordering.Equal
                }
            }
        }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> =
        run {
            f.append((this.value).toString())
            Result.Ok<Unit, Error>(Unit)
        }

    public open operator fun compareTo(other: Int): Int =
        when (this.partialCmp(other)) {
            Ordering.Less -> -1
            Ordering.Greater -> 1
            else -> 0
        }

    override fun toString(): String = StringBuilder().also { this.fmt(it) }.toString()

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<Window> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "Window",
                    fields = listOf(
                        FieldSpec("value", 4L, 4L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    Window(
                        (PrimitiveLayouts.I32).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.I32).writeNative(addr, value.value)
                },
            )

        public fun typeLayout(): StructTypeLayout<Window> = TYPE_LAYOUT
    }
}

public fun Int.Companion.from(w: Window): Int = w.value
