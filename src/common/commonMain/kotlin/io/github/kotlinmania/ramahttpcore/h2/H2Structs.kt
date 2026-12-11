package io.github.kotlinmania.ramahttpcore.h2

import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

/**
 * The future created by `pollFn`.
 */
public open class PollFn<F>(
    public var value: F,
) {
    public var field0: F
        get() = value
        set(v) {
            value = v
        }

    public companion object
}

public fun <T> (PollFn<(Context) -> Poll<T>>).poll(cx: Context): Poll<T> = (this.value)(cx)
