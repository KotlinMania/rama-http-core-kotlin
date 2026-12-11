// port-lint: source common/task.rs
package io.github.kotlinmania.ramahttpcore.common.task

import io.github.kotlinmania.rustlang.core.convert.Infallible
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

/**
 * A function to help "yield" a future, such that it is re-scheduled immediately.
 *
 * Useful for spin counts, so a future doesn't hog too much time.
 */
public fun yieldNow(cx: Context): Poll<Infallible> {
    cx.waker().wakeByRef()
    return Poll.Pending
}
