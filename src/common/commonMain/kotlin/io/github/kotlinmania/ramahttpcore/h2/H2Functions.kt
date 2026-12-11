package io.github.kotlinmania.ramahttpcore.h2

import io.github.kotlinmania.rustlang.core.task.wake.Context

/**
 * Creates a future from a function that returns `Poll`.
 */
internal fun <T> pollFn(f: (Context) -> T): PollFn<(Context) -> T> = PollFn(f)
