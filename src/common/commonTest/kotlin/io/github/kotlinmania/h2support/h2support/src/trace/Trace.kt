// port-lint: tests trace.rs
package io.github.kotlinmania.h2support.h2support.src.trace

import io.github.kotlinmania.ramacore.telemetry.tracing.dispatcher.DefaultGuard
import io.github.kotlinmania.rustlang.std.io.stdout
import io.github.kotlinmania.tracingsubscriber.fmt.writer.TestWriter
import io.github.kotlinmania.tracingsubscriber.layer.SubscriberExt
import io.github.kotlinmania.tracingsubscriber.registry
import io.github.kotlinmania.tracingsubscriber.util.SubscriberInitExt
import io.github.kotlinmania.tracingtree.HierarchicalLayer

public fun init(): DefaultGuard {
    val useColors = stdout().isTerminal()
    val layer =
        HierarchicalLayer
            .default()
            .withWriter(TestWriter.default())
            .withIndentLines(true)
            .withAnsi(useColors)
            .withTargets(true)
            .withIndentAmount(2)
    return registry().with(layer).setDefault()
}
