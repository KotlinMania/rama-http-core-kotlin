package io.github.kotlinmania.h2support.h2support.src

private const val TRACE_INIT_TEMPLATE: String = "val guard = trace.init(); val span = prelude.tracing.infoSpan(\"test\", \"{}\", std.thread.current().name().expect(\"test threads must be named\")); val e = span.enter();"

public fun traceInit(): String =
    TRACE_INIT_TEMPLATE
