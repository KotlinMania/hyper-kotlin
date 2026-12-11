// port-lint: source trace.rs
package io.github.kotlinmania.hyper.trace

import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout

//
// This ZST (zero sized type) marker only exists when the tracing flag is not
// active.
// This module allows `unusedMacros`. Similarly, we allow dead code in case
// none of the macros exported by this module are used elsewhere.
// This type is marked as a `@mustUse` type not for its own semantic
// constraints, but to enforce consistency with code paths associated with
// the `tracing` feature flag.

/**
 * A type representing a RAII guard from a disabled tracing span.
 *
 * When the `tracing` feature flag is not active we do not enter tracing
 * spans. This type does nothing when dropped, and does not guard any
 * resources.
 *
 * This helps avoid expressions that conditionally compile to either `()` or
 * `tracing.span.Entered` depending on which feature flags are enabled.
 */
public open class Disabled {
    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<Disabled> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "Disabled",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    Disabled()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<Disabled> = TYPE_LAYOUT
    }
}
