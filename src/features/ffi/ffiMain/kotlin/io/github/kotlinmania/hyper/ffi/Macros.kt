// port-lint: source ffi/macros.rs
package io.github.kotlinmania.hyper.ffi

private const val FFI_FN_TEMPLATE: String = "\$() * public extern \"C\" fun \$name(\$(\$arg: \$argTy), *) -> \$ret { import std.panic.{ this, AssertUnwindSafe }; when panic.catchUnwind(AssertUnwindSafe(move || \$body)) { Ok(v) -> v, Err(unused) -> { \$default } } }"

private const val FFI_FN_TEMPLATE_1: String = "ffiFn(\$() * fun \$name(\$(\$arg: \$argTy), *) -> \$ret \$body ? = { eprintln(\"panic unwind caught, aborting\"); std.process.abort() });"

private const val FFI_FN_TEMPLATE_2: String = "ffiFn(\$() * fun \$name(\$(\$arg: \$argTy), *) -> () \$body ? = \$default);"

private const val FFI_FN_TEMPLATE_3: String = "ffiFn(\$() * fun \$name(\$(\$arg: \$argTy), *) -> () \$body);"

private const val NON_NULL_TEMPLATE: String = "{ debugAssert(!\$ptr.isNull(), \"{:?} must not be null\", stringify(\$ptr)); ifBranch \$ptr.isNull() { ret \$err; } unsafe { \$eval } }"

private const val NON_NULL_TEMPLATE_1: String = "{ nonNull(\$ptr, * \$ptr, \$err) }"

private const val NON_NULL_TEMPLATE_2: String = "{ nonNull(\$ptr, * \$ptr, \$err) }"

private const val NON_NULL_TEMPLATE_3: String = "{ nonNull(\$ptr, Box.fromRaw(\$ptr), \$err) }"

private const val NON_NULL_TEMPLATE_4: String = "{ nonNull(\$ptr, Arc.fromRaw(\$ptr), \$err) }"

internal fun ffiFn(doc: String = "", name: String = "", arg: String = "", argTy: String = "", ret: String = "", body: String = "", default: String = "", clause: String = ""): String =
    when {
        clause == "# - > ? =" && doc.isNotEmpty() && name.isNotEmpty() && arg.isNotEmpty() && argTy.isNotEmpty() && ret.isNotEmpty() && body.isNotEmpty() && default.isNotEmpty() -> arrayOf("\$name" to name, "\$arg" to arg, "\$argTy" to argTy, "\$ret" to ret, "\$body" to body, "\$default" to default).fold(FFI_FN_TEMPLATE) { acc0, (k0, v0) -> acc0.replace(k0, v0) }
        clause == "# - >" && doc.isNotEmpty() && name.isNotEmpty() && arg.isNotEmpty() && argTy.isNotEmpty() && ret.isNotEmpty() && body.isNotEmpty() -> arrayOf("\$name" to name, "\$arg" to arg, "\$argTy" to argTy, "\$ret" to ret, "\$body" to body).fold(FFI_FN_TEMPLATE_1) { acc0, (k0, v0) -> acc0.replace(k0, v0) }
        clause == "# ? =" && doc.isNotEmpty() && name.isNotEmpty() && arg.isNotEmpty() && argTy.isNotEmpty() && body.isNotEmpty() && default.isNotEmpty() -> arrayOf("\$name" to name, "\$arg" to arg, "\$argTy" to argTy, "\$body" to body, "\$default" to default).fold(FFI_FN_TEMPLATE_2) { acc0, (k0, v0) -> acc0.replace(k0, v0) }
        clause == "#" && doc.isNotEmpty() && name.isNotEmpty() && arg.isNotEmpty() && argTy.isNotEmpty() && body.isNotEmpty() -> arrayOf("\$name" to name, "\$arg" to arg, "\$argTy" to argTy, "\$body" to body).fold(FFI_FN_TEMPLATE_3) { acc0, (k0, v0) -> acc0.replace(k0, v0) }
        else -> ""
    }

internal fun nonNull(ptr: String = "", eval: String = "", err: String = "", clause: String = ""): String =
    when {
        clause == "& * ? =" && ptr.isNotEmpty() && err.isNotEmpty() -> arrayOf("\$ptr" to ptr, "\$err" to err).fold(NON_NULL_TEMPLATE_1) { acc0, (k0, v0) -> acc0.replace(k0, v0) }
        clause == "& var * ? =" && ptr.isNotEmpty() && err.isNotEmpty() -> arrayOf("\$ptr" to ptr, "\$err" to err).fold(NON_NULL_TEMPLATE_2) { acc0, (k0, v0) -> acc0.replace(k0, v0) }
        clause == "Box fromRaw ? =" && ptr.isNotEmpty() && err.isNotEmpty() -> arrayOf("\$ptr" to ptr, "\$err" to err).fold(NON_NULL_TEMPLATE_3) { acc0, (k0, v0) -> acc0.replace(k0, v0) }
        clause == "Arc fromRaw ? =" && ptr.isNotEmpty() && err.isNotEmpty() -> arrayOf("\$ptr" to ptr, "\$err" to err).fold(NON_NULL_TEMPLATE_4) { acc0, (k0, v0) -> acc0.replace(k0, v0) }
        ptr.isNotEmpty() && eval.isNotEmpty() && err.isNotEmpty() -> arrayOf("\$ptr" to ptr, "\$eval" to eval, "\$err" to err).fold(NON_NULL_TEMPLATE) { acc0, (k0, v0) -> acc0.replace(k0, v0) }
        else -> ""
    }
