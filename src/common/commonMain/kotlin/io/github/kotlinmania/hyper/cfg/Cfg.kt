// port-lint: source cfg.rs
package io.github.kotlinmania.hyper.cfg

private const val CFG_FEATURE_TEMPLATE: String = "\$(\$item) *"

private const val CFG_PROTO_TEMPLATE: String = "cfgFeature { \$(\$item) * }"

internal fun cfgFeature(meta: String = "", item: String = ""): String =
    if (meta.isEmpty()) {
        CFG_FEATURE_TEMPLATE.replace("\$item", item)
    } else {
        CFG_FEATURE_TEMPLATE.replace("\$item", item)
    }

internal fun cfgProto(item: String = ""): String =
    CFG_PROTO_TEMPLATE.replace("\$item", item)
