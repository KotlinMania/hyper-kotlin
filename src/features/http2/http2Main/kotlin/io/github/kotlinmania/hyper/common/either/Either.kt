// port-lint: source common/either.rs
package io.github.kotlinmania.hyper.common.either

import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

public fun <F1, F2> Either.Companion.left(fut: F1): Either<F1, F2> = Either.Left(fut = fut)

public fun <F1, F2> Either.Companion.right(fut: F2): Either<F1, F2> = Either.Right(fut = fut)

public fun <Output, F1, F2> Either<F1, F2>.poll(cx: Context): Poll<Output> where F1 : Future<Output>, F2 : Future<Output> =
    when (val matchVal = this.project()) {
        is EitherProj.Left -> {
            val fut = matchVal.fut
            fut.poll(cx)
        }
        is EitherProj.Right -> {
            val fut1 = matchVal.fut
            fut1.poll(cx)
        }
    }
