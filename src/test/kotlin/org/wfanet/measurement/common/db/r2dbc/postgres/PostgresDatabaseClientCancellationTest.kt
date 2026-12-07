/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.common.db.r2dbc.postgres

import com.google.common.truth.Truth.assertThat
import io.r2dbc.spi.Connection
import io.r2dbc.spi.Result
import io.r2dbc.spi.Statement
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.yield
import org.junit.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.mock
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.wfanet.measurement.common.db.r2dbc.DatabaseClient
import org.wfanet.measurement.common.db.r2dbc.ReadContext
import org.wfanet.measurement.common.db.r2dbc.boundStatement
import reactor.core.publisher.Mono
import reactor.core.publisher.MonoSink

class PostgresDatabaseClientCancellationTest {
  @Test
  fun `read transaction close finishes after cancellation`(): Unit = runBlocking {
    verifyClose { it.readTransaction() }
  }

  @Test
  fun `read-write transaction close finishes after cancellation`(): Unit = runBlocking {
    verifyClose { it.readWriteTransaction() }
  }

  @Test
  fun `single-use context close finishes after cancellation`(): Unit = runBlocking {
    verifyClose { it.singleUse() }
  }

  private suspend fun verifyClose(createContext: suspend (DatabaseClient) -> ReadContext) {
    val connection = mock<Connection>()
    val closing = CompletableDeferred<MonoSink<Void>>()
    var closed = false
    whenever(connection.close())
      .thenReturn(Mono.create<Void> { closing.complete(it) }.doOnSuccess { closed = true })
    val context = createContext(PostgresDatabaseClient { connection })
    kotlinx.coroutines.coroutineScope {
      val request = launch { context.close() }
      // Cancel after close has subscribed and is suspended; this must not cancel the publisher.
      val close = withTimeout(5_000) { closing.await() }
      request.cancel()
      close.success()
      request.cancelAndJoin()
      assertThat(request.isCancelled).isTrue()
      assertThat(closed).isTrue()
    }
  }

  @Test
  fun `cancelling transaction startup finishes connection cleanup`(): Unit = runBlocking {
    val connection = mock<Connection>()
    whenever(connection.isAutoCommit).thenReturn(true)
    val beginning = CompletableDeferred<MonoSink<Void>>()
    whenever(connection.beginTransaction(any()))
      .thenReturn(Mono.create<Void> { beginning.complete(it) })
    val closing = CompletableDeferred<MonoSink<Void>>()
    var closed = false
    whenever(connection.close())
      .thenReturn(
        Mono.create<Void> { closing.complete(it) }.doOnSuccess { closed = true },
        Mono.error(IllegalStateException("Connection closed twice")),
      )
    val client = PostgresDatabaseClient { connection }
    val request = launch { client.singleUse().executeQuery(boundStatement("SELECT 1")) }
    val begin = withTimeout(5_000) { beginning.await() }
    request.cancel()
    yield()
    val closedBeforeAcknowledgement = closing.isCompleted
    begin.success()
    val close = withTimeout(5_000) { closing.await() }
    close.success()
    request.cancelAndJoin()
    assertThat(request.isCancelled).isTrue()
    assertThat(closed).isTrue()
    assertThat(closedBeforeAcknowledgement).isFalse()
    verify(connection, times(1)).close()
    verify(connection, times(0)).createStatement(any())
  }

  @Test
  fun `failed transaction startup closes once and preserves the original error`(): Unit =
    runBlocking {
      val connection = mock<Connection>()
      whenever(connection.isAutoCommit).thenReturn(true)
      val failure = IllegalStateException("BEGIN failed")
      whenever(connection.beginTransaction(any())).thenReturn(Mono.error(failure))
      whenever(connection.close())
        .thenReturn(Mono.empty(), Mono.error(IllegalStateException("Connection closed twice")))
      val client = PostgresDatabaseClient { connection }

      val error =
        runCatching { client.singleUse().executeQuery(boundStatement("SELECT 1")) }
          .exceptionOrNull()

      // Coroutine stack-trace recovery can copy the exception; its root cause
      // must still be the BEGIN failure, not a duplicate-close error.
      assertThat(error).hasMessageThat().isEqualTo(failure.message)
      assertThat(generateSequence(error) { it.cause }.last()).isSameInstanceAs(failure)
      verify(connection, times(1)).close()
    }

  @Test
  fun `cancelled query preserves cancellation when closing fails`(): Unit = runBlocking {
    supervisorScope {
      val connection = mock<Connection>()
      val statement = mock<Statement>()
      val querying = CompletableDeferred<Unit>()
      whenever(connection.isAutoCommit).thenReturn(true)
      whenever(connection.beginTransaction(any())).thenReturn(Mono.empty())
      whenever(connection.createStatement("SELECT 1")).thenReturn(statement)
      whenever(statement.execute()).thenReturn(Mono.create<Result> { querying.complete(Unit) })
      val closeFailure = IllegalStateException("Close failed")
      whenever(connection.close()).thenReturn(Mono.error(closeFailure))
      val client = PostgresDatabaseClient { connection }
      val observedError = CompletableDeferred<Throwable?>()
      val request = launch {
        observedError.complete(
          runCatching { client.singleUse().executeQuery(boundStatement("SELECT 1")) }
            .exceptionOrNull()
        )
      }
      withTimeout(5_000) { querying.await() }
      val cancellation = CancellationException("Read cancelled")
      request.cancel(cancellation)

      request.join()
      val error = withTimeout(5_000) { observedError.await() }

      assertThat(error).isInstanceOf(CancellationException::class.java)
      assertThat(generateSequence(error) { it.cause }.last()).isSameInstanceAs(cancellation)
      val suppressedCauses =
        generateSequence(error) { it.cause }
          .flatMap { it.suppressed.asSequence() }
          .map { generateSequence(it) { cause -> cause.cause }.last() }
          .toList()
      assertThat(suppressedCauses).contains(closeFailure)
      verify(connection, times(1)).close()
    }
  }

  @Test
  fun `failed transaction startup preserves original error when closing fails`(): Unit =
    runBlocking {
      val connection = mock<Connection>()
      whenever(connection.isAutoCommit).thenReturn(true)
      val failure = IllegalStateException("BEGIN failed")
      val closeFailure = IllegalStateException("Close failed")
      whenever(connection.beginTransaction(any())).thenReturn(Mono.error(failure))
      whenever(connection.close()).thenReturn(Mono.error(closeFailure))
      val client = PostgresDatabaseClient { connection }

      val error =
        runCatching { client.singleUse().executeQuery(boundStatement("SELECT 1")) }
          .exceptionOrNull()

      assertThat(generateSequence(error) { it.cause }.last()).isSameInstanceAs(failure)
      val suppressedCauses =
        generateSequence(error) { it.cause }
          .flatMap { it.suppressed.asSequence() }
          .map { generateSequence(it) { cause -> cause.cause }.last() }
          .toList()
      assertThat(suppressedCauses).contains(closeFailure)
      verify(connection, times(1)).close()
    }
}
