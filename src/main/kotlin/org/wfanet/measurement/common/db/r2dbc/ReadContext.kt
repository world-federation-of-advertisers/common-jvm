/*
 * Copyright 2022 The Cross-Media Measurement Authors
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

package org.wfanet.measurement.common.db.r2dbc

import io.r2dbc.spi.Connection
import io.r2dbc.spi.Result
import io.r2dbc.spi.Row
import io.r2dbc.spi.TransactionDefinition
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.reactive.awaitFirstOrNull
import kotlinx.coroutines.reactive.awaitSingle
import kotlinx.coroutines.withContext

/**
 * A transaction context for reading.
 *
 * [close] must be called when done with this context.
 */
interface ReadContext {
  /**
   * Executes a query.
   *
   * @param query a query which produces a single [Result]
   * @return the resulting [Row]s
   */
  suspend fun executeQuery(query: BoundStatement): QueryResult

  /** Closes the underlying [Connection], completing cleanup even if the caller is cancelled. */
  suspend fun close()

  /**
   * Rolls back the transaction state.
   *
   * This transaction context may be reused.
   */
  suspend fun rollback()
}

internal open class ReadContextImpl
protected constructor(
  protected val connection: Connection,
  private val transactionDefinition: TransactionDefinition,
) : ReadContext {

  override suspend fun executeQuery(query: BoundStatement): QueryResult {
    val result: Result = executeInTransaction {
      query.toStatement(connection).execute().awaitSingle()
    }
    return QueryResult(result)
  }

  override suspend fun close() {
    // Returning an acquired connection is cleanup, not cancellable request work. Cancelling the
    // close publisher can leave a pooled connection borrowed after the request has finished.
    withContext(NonCancellable) { connection.close().awaitFirstOrNull() }
  }

  override suspend fun rollback() {
    connection.rollbackTransaction().awaitFirstOrNull()
  }

  /**
   * Executes [block] within the transaction, beginning one if the connection is not already in a
   * transaction.
   */
  protected suspend fun <T> executeInTransaction(block: suspend () -> T): T {
    if (connection.isAutoCommit) {
      beginTransaction(connection, transactionDefinition)
    }
    currentCoroutineContext().ensureActive()
    return block()
  }

  companion object {
    fun create(connection: Connection, transactionDefinition: TransactionDefinition): ReadContext {
      return ReadContextImpl(connection, transactionDefinition)
    }

    suspend fun beginTransaction(connection: Connection, definition: TransactionDefinition) {
      currentCoroutineContext().ensureActive()
      // PostgreSQL may have begun the transaction before the driver receives its acknowledgement.
      // Cancelling BEGIN in that window can leave the driver's cached state at auto-commit, causing
      // pool cleanup to skip rollback and give the next borrower an open read-only transaction.
      // Finish startup so cleanup sees the actual transaction state. Only BEGIN is protected: the
      // query remains cancellable, and cancellation is checked before any query or DML executes.
      // Cancellation here can wait for the database reply; there is no separate startup timeout.
      withContext(NonCancellable) { connection.beginTransaction(definition).awaitFirstOrNull() }
      // The context owns cleanup on failure or cancellation; closing here too can release twice.
      currentCoroutineContext().ensureActive()
    }
  }
}

internal class SingleUseReadContext
private constructor(connection: Connection, transactionDefinition: TransactionDefinition) :
  ReadContextImpl(connection, transactionDefinition) {

  override suspend fun executeQuery(query: BoundStatement): QueryResult {
    val result: Result =
      try {
        executeInTransaction { query.toStatement(connection).execute().awaitSingle() }
      } catch (e: Exception) {
        try {
          close()
        } catch (closeError: Throwable) {
          e.addSuppressed(closeError)
        }
        throw e
      }
    return SingleUseQueryResult(result, ::close)
  }

  companion object {
    fun create(connection: Connection, transactionDefinition: TransactionDefinition): ReadContext {
      return SingleUseReadContext(connection, transactionDefinition)
    }
  }
}
