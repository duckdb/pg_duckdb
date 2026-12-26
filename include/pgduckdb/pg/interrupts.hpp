#pragma once

namespace pgduckdb::pg {

/*
 * Whether an interrupt is pending that Postgres turns into an error when it processes interrupts: the termination of
 * the backend, a query cancel request (also for statement_timeout and lock_timeout), or transaction_timeout.
 *
 * Postgres only processes interrupts in CHECK_FOR_INTERRUPTS(), which the main thread does not reach while it drives
 * the execution of a DuckDB query or waits for the parallel workers of a scan. That code checks this regularly
 * instead, stops what it is doing and then raises the error (see ThrowQueryInterrupt).
 *
 * A cancel request does not count while cancel interrupts are held off, unless include_held_cancel is set. That is
 * for the callbacks of our CustomScan, which hold them off themselves while DuckDB executes the query.
 */
bool QueryInterruptPending(bool include_held_cancel = false);

/*
 * Makes Postgres process the pending interrupts, which raises their errors.
 */
void ProcessInterrupts();

} // namespace pgduckdb::pg
