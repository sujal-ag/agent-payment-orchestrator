package dev.orchestrator;

import org.springframework.transaction.support.TransactionSynchronizationManager;

/** No DB transaction or lock may be held across a network call to a rail. */
final class TxGuard {
    static void assertNoTransaction() {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("Rail call attempted inside a database transaction");
        }
    }
}
