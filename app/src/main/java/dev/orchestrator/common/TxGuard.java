package dev.orchestrator.common;

import org.springframework.transaction.support.TransactionSynchronizationManager;

/** No DB transaction or lock may be held across a network call to a rail. */
public final class TxGuard {
    public static void assertNoTransaction() {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("Rail call attempted inside a database transaction");
        }
    }
}
