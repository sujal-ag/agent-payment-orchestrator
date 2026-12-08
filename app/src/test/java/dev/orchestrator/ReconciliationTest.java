package dev.orchestrator;

import dev.orchestrator.rail.CardRail;
import dev.orchestrator.rail.RailName;
import dev.orchestrator.reconciliation.Reconciliation;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/** T10: drift injected on purpose, and the exact finding expected for it. */
class ReconciliationTest extends StackTest {

    @Autowired Reconciliation reconciliation;
    @Autowired CardRail card;

    private final LocalDate today = LocalDate.now(ZoneOffset.UTC);

    @Test
    void t10_ledgerRowsDeletedForACardPayment() {
        var agent = agent(10_000);
        UUID payment = pay(agent, merchant(null), 250, RailName.CARD);
        assertClean();

        withoutLedgerRows(payment, () -> {
            assertThat(daily().findings()).extracting("rail", "kind", "paymentId")
                    .containsExactly(tuple(RailName.CARD, "MISSING_IN_LEDGER", payment));
            assertThat(realtime().findings()).extracting("rail", "kind", "paymentId")
                    .containsExactly(tuple(RailName.CARD, "MISSING_IN_LEDGER", payment));
        });
        assertClean();
    }

    @Test
    void t10_ledgerRowsDeletedForAStablecoinPayment() {
        var agent = agent(10_000);
        UUID payment = pay(agent, merchant(newWallet()), 300, RailName.STABLECOIN);
        assertClean();

        withoutLedgerRows(payment, () -> {
            assertThat(daily().findings()).extracting("rail", "kind", "paymentId")
                    .containsExactly(tuple(RailName.STABLECOIN, "MISSING_IN_LEDGER", payment));
            assertThat(realtime().findings()).extracting("rail", "kind", "paymentId")
                    .containsExactly(tuple(RailName.STABLECOIN, "MISSING_IN_LEDGER", payment));
        });
    }

    @Test
    void t10_settlementFileWithAnAlteredAmount() {
        var agent = agent(10_000);
        UUID payment = pay(agent, merchant(null), 250, RailName.CARD);
        String attempt = attemptOf(payment);
        String csv = card.settlementCsv(today);
        String altered = csv.replace(attempt + ",250,", attempt + ",260,");
        assertThat(altered).isNotEqualTo(csv);

        var findings = reconciliation.daily(today, altered).findings();

        assertThat(findings).extracting("rail", "kind", "paymentId")
                .containsExactly(tuple(RailName.CARD, "AMOUNT_MISMATCH", payment));
        assertThat(findings.getFirst().details()).containsEntry("ledger_minor", 250L).containsEntry("rail_minor", 260L);
    }

    @Test
    void t10_settlementFileWithAChargeTheLedgerNeverSaw() {
        String csv = card.settlementCsv(today) + today + ",unknown-reference,999,succeeded\n";

        assertThat(reconciliation.daily(today, csv).findings()).extracting("rail", "kind", "paymentId")
                .containsExactly(tuple(RailName.CARD, "MISSING_IN_LEDGER", null));
    }

    @Test
    void t10_settlementFileMissingACharge() {
        var agent = agent(10_000);
        UUID payment = pay(agent, merchant(null), 250, RailName.CARD);
        String attempt = attemptOf(payment);
        String csv = card.settlementCsv(today).lines().filter(line -> !line.contains(attempt))
                .map(line -> line + "\n").reduce("", String::concat);

        assertThat(reconciliation.daily(today, csv).findings()).extracting("rail", "kind", "paymentId")
                .containsExactly(tuple(RailName.CARD, "MISSING_ON_RAIL", payment));
    }

    @Test
    void findingsAreStoredWithTheirRun() {
        String csv = card.settlementCsv(today) + today + ",unknown-reference,999,succeeded\n";

        var run = reconciliation.daily(today, csv);

        assertThat(count("SELECT findings FROM reconciliation_runs WHERE id = ?", run.id())).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM reconciliation_findings WHERE run_id = ? AND kind = 'MISSING_IN_LEDGER'",
                run.id())).isEqualTo(1);
    }

    private void assertClean() {
        assertThat(daily().findings()).isEmpty();
        assertThat(realtime().findings()).isEmpty();
    }

    private Reconciliation.Run daily() {
        return reconciliation.daily(today);
    }

    private Reconciliation.Run realtime() {
        return reconciliation.realtime(Duration.ofMinutes(30), Duration.ZERO);
    }

    private UUID pay(Agent agent, UUID merchant, long amount, RailName rail) {
        var payment = orchestrator.pay(agent.id(), merchant, amount, UUID.randomUUID().toString(), rail).payment();
        assertThat(payment.status()).isEqualTo("SUCCEEDED");
        return payment.id();
    }

    private String attemptOf(UUID payment) {
        return db.sql("SELECT id::text FROM payment_attempts WHERE payment_id = ? AND status = 'SUCCEEDED'")
                .param(payment).query(String.class).single();
    }

    /**
     * The ledger is append-only, so this switches the guard off to simulate a bug or tampering, then puts
     * the rows back so the T9 invariants still hold afterwards.
     */
    private void withoutLedgerRows(UUID payment, Runnable check) {
        db.sql("CREATE TABLE IF NOT EXISTS t10_saved AS SELECT * FROM ledger_entries WITH NO DATA").update();
        db.sql("INSERT INTO t10_saved SELECT * FROM ledger_entries WHERE payment_id = ?").param(payment).update();
        db.sql("ALTER TABLE ledger_entries DISABLE TRIGGER ledger_append_only").update();
        try {
            db.sql("DELETE FROM ledger_entries WHERE payment_id = ?").param(payment).update();
        } finally {
            db.sql("ALTER TABLE ledger_entries ENABLE TRIGGER ledger_append_only").update();
        }
        try {
            check.run();
        } finally {
            db.sql("INSERT INTO ledger_entries OVERRIDING SYSTEM VALUE SELECT * FROM t10_saved WHERE payment_id = ?")
                    .param(payment).update();
            db.sql("DELETE FROM t10_saved WHERE payment_id = ?").param(payment).update();
        }
    }
}
