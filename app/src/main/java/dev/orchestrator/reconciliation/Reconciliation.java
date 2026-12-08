package dev.orchestrator.reconciliation;

import dev.orchestrator.payment.PaymentMetrics;
import dev.orchestrator.rail.Attempt;
import dev.orchestrator.rail.CardRail;
import dev.orchestrator.rail.RailName;
import dev.orchestrator.rail.SettlementRail;
import dev.orchestrator.rail.StablecoinRail;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Compares the ledger with what the rails say happened.
 * <ul>
 * <li>MISSING_IN_LEDGER: the rail moved money that the ledger does not record.</li>
 * <li>MISSING_ON_RAIL: the ledger records money that the rail never moved.</li>
 * <li>AMOUNT_MISMATCH: both agree it happened, not on how much.</li>
 * <li>STATUS_MISMATCH: they disagree on whether it succeeded, and the record exists on both sides.</li>
 * </ul>
 * Rails are only read here, never written to. Findings are reported, not repaired: a person decides.
 */
@Service
public class Reconciliation {

    public record Finding(RailName rail, String kind, UUID paymentId, Map<String, Object> details) {}

    public record Run(UUID id, String kind, String period, List<Finding> findings, int unreachable) {}

    private record Result(List<Finding> findings, int unreachable) {}

    private record CsvRow(String reference, long amountMinor, String status) {}

    /** An attempt as recorded here. ledgerMinor is what the ledger credited to the rail's clearing account. */
    private record Recorded(UUID id, UUID paymentId, UUID merchantId, long amountMinor, RailName rail, int attemptNo,
            String status, String txHash, Long ledgerMinor) {
        Attempt attempt() {
            return new Attempt(id, paymentId, merchantId, amountMinor, rail, attemptNo, status, null, null, txHash);
        }
    }

    private static final String RECORDED = """
            SELECT a.id, a.payment_id, p.merchant_id, p.amount_minor, a.rail, a.attempt_no, a.status, a.tx_hash,
                   (SELECT sum(l.amount_minor)::bigint FROM ledger_entries l
                    WHERE l.payment_id = a.payment_id AND l.direction = 'CREDIT'
                      AND l.account = 'rail_clearing:' || a.rail) AS ledger_minor
            FROM payment_attempts a JOIN payments p ON p.id = a.payment_id
            """;

    private final JdbcClient db;
    private final CardRail card;
    private final StablecoinRail stablecoin;
    private final ObjectMapper json;
    private final TransactionTemplate transaction;
    private final PaymentMetrics metrics;

    Reconciliation(JdbcClient db, CardRail card, StablecoinRail stablecoin, ObjectMapper json,
            PlatformTransactionManager transactions, PaymentMetrics metrics) {
        this.db = db;
        this.card = card;
        this.stablecoin = stablecoin;
        this.json = json;
        this.transaction = new TransactionTemplate(transactions);
        this.metrics = metrics;
    }

    // ---- Real time: recently finished payments, checked one by one against the rail. ----

    public Run realtime(Duration window, Duration settleDelay) {
        return run("REALTIME", "manual-" + UUID.randomUUID(), () -> realtimeFindings(window, settleDelay))
                .orElseThrow();
    }

    /** Runs once per interval across all instances: the first to claim the period does it. */
    public Optional<Run> realtimeScheduled(Duration interval, Duration window, Duration settleDelay) {
        String period = String.valueOf(System.currentTimeMillis() / interval.toMillis());
        return run("REALTIME", period, () -> realtimeFindings(window, settleDelay));
    }

    private Result realtimeFindings(Duration window, Duration settleDelay) {
        var rows = db.sql(RECORDED + """
                WHERE p.status IN ('SUCCEEDED', 'FAILED') AND a.status IN ('SUCCEEDED', 'FAILED_DEFINITE')
                  AND p.updated_at >= now() - ? * interval '1 millisecond'
                  AND p.updated_at <= now() - ? * interval '1 millisecond'""")
                .params(window.toMillis(), settleDelay.toMillis()).query(Recorded.class).list();
        var findings = new ArrayList<Finding>();
        int unreachable = 0;
        for (var row : rows) {
            boolean succeeded = row.status().equals("SUCCEEDED");
            if (succeeded && row.ledgerMinor() == null) {
                findings.add(finding(row, "MISSING_IN_LEDGER", "attempt_status", row.status()));
            } else if (succeeded && row.ledgerMinor() != row.amountMinor()) {
                findings.add(finding(row, "AMOUNT_MISMATCH", "ledger_minor", row.ledgerMinor()));
            } else if (!succeeded && row.ledgerMinor() != null) {
                findings.add(finding(row, "STATUS_MISMATCH", "ledger_minor", row.ledgerMinor()));
            }
            var seen = (row.rail() == RailName.CARD ? (SettlementRail) card : stablecoin).inspect(row.attempt());
            switch (seen.kind()) {
                case UNREACHABLE -> unreachable++;
                case ABSENT -> {
                    if (succeeded) {
                        findings.add(finding(row, "MISSING_ON_RAIL", "rail_status", "absent"));
                    }
                }
                case FAILED -> {
                    if (succeeded) {
                        findings.add(finding(row, "STATUS_MISMATCH", "rail_status", "failed"));
                    }
                }
                case SUCCEEDED -> {
                    if (!succeeded) {
                        findings.add(finding(row, "MISSING_IN_LEDGER", "rail_minor", seen.amountMinor()));
                    } else if (seen.amountMinor() != row.amountMinor()) {
                        findings.add(finding(row, "AMOUNT_MISMATCH", "rail_minor", seen.amountMinor()));
                    }
                }
            }
        }
        return new Result(findings, unreachable);
    }

    // ---- Daily: one UTC day of the ledger against the processor's file and the chain's transfer events. ----

    public Run daily(LocalDate day) {
        return daily(day, card.settlementCsv(day));
    }

    /** With a settlement file supplied by the caller. */
    public Run daily(LocalDate day, String cardCsv) {
        return run("DAILY", "manual-" + UUID.randomUUID(), () -> dailyFindings(day, cardCsv)).orElseThrow();
    }

    public Optional<Run> dailyScheduled(LocalDate day) {
        return run("DAILY", day.toString(), () -> dailyFindings(day, card.settlementCsv(day)));
    }

    private Result dailyFindings(LocalDate day, String cardCsv) {
        Instant start = day.atStartOfDay(ZoneOffset.UTC).toInstant();
        Instant end = start.plus(Duration.ofDays(1));
        // The day's attempts are what the ledger claims for the day. Lookups use a margin either side,
        // because a charge made just before midnight may be recorded just after it.
        var inDay = recorded(start, end);
        var nearby = recorded(start.minus(Duration.ofDays(1)), end.plus(Duration.ofDays(1)));
        var findings = new ArrayList<Finding>();

        var csv = parse(cardCsv);
        var byReference = nearby.stream().filter(r -> r.rail() == RailName.CARD)
                .collect(Collectors.toMap(r -> r.id().toString(), Function.identity()));
        csv.values().stream().filter(row -> row.status().equals("succeeded")).forEach(row -> compare(
                findings, RailName.CARD, "reference", row.reference(), byReference.get(row.reference()),
                row.amountMinor()));
        inDay.stream().filter(r -> r.rail() == RailName.CARD && r.ledgerMinor() != null).forEach(r -> {
            var row = csv.get(r.id().toString());
            if (row == null) {
                findings.add(finding(r, "MISSING_ON_RAIL", "reference", r.id()));
            } else if (!row.status().equals("succeeded")) {
                findings.add(finding(r, "STATUS_MISMATCH", "rail_status", row.status()));
            }
        });

        Map<String, BigInteger> transfers = new HashMap<>();
        try {
            stablecoin.transfersFrom(start, end).forEach(t -> transfers.merge(t.txHash().toLowerCase(), t.units(),
                    BigInteger::add));
        } catch (IOException e) {
            throw new UncheckedIOException("Could not read transfers from the chain", e);
        }
        var byHash = nearby.stream().filter(r -> r.rail() == RailName.STABLECOIN && r.txHash() != null)
                .collect(Collectors.toMap(r -> r.txHash().toLowerCase(), Function.identity()));
        transfers.forEach((hash, units) -> compare(findings, RailName.STABLECOIN, "tx_hash", hash,
                byHash.get(hash), StablecoinRail.cents(units)));
        inDay.stream().filter(r -> r.rail() == RailName.STABLECOIN && r.ledgerMinor() != null).forEach(r -> {
            if (r.txHash() == null || !transfers.containsKey(r.txHash().toLowerCase())) {
                findings.add(finding(r, "MISSING_ON_RAIL", "tx_hash", String.valueOf(r.txHash())));
            }
        });
        return new Result(findings, 0);
    }

    /** One movement the rail reports, against what was recorded for it (null if nothing was). */
    private void compare(List<Finding> findings, RailName rail, String key, String reference, Recorded recorded,
            long railMinor) {
        if (recorded == null) {
            findings.add(new Finding(rail, "MISSING_IN_LEDGER", null, details(key, reference, "rail_minor", railMinor)));
        } else if (recorded.ledgerMinor() == null) {
            String kind = recorded.status().equals("SUCCEEDED") ? "MISSING_IN_LEDGER" : "STATUS_MISMATCH";
            findings.add(new Finding(rail, kind, recorded.paymentId(),
                    details(key, reference, "attempt_status", recorded.status())));
        } else if (recorded.ledgerMinor() != railMinor) {
            var details = details(key, reference, "rail_minor", railMinor);
            details.put("ledger_minor", recorded.ledgerMinor());
            findings.add(new Finding(rail, "AMOUNT_MISMATCH", recorded.paymentId(), details));
        }
    }

    private List<Recorded> recorded(Instant from, Instant to) {
        return db.sql(RECORDED + "WHERE a.created_at >= ? AND a.created_at < ?")
                .params(OffsetDateTime.ofInstant(from, ZoneOffset.UTC), OffsetDateTime.ofInstant(to, ZoneOffset.UTC))
                .query(Recorded.class).list();
    }

    private static Map<String, CsvRow> parse(String csv) {
        var rows = new LinkedHashMap<String, CsvRow>();
        csv.lines().skip(1).filter(line -> !line.isBlank()).forEach(line -> {
            String[] cells = line.split(",", -1);
            if (cells.length != 4) {
                throw new IllegalArgumentException("Malformed settlement line: " + line);
            }
            rows.put(cells[1], new CsvRow(cells[1], Long.parseLong(cells[2]), cells[3]));
        });
        return rows;
    }

    private static Finding finding(Recorded row, String kind, String key, Object value) {
        var details = details("attempt_id", row.id().toString(), key, value);
        details.put("amount_minor", row.amountMinor());
        return new Finding(row.rail(), kind, row.paymentId(), details);
    }

    private static Map<String, Object> details(String key, Object value, String key2, Object value2) {
        var details = new LinkedHashMap<String, Object>();
        details.put(key, value);
        details.put(key2, value2);
        return details;
    }

    /**
     * Claims the period, computes outside any transaction (it calls rails), then saves the findings in one.
     * If computing fails the claim is dropped, so a later tick tries again.
     */
    private Optional<Run> run(String kind, String period, java.util.function.Supplier<Result> compute) {
        UUID id = UUID.randomUUID();
        int claimed = db.sql("INSERT INTO reconciliation_runs (id, kind, period) VALUES (?, ?, ?) ON CONFLICT DO NOTHING")
                .params(id, kind, period).update();
        if (claimed == 0) {
            return Optional.empty();
        }
        Result result;
        try {
            result = compute.get();
        } catch (RuntimeException e) {
            db.sql("DELETE FROM reconciliation_runs WHERE id = ?").param(id).update();
            throw e;
        }
        transaction.executeWithoutResult(status -> {
            for (var finding : result.findings()) {
                db.sql("""
                        INSERT INTO reconciliation_findings (run_id, rail, kind, payment_id, details_json)
                        VALUES (?, ?, ?, ?, ?::jsonb)""")
                        .params(id, finding.rail().name(), finding.kind(), finding.paymentId(),
                                toJson(finding.details())).update();
            }
            db.sql("UPDATE reconciliation_runs SET finished_at = now(), findings = ? WHERE id = ?")
                    .params(result.findings().size(), id).update();
        });
        result.findings().forEach(f -> metrics.finding(f.kind(), f.rail()));
        return Optional.of(new Run(id, kind, period, result.findings(), result.unreachable()));
    }

    private String toJson(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
