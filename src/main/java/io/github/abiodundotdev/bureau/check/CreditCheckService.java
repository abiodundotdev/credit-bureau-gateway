package io.github.abiodundotdev.bureau.check;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.abiodundotdev.bureau.bureaus.BureauProperties;
import io.github.abiodundotdev.bureau.bureaus.BureauReport;
import io.github.abiodundotdev.bureau.bureaus.ResilientBureaus;
import io.github.abiodundotdev.bureau.consent.BureauPull;
import io.github.abiodundotdev.bureau.consent.Repositories;
import io.github.abiodundotdev.bureau.outbox.OutboxWriter;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Runs a credit check: consent, cache, a single-flight bureau pull, aggregation, audit and an outbox event.
 *
 * Bureau pulls cost money and some bureaus rate-limit, so three things stop duplicate pulls:
 * 1. a 24-hour cache of complete results per person;
 * 2. single-flight: concurrent checks for the same person share one in-flight pull instead of each calling the bureaus
 *    (the first caller does the work, the others wait for its result);
 * 3. idempotency on the check id, so a redelivered Kafka request is not processed twice.
 */
@Service
public class CreditCheckService {
    public record Request(String checkId, String customerId, String nationalId, String consentReference, String purpose) {}

    private final ResilientBureaus bureaus;
    private final Repositories.Consents consents;
    private final Repositories.Pulls pulls;
    private final OutboxWriter outbox;
    private final TransactionTemplate tx;
    private final Clock clock;
    private final MeterRegistry metrics;
    private final BureauProperties props;
    private final String pepper;
    private final Cache<String, CreditCheck> cache;
    private final ConcurrentHashMap<String, CompletableFuture<CreditCheck>> inFlight = new ConcurrentHashMap<>();

    public CreditCheckService(ResilientBureaus bureaus, Repositories.Consents consents, Repositories.Pulls pulls, OutboxWriter outbox,
                              PlatformTransactionManager txManager, Clock clock, MeterRegistry metrics, BureauProperties props,
                              @Value("${bureau.id-hash-pepper:change-me}") String pepper) {
        this.bureaus = bureaus;
        this.consents = consents;
        this.pulls = pulls;
        this.outbox = outbox;
        this.tx = new TransactionTemplate(txManager);
        this.clock = clock;
        this.metrics = metrics;
        this.props = props;
        this.pepper = pepper;
        this.cache = Caffeine.newBuilder().expireAfterWrite(props.cacheTtl()).maximumSize(100_000).recordStats().build();
    }

    public CreditCheck check(Request r) {
        var consent = consents.findById(r.consentReference()).orElseThrow(() -> new ConsentException("Unknown consent " + r.consentReference() + "."));
        if (!consent.permits(r.customerId(), r.purpose(), clock.instant()))
            throw new ConsentException("Consent " + r.consentReference() + " does not cover this check (customer, purpose, expiry or revoked).");

        var key = hash(r.nationalId());
        var cached = cache.getIfPresent(key);
        if (cached != null) {
            metrics.counter("bureau.checks", "source", "cache").increment();
            return record(r, key, cached.withCache(r.checkId()));
        }
        var result = singleFlight(key, () -> pullAndCache(r, key));
        return record(r, key, result.checkId().equals(r.checkId()) ? result : result.withCache(r.checkId()));
    }

    /** Only one pull per key at a time; concurrent callers for the same key get the same future. */
    CreditCheck singleFlight(String key, java.util.function.Supplier<CreditCheck> pull) {
        var mine = new CompletableFuture<CreditCheck>();
        var existing = inFlight.putIfAbsent(key, mine);
        if (existing != null) {
            metrics.counter("bureau.checks", "source", "shared").increment();
            try { return existing.join(); }
            catch (CompletionException e) { throw e.getCause() instanceof RuntimeException re ? re : e; }
        }
        try {
            var again = cache.getIfPresent(key); // a pull may have finished between our cache miss and putIfAbsent
            var result = again != null ? again : pull.get();
            mine.complete(result);
            return result;
        } catch (RuntimeException e) {
            mine.completeExceptionally(e);
            throw e;
        } finally {
            inFlight.remove(key, mine);
        }
    }

    private CreditCheck pullAndCache(Request r, String key) {
        metrics.counter("bureau.checks", "source", "bureaus").increment();
        var outcomes = bureaus.fetchAll(r.nationalId(), props.callTimeout().toMillis() * 3);
        var reports = outcomes.stream().flatMap(o -> o.report().stream()).toList();
        var unavailable = outcomes.stream().filter(o -> o.report().isEmpty()).map(ResilientBureaus.Outcome::bureau).toList();
        var result = aggregate(r.checkId(), r.customerId(), reports, unavailable);
        if (result.status() == CreditCheck.Status.COMPLETE || result.status() == CreditCheck.Status.NO_FILE) cache.put(key, result);
        return result;
    }

    CreditCheck aggregate(String checkId, String customerId, List<BureauReport> reports, List<String> unavailable) {
        var now = clock.instant();
        if (reports.isEmpty()) return new CreditCheck(checkId, customerId, CreditCheck.Status.FAILED, null, null, 0, BigDecimal.ZERO, 0, List.of(), unavailable, false, now);
        var found = reports.stream().filter(BureauReport::found).toList();
        if (found.isEmpty())
            return new CreditCheck(checkId, customerId, unavailable.isEmpty() ? CreditCheck.Status.NO_FILE : CreditCheck.Status.PARTIAL,
                    null, "THIN_FILE", 0, BigDecimal.ZERO, 0, reports, unavailable, false, now);
        // Average the normalised scores. The same loan usually appears at several bureaus, so take the largest
        // count and balance rather than adding them up, and the worst delinquency record.
        var score = (int) Math.round(found.stream().mapToInt(BureauReport::score).average().orElse(0));
        var accounts = found.stream().mapToInt(BureauReport::openAccounts).max().orElse(0);
        var outstanding = found.stream().map(BureauReport::totalOutstanding).max(Comparator.naturalOrder()).orElse(BigDecimal.ZERO);
        var delinquencies = found.stream().mapToInt(BureauReport::delinquenciesLast12m).max().orElse(0);
        var status = unavailable.isEmpty() ? CreditCheck.Status.COMPLETE : CreditCheck.Status.PARTIAL;
        return new CreditCheck(checkId, customerId, status, score, band(score, delinquencies), accounts, outstanding, delinquencies, reports, unavailable, false, now);
    }

    static String band(int score, int delinquencies) {
        if (delinquencies >= 3) return "D";
        if (score >= 740) return "A";
        if (score >= 670) return "B";
        if (score >= 580) return "C";
        return "D";
    }

    /** Audit row and outbox event in one transaction. */
    private CreditCheck record(Request r, String key, CreditCheck result) {
        tx.executeWithoutResult(s -> {
            var answered = String.join(",", result.reports().stream().map(BureauReport::bureau).toList());
            pulls.save(new BureauPull(r.checkId(), r.customerId(), key, r.consentReference(), r.purpose(), answered, result.fromCache(), clock.instant()));
            var event = new HashMap<String, Object>();
            event.put("checkId", result.checkId());
            event.put("customerId", result.customerId());
            event.put("status", result.status());
            event.put("score", result.score());
            event.put("riskBand", result.riskBand());
            event.put("unavailable", result.unavailable());
            event.put("fromCache", result.fromCache());
            outbox.write(r.customerId(), "CreditCheckCompleted", event);
        });
        return result;
    }

    /** National ids never leave this class in clear: logs, audit rows and cache keys use a peppered SHA-256. */
    private String hash(String nationalId) {
        try {
            var md = MessageDigest.getInstance("SHA-256");
            md.update(pepper.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(md.digest(nationalId.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    public boolean alreadyProcessed(String checkId) { return pulls.existsByCheckId(checkId); }

    public static class ConsentException extends RuntimeException {
        public ConsentException(String m) { super(m); }
    }
}
