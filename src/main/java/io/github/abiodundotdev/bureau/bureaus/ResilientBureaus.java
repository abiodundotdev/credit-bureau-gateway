package io.github.abiodundotdev.bureau.bureaus;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.retry.RetryRegistry;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Calls every configured bureau in parallel on virtual threads. Each call runs through that bureau's own retry
 * (transient errors only) and circuit breaker (stop calling a bureau that keeps failing, then probe it again after a
 * wait). One bureau failing or being open never fails the whole check: it is reported as unavailable.
 */
@Component
public class ResilientBureaus implements AutoCloseable {
    public record Outcome(String bureau, Optional<BureauReport> report, String error) {}

    private static final Logger log = LoggerFactory.getLogger(ResilientBureaus.class);
    private final List<BureauClient> clients;
    private final CircuitBreakerRegistry breakers;
    private final RetryRegistry retries;
    private final MeterRegistry metrics;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    public ResilientBureaus(List<BureauClient> clients, CircuitBreakerRegistry breakers, RetryRegistry retries, MeterRegistry metrics) {
        this.clients = clients;
        this.breakers = breakers;
        this.retries = retries;
        this.metrics = metrics;
    }

    public List<Outcome> fetchAll(String nationalId, long timeoutMillis) {
        var futures = clients.stream().map(c -> executor.submit(() -> call(c, nationalId))).toList();
        return futures.stream().map(f -> {
            try {
                return f.get(timeoutMillis, TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                f.cancel(true);
                return new Outcome("unknown", Optional.empty(), "timed out");
            }
        }).toList();
    }

    private Outcome call(BureauClient client, String nationalId) {
        var breaker = breakers.circuitBreaker(client.name(), "bureau");
        var retry = retries.retry(client.name(), "bureau");
        var timer = Timer.start(metrics);
        String result = "ok";
        try {
            var report = breaker.executeSupplier(retry.decorateSupplier(() -> {
                try { return client.fetch(nationalId); }
                catch (HttpBureauClient.NoFileException none) { return BureauReport.notFound(client.name()); }
            }));
            return new Outcome(client.name(), Optional.of(report), null);
        } catch (CallNotPermittedException open) {
            result = "circuit_open";
            return new Outcome(client.name(), Optional.empty(), "circuit open");
        } catch (RuntimeException e) {
            result = "error";
            log.warn("Bureau {} failed: {}", client.name(), e.toString());
            return new Outcome(client.name(), Optional.empty(), e.getClass().getSimpleName());
        } finally {
            timer.stop(metrics.timer("bureau.call", "bureau", client.name(), "result", result));
        }
    }

    @Override
    public void close() { executor.close(); }
}
