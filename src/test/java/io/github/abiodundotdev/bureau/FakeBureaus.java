package io.github.abiodundotdev.bureau;

import io.github.abiodundotdev.bureau.bureaus.BureauClient;
import io.github.abiodundotdev.bureau.bureaus.BureauReport;
import io.github.abiodundotdev.bureau.bureaus.HttpBureauClient;
import java.math.BigDecimal;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.web.client.ResourceAccessException;

/** Controllable in-memory bureaus: score, latency, failure and a call counter. */
@TestConfiguration
public class FakeBureaus {
    public static class Fake implements BureauClient {
        final String name;
        final int score;
        public final AtomicInteger calls = new AtomicInteger();
        public volatile long delayMillis = 0;
        public volatile boolean failing = false;
        public volatile String noFileFor = "";

        Fake(String name, int score) { this.name = name; this.score = score; }

        @Override public String name() { return name; }

        @Override
        public BureauReport fetch(String nationalId) {
            calls.incrementAndGet();
            try { Thread.sleep(delayMillis); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            if (failing) throw new ResourceAccessException("connection refused");
            if (nationalId.equals(noFileFor)) throw new HttpBureauClient.NoFileException();
            return new BureauReport(name, score, 3, new BigDecimal("250000.00"), 0, true);
        }

        public void reset() { calls.set(0); delayMillis = 0; failing = false; noFileFor = ""; }
    }

    @Bean Fake bureauA() { return new Fake("bureau-a", 700); }
    @Bean Fake bureauB() { return new Fake("bureau-b", 720); }
    @Bean Fake bureauC() { return new Fake("bureau-c", 740); }
}
