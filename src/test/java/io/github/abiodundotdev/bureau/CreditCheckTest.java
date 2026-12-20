package io.github.abiodundotdev.bureau;

import static org.assertj.core.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import io.github.abiodundotdev.bureau.check.CreditCheck;
import io.github.abiodundotdev.bureau.check.CreditCheckService;
import io.github.abiodundotdev.bureau.consent.Consent;
import io.github.abiodundotdev.bureau.consent.Repositories;
import io.github.abiodundotdev.bureau.kafka.CheckRequestsConsumer;
import io.github.abiodundotdev.bureau.outbox.OutboxRepository;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
@Import(FakeBureaus.class)
class CreditCheckTest {
    @Autowired CreditCheckService service;
    @Autowired CheckRequestsConsumer consumer;
    @Autowired Repositories.Consents consents;
    @Autowired Repositories.Pulls pulls;
    @Autowired OutboxRepository outbox;
    @Autowired CircuitBreakerRegistry breakers;
    @Autowired MockMvc mvc;
    @Autowired FakeBureaus.Fake bureauA;
    @Autowired FakeBureaus.Fake bureauB;
    @Autowired FakeBureaus.Fake bureauC;
    @MockitoBean KafkaTemplate<String, String> kafka;

    @BeforeEach
    void reset() {
        bureauA.reset(); bureauB.reset(); bureauC.reset();
        breakers.getAllCircuitBreakers().forEach(CircuitBreaker::reset);
    }

    private String consent(String customer) {
        var ref = "cons-" + UUID.randomUUID();
        consents.save(new Consent(ref, customer, "LOAN_APPLICATION", Instant.now(), Instant.now().plus(30, ChronoUnit.DAYS)));
        return ref;
    }

    private static String nationalId() { return String.valueOf(10_000_000_000L + ThreadLocalRandom.current().nextLong(89_999_999_999L)); }

    private CreditCheckService.Request req(String customer, String nid, String consent) {
        return new CreditCheckService.Request(UUID.randomUUID().toString(), customer, nid, consent, "LOAN_APPLICATION");
    }

    @Test
    void combines_bureaus_and_serves_repeat_checks_from_cache() {
        var nid = nationalId();
        var c = consent("cus-1");
        var first = service.check(req("cus-1", nid, c));
        assertThat(first.status()).isEqualTo(CreditCheck.Status.COMPLETE);
        assertThat(first.score()).isEqualTo(720);
        assertThat(first.riskBand()).isEqualTo("B");
        var second = service.check(req("cus-1", nid, c));
        assertThat(second.fromCache()).isTrue();
        assertThat(bureauA.calls.get()).isEqualTo(1);
        assertThat(pulls.findByCustomerIdOrderByPulledAtDesc("cus-1")).hasSize(2).anyMatch(p -> p.isFromCache());
    }

    @Test
    void concurrent_checks_for_one_person_share_a_single_bureau_pull() throws Exception {
        bureauA.delayMillis = 300; bureauB.delayMillis = 300; bureauC.delayMillis = 300;
        var nid = nationalId();
        var c = consent("cus-2");
        var pool = Executors.newFixedThreadPool(10);
        var start = new CountDownLatch(1);
        var futures = new ArrayList<Future<CreditCheck>>();
        for (int i = 0; i < 10; i++) futures.add(pool.submit(() -> { start.await(); return service.check(req("cus-2", nid, c)); }));
        start.countDown();
        for (var f : futures) assertThat(f.get(10, TimeUnit.SECONDS).status()).isEqualTo(CreditCheck.Status.COMPLETE);
        pool.shutdown();
        assertThat(bureauA.calls.get()).isEqualTo(1);
        assertThat(bureauB.calls.get()).isEqualTo(1);
        assertThat(bureauC.calls.get()).isEqualTo(1);
    }

    @Test
    void failing_bureau_gives_a_partial_result_and_then_its_circuit_opens() {
        bureauC.failing = true;
        var c = consent("cus-3");
        var r = service.check(req("cus-3", nationalId(), c));
        assertThat(r.status()).isEqualTo(CreditCheck.Status.PARTIAL);
        assertThat(r.unavailable()).containsExactly("bureau-c");
        assertThat(bureauC.calls.get()).isEqualTo(3); // retried twice
        for (int i = 0; i < 3; i++) service.check(req("cus-3", nationalId(), c));
        assertThat(breakers.circuitBreaker("bureau-c").getState()).isEqualTo(CircuitBreaker.State.OPEN);
        var before = bureauC.calls.get();
        service.check(req("cus-3", nationalId(), c));
        assertThat(bureauC.calls.get()).isEqualTo(before); // not called while open
    }

    @Test
    void all_bureaus_down_is_a_failed_check_and_is_not_cached() {
        bureauA.failing = true; bureauB.failing = true; bureauC.failing = true;
        var nid = nationalId();
        var c = consent("cus-4");
        assertThat(service.check(req("cus-4", nid, c)).status()).isEqualTo(CreditCheck.Status.FAILED);
        bureauA.failing = false; bureauB.failing = false; bureauC.failing = false;
        breakers.getAllCircuitBreakers().forEach(CircuitBreaker::reset);
        assertThat(service.check(req("cus-4", nid, c)).status()).isEqualTo(CreditCheck.Status.COMPLETE);
    }

    @Test
    void no_file_at_any_bureau_is_a_thin_file() {
        var nid = nationalId();
        bureauA.noFileFor = nid; bureauB.noFileFor = nid; bureauC.noFileFor = nid;
        var r = service.check(req("cus-5", nid, consent("cus-5")));
        assertThat(r.status()).isEqualTo(CreditCheck.Status.NO_FILE);
        assertThat(r.riskBand()).isEqualTo("THIN_FILE");
    }

    @Test
    void checks_need_valid_consent_for_that_customer_and_purpose() throws Exception {
        var c = consent("cus-6");
        String body = "{\"customerId\":\"%s\",\"nationalId\":\"12345678901\",\"consentReference\":\"%s\",\"purpose\":\"LOAN_APPLICATION\"}";
        mvc.perform(post("/credit-checks").contentType(MediaType.APPLICATION_JSON).content(body.formatted("cus-6", c))).andExpect(status().isOk());
        mvc.perform(post("/credit-checks").contentType(MediaType.APPLICATION_JSON).content(body.formatted("someone-else", c))).andExpect(status().isForbidden());
        mvc.perform(delete("/consents/{ref}", c)).andExpect(status().isNoContent());
        mvc.perform(post("/credit-checks").contentType(MediaType.APPLICATION_JSON).content(body.formatted("cus-6", c))).andExpect(status().isForbidden());
        mvc.perform(post("/credit-checks").contentType(MediaType.APPLICATION_JSON).content(body.formatted("cus-6", "missing"))).andExpect(status().isForbidden());
        mvc.perform(post("/credit-checks").contentType(MediaType.APPLICATION_JSON)
                .content("{\"customerId\":\"cus-6\",\"nationalId\":\"123\",\"consentReference\":\"x\",\"purpose\":\"p\"}")).andExpect(status().isBadRequest());
    }

    @Test
    void kafka_requests_are_idempotent_and_consent_failures_are_answered_not_retried() throws Exception {
        var c = consent("cus-7");
        var msg = "{\"requestId\":\"req-77\",\"customerId\":\"cus-7\",\"nationalId\":\"%s\",\"consentReference\":\"%s\",\"purpose\":\"LOAN_APPLICATION\"}";
        assertThat(consumer.onMessage(msg.formatted(nationalId(), c))).isEqualTo(CheckRequestsConsumer.Outcome.CHECKED);
        assertThat(consumer.onMessage(msg.formatted(nationalId(), c))).isEqualTo(CheckRequestsConsumer.Outcome.DUPLICATE);
        var bad = "{\"requestId\":\"req-78\",\"customerId\":\"cus-7\",\"nationalId\":\"12345678901\",\"consentReference\":\"nope\",\"purpose\":\"LOAN_APPLICATION\"}";
        assertThat(consumer.onMessage(bad)).isEqualTo(CheckRequestsConsumer.Outcome.REJECTED);
        assertThat(outbox.findAll()).anyMatch(e -> e.getType().equals("CreditCheckRejected"))
                .anyMatch(e -> e.getType().equals("CreditCheckCompleted") && !e.getPayload().contains("nationalId"));
    }
}
