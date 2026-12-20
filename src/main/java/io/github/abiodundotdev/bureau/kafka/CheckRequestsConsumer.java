package io.github.abiodundotdev.bureau.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.abiodundotdev.bureau.check.CreditCheckService;
import io.github.abiodundotdev.bureau.outbox.OutboxWriter;
import java.util.Map;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Asynchronous credit checks for other services (loan origination, limit reviews). The result is published to
 * credit-check.completed by the outbox. A request without valid consent is answered with CreditCheckRejected rather
 * than retried, because retrying cannot fix it.
 */
@Component
public class CheckRequestsConsumer {
    public record CheckRequested(String requestId, String customerId, String nationalId, String consentReference, String purpose) {}
    public enum Outcome { CHECKED, DUPLICATE, REJECTED }

    private final ObjectMapper json;
    private final CreditCheckService service;
    private final OutboxWriter outbox;
    private final TransactionTemplate tx;

    public CheckRequestsConsumer(ObjectMapper json, CreditCheckService service, OutboxWriter outbox, PlatformTransactionManager txManager) {
        this.json = json;
        this.service = service;
        this.outbox = outbox;
        this.tx = new TransactionTemplate(txManager);
    }

    @KafkaListener(topics = "${bureau.requests-topic:credit-check.requested}", concurrency = "3")
    public Outcome onMessage(String payload) throws JsonProcessingException {
        var m = json.readValue(payload, CheckRequested.class);
        if (m.requestId() == null || m.customerId() == null || m.nationalId() == null) throw new InvalidRequestException();
        if (service.alreadyProcessed(m.requestId())) return Outcome.DUPLICATE;
        try {
            service.check(new CreditCheckService.Request(m.requestId(), m.customerId(), m.nationalId(), m.consentReference(), m.purpose()));
            return Outcome.CHECKED;
        } catch (CreditCheckService.ConsentException e) {
            reject(m, e.getMessage());
            return Outcome.REJECTED;
        }
    }

    private void reject(CheckRequested m, String reason) {
        tx.executeWithoutResult(s -> outbox.write(m.customerId(), "CreditCheckRejected",
                Map.of("checkId", m.requestId(), "customerId", m.customerId(), "reason", reason)));
    }

    /** Deliberately carries no payload: the message holds a national id that must not reach logs. */
    public static class InvalidRequestException extends RuntimeException {
        public InvalidRequestException() { super("Credit check request is missing required fields."); }
    }
}
