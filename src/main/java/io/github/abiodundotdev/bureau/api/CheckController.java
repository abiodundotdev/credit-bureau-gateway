package io.github.abiodundotdev.bureau.api;

import io.github.abiodundotdev.bureau.check.CreditCheck;
import io.github.abiodundotdev.bureau.check.CreditCheckService;
import io.github.abiodundotdev.bureau.consent.Consent;
import io.github.abiodundotdev.bureau.consent.Repositories;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import java.net.URI;
import java.time.Clock;
import java.time.Instant;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;

@RestController
public class CheckController {
    public record CheckRequest(@NotBlank String customerId, @NotBlank @Pattern(regexp = "\\d{11}") String nationalId,
                               @NotBlank String consentReference, @NotBlank String purpose) {}
    public record ConsentRequest(@NotBlank String reference, @NotBlank String customerId, @NotBlank String purpose, @NotNull @Future Instant expiresAt) {}

    private final CreditCheckService service;
    private final Repositories.Consents consents;
    private final Clock clock;

    public CheckController(CreditCheckService service, Repositories.Consents consents, Clock clock) {
        this.service = service;
        this.consents = consents;
        this.clock = clock;
    }

    @PostMapping("/credit-checks")
    public ResponseEntity<CreditCheck> check(@Valid @RequestBody CheckRequest r) {
        var result = service.check(new CreditCheckService.Request(UUID.randomUUID().toString(), r.customerId(), r.nationalId(), r.consentReference(), r.purpose()));
        var status = result.status() == CreditCheck.Status.FAILED ? HttpStatus.SERVICE_UNAVAILABLE : HttpStatus.OK;
        return ResponseEntity.status(status).body(result);
    }

    @PostMapping("/consents")
    @Transactional
    public ResponseEntity<Consent> grant(@Valid @RequestBody ConsentRequest r) {
        var c = consents.save(new Consent(r.reference(), r.customerId(), r.purpose(), clock.instant(), r.expiresAt()));
        return ResponseEntity.created(URI.create("/consents/" + c.getReference())).body(c);
    }

    @DeleteMapping("/consents/{reference}")
    @Transactional
    public ResponseEntity<Void> revoke(@PathVariable String reference) {
        consents.findById(reference).ifPresent(c -> c.revoke(clock.instant()));
        return ResponseEntity.noContent().build();
    }
}
