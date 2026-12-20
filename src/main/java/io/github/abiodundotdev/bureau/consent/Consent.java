package io.github.abiodundotdev.bureau.consent;

import jakarta.persistence.*;
import java.time.Instant;

/**
 * The customer's permission to pull their credit report for one purpose, until a date. Credit data may only be
 * requested with valid consent, so every check names one.
 */
@Entity
@Table(name = "consents")
public class Consent {
    @Id
    private String reference;
    private String customerId;
    private String purpose;
    private Instant grantedAt;
    private Instant expiresAt;
    private Instant revokedAt;

    protected Consent() {}

    public Consent(String reference, String customerId, String purpose, Instant grantedAt, Instant expiresAt) {
        this.reference = reference;
        this.customerId = customerId;
        this.purpose = purpose;
        this.grantedAt = grantedAt;
        this.expiresAt = expiresAt;
    }

    public boolean permits(String customer, String forPurpose, Instant now) {
        return customerId.equals(customer) && purpose.equalsIgnoreCase(forPurpose) && revokedAt == null && now.isBefore(expiresAt);
    }

    public void revoke(Instant at) { revokedAt = at; }

    public String getReference() { return reference; }
    public String getCustomerId() { return customerId; }
    public String getPurpose() { return purpose; }
    public Instant getExpiresAt() { return expiresAt; }
    public Instant getRevokedAt() { return revokedAt; }
}
