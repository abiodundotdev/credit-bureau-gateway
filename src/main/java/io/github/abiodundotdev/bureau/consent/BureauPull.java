package io.github.abiodundotdev.bureau.consent;

import jakarta.persistence.*;
import java.time.Instant;

/** Audit trail: one row per check, with the consent used and which bureaus answered. The national id is stored only as a hash. */
@Entity
@Table(name = "bureau_pulls")
public class BureauPull {
    @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    private String checkId;
    private String customerId;
    private String nationalIdHash;
    private String consentReference;
    private String purpose;
    private String bureausAnswered;
    private boolean fromCache;
    private Instant pulledAt;

    protected BureauPull() {}

    public BureauPull(String checkId, String customerId, String nationalIdHash, String consentReference, String purpose,
                      String bureausAnswered, boolean fromCache, Instant pulledAt) {
        this.checkId = checkId;
        this.customerId = customerId;
        this.nationalIdHash = nationalIdHash;
        this.consentReference = consentReference;
        this.purpose = purpose;
        this.bureausAnswered = bureausAnswered;
        this.fromCache = fromCache;
        this.pulledAt = pulledAt;
    }

    public String getCustomerId() { return customerId; }
    public boolean isFromCache() { return fromCache; }
    public String getBureausAnswered() { return bureausAnswered; }
}
