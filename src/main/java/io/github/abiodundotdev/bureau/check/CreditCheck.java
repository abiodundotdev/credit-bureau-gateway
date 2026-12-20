package io.github.abiodundotdev.bureau.check;

import io.github.abiodundotdev.bureau.bureaus.BureauReport;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

/** The combined result across bureaus. */
public record CreditCheck(String checkId, String customerId, Status status, Integer score, String riskBand, int openAccounts,
                          BigDecimal totalOutstanding, int delinquenciesLast12m, List<BureauReport> reports, List<String> unavailable,
                          boolean fromCache, Instant checkedAt) {
    public enum Status { COMPLETE, PARTIAL, NO_FILE, FAILED }

    public CreditCheck withCache(String newCheckId) {
        return new CreditCheck(newCheckId, customerId, status, score, riskBand, openAccounts, totalOutstanding, delinquenciesLast12m,
                reports, unavailable, true, checkedAt);
    }
}
