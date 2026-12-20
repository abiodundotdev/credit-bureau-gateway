package io.github.abiodundotdev.bureau.bureaus;

import java.math.BigDecimal;

/** One bureau's answer, normalised: every bureau's own score scale is mapped to 300-850. */
public record BureauReport(String bureau, int score, int openAccounts, BigDecimal totalOutstanding, int delinquenciesLast12m, boolean found) {
    public static BureauReport notFound(String bureau) { return new BureauReport(bureau, 0, 0, BigDecimal.ZERO, 0, false); }
}
