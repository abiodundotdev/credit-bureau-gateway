package io.github.abiodundotdev.bureau.bureaus;

/** A credit bureau. Implementations call the bureau's API; the gateway wraps every call in resilience policies. */
public interface BureauClient {
    String name();

    BureauReport fetch(String nationalId);
}
