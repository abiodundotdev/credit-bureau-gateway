package io.github.abiodundotdev.bureau.bureaus;

import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Bureaus to call, bound from application.yml under "bureau". */
@ConfigurationProperties("bureau")
public record BureauProperties(List<Endpoint> endpoints, Duration cacheTtl, Duration callTimeout) {
    public record Endpoint(String name, String baseUrl, int scaleMin, int scaleMax) {}

    public BureauProperties {
        if (endpoints == null) endpoints = List.of();
        if (cacheTtl == null) cacheTtl = Duration.ofHours(24);
        if (callTimeout == null) callTimeout = Duration.ofSeconds(3);
    }
}
