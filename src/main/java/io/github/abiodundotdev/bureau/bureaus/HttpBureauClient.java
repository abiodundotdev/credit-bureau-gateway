package io.github.abiodundotdev.bureau.bureaus;

import java.math.BigDecimal;
import java.math.RoundingMode;
import org.springframework.http.HttpStatus;
import org.springframework.web.client.RestClient;

/**
 * Calls one bureau's REST API (GET {baseUrl}/reports/{nationalId}) and maps its score from the bureau's own scale
 * to 300-850. A 404 means the person has no file at that bureau, which is an answer, not a failure.
 */
public class HttpBureauClient implements BureauClient {
    record Response(int score, int openAccounts, BigDecimal totalOutstanding, int delinquenciesLast12m) {}

    private final BureauProperties.Endpoint endpoint;
    private final RestClient http;

    public HttpBureauClient(BureauProperties.Endpoint endpoint, RestClient.Builder builder) {
        this.endpoint = endpoint;
        this.http = builder.baseUrl(endpoint.baseUrl()).build();
    }

    @Override
    public String name() { return endpoint.name(); }

    @Override
    public BureauReport fetch(String nationalId) {
        var body = http.get().uri("/reports/{id}", nationalId).retrieve()
                .onStatus(s -> s == HttpStatus.NOT_FOUND, (req, res) -> { throw new NoFileException(); })
                .body(Response.class);
        return new BureauReport(name(), normalise(body.score()), body.openAccounts(), body.totalOutstanding(), body.delinquenciesLast12m(), true);
    }

    public int fetchScale(int raw) { return normalise(raw); }

    int normalise(int raw) {
        var span = endpoint.scaleMax() - endpoint.scaleMin();
        var position = BigDecimal.valueOf(raw - endpoint.scaleMin()).divide(BigDecimal.valueOf(span), 6, RoundingMode.HALF_EVEN);
        return 300 + position.multiply(BigDecimal.valueOf(550)).setScale(0, RoundingMode.HALF_EVEN).intValue();
    }

    public static class NoFileException extends RuntimeException {}
}
