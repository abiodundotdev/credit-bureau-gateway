package io.github.abiodundotdev.bureau;

import static org.assertj.core.api.Assertions.*;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.*;

import io.github.abiodundotdev.bureau.bureaus.BureauProperties;
import io.github.abiodundotdev.bureau.bureaus.HttpBureauClient;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

class HttpBureauClientTest {
    @Test
    void maps_the_bureau_scale_to_300_850_and_treats_404_as_no_file() {
        var builder = RestClient.builder();
        var server = MockRestServiceServer.bindTo(builder).build();
        var client = new HttpBureauClient(new BureauProperties.Endpoint("bureau-c", "http://bureau-c", 1, 100), builder);

        server.expect(requestTo("http://bureau-c/reports/12345678901")).andRespond(withSuccess(
                "{\"score\":100,\"openAccounts\":2,\"totalOutstanding\":1500.50,\"delinquenciesLast12m\":1}", MediaType.APPLICATION_JSON));
        server.expect(requestTo("http://bureau-c/reports/00000000000")).andRespond(withResourceNotFound());

        var report = client.fetch("12345678901");
        assertThat(report.score()).isEqualTo(850);
        assertThat(report.totalOutstanding()).isEqualByComparingTo("1500.50");
        assertThatThrownBy(() -> client.fetch("00000000000")).isInstanceOf(HttpBureauClient.NoFileException.class);
        server.verify();
    }

    @Test
    void normalisation_covers_the_whole_range() {
        var b = new HttpBureauClient(new BureauProperties.Endpoint("b", "http://b", 0, 999), RestClient.builder());
        assertThat(new HttpBureauClient(new BureauProperties.Endpoint("a", "http://a", 300, 850), RestClient.builder()).fetchScale(575)).isEqualTo(575);
        assertThat(b.fetchScale(0)).isEqualTo(300);
        assertThat(b.fetchScale(999)).isEqualTo(850);
    }
}
