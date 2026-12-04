package com.igot.cb.rtsapi.search;

import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import org.springframework.web.reactive.function.client.WebClient;

/** One WebClient setup (base URL, optional basic auth) for every Elasticsearch call: index writes and searches. */
final class ElasticsearchClients {

    private ElasticsearchClients() {
    }

    static WebClient webClient(RtsApiSettings.Elasticsearch cfg) {
        WebClient.Builder b = WebClient.builder().baseUrl(cfg.baseUrl());
        if (cfg.username() != null && !cfg.username().isBlank()) {
            b.defaultHeaders(h -> h.setBasicAuth(cfg.username(),
                    cfg.password() == null ? Constants.EMPTY : cfg.password()));
        }
        return b.build();
    }
}
