package ma.tp;

import java.time.*;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.*;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.*;
import org.springframework.boot.*;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.stream.binder.kafka.streams.InteractiveQueryService;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.context.annotation.Bean;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

@SpringBootApplication
@RestController
public class Visites {
    public record PageEvent(String page, String user, Instant date, int duration) {}
    private static final Duration WINDOW = Duration.ofSeconds(10);
    private static final String STORE = "visites-par-page";
    private final StreamBridge bridge;

    public Visites(StreamBridge bridge) {
        this.bridge = bridge;
    }

    public static void main(String[] args) {
        SpringApplication.run(Visites.class, args);
    }

    @PostMapping("/publish/{page}")
    ResponseEntity<PageEvent> publish(@PathVariable String page,
            @RequestParam(defaultValue="web") String user,
            @RequestParam(defaultValue="5") int duration) {
        if (!Set.of("P1","P2").contains(page) || duration < 0 || user.isBlank())
            return ResponseEntity.badRequest().build();
        var event = new PageEvent(page, user, Instant.now(), duration);
        return bridge.send("generate-out-0", event)
            ? ResponseEntity.accepted().body(event)
            : ResponseEntity.status(503).build();
    }

    @Bean
    Supplier<PageEvent> generate() {
        return () -> {
            var r = ThreadLocalRandom.current();
            return new PageEvent(r.nextBoolean() ? "P1" : "P2",
                "User" + r.nextInt(10), Instant.now(), r.nextInt(1,61));
        };
    }

    @Bean
    Consumer<PageEvent> receive() {
        return event -> System.out.println("Visite reçue " + event);
    }

    @Bean
    Consumer<KStream<String,PageEvent>> countPages() {
        return stream -> stream
            .filter((k,v) -> v != null && ("P1".equals(v.page()) || "P2".equals(v.page())))
            .map((k,v) -> KeyValue.pair(v.page(), 1L))
            .groupByKey(Grouped.with(Serdes.String(), Serdes.Long()))
            .windowedBy(TimeWindows.ofSizeWithNoGrace(WINDOW))
            .count(Materialized.<String,Long,WindowStore<org.apache.kafka.common.utils.Bytes,byte[]>>as(STORE)
                .withKeySerde(Serdes.String()).withValueSerde(Serdes.Long()));
    }

    @org.springframework.beans.factory.annotation.Autowired
    InteractiveQueryService queries;

    @GetMapping(value="/analytics", produces=MediaType.TEXT_EVENT_STREAM_VALUE)
    Flux<Map<String,Long>> analytics() {
        return Flux.interval(Duration.ofSeconds(1)).map(t -> {
            ReadOnlyWindowStore<String,Long> store =
                queries.getQueryableStore(STORE, QueryableStoreTypes.windowStore());
            long start = System.currentTimeMillis() / WINDOW.toMillis() * WINDOW.toMillis();
            return Map.of("P1", Objects.requireNonNullElse(store.fetch("P1", start), 0L),
                          "P2", Objects.requireNonNullElse(store.fetch("P2", start), 0L));
        });
    }
}
