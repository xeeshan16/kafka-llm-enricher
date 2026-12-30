package io.github.xeeshan16.enricher.app;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.xeeshan16.enricher.kafka.EnricherHeaders;
import io.github.xeeshan16.enricher.ledger.ResultLedger;
import io.github.xeeshan16.enricher.ledger.postgres.PostgresResultLedger;
import io.github.xeeshan16.enricher.llm.fake.FakeLlmProvider;
import io.github.xeeshan16.enricher.llm.fake.SchemaAwareResponder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Replaying a dead-letter topic with {@code enricher.ledger.failed-answer-ttl} set, end to end on a
 * real broker and PostgreSQL with transactions: records whose answers were unusable (not JSON, or
 * still breaking the schema after the repair prompt) are dead-lettered again from the ledger with
 * the same reason, and the replay makes no provider call at all.
 */
@SpringBootTest(properties = "enricher.ledger.failed-answer-ttl=6h")
@Testcontainers
class StoredFailureReplayIT {

  private static final String INPUT = "payments.disputes";
  private static final String OUTPUT = "payments.disputes.enriched";
  private static final String DLQ = "payments.disputes.enricher-dlq";
  private static final int PROSE = 6;
  private static final int BROKEN = 6;
  private static final int GOOD = 4;

  @Container static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.8.0");

  @Container
  static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

  @DynamicPropertySource
  static void infrastructure(DynamicPropertyRegistry registry) {
    registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
  }

  @Autowired FakeLlmProvider provider;
  @Autowired ResultLedger ledger;

  /**
   * The default fake, except that PROSE merchants always get an answer that is not JSON and BROKEN
   * merchants always get one missing required fields, repair prompts included.
   */
  @TestConfiguration
  static class ScriptedProvider {
    @Bean
    FakeLlmProvider llmProvider() {
      SchemaAwareResponder responder = new SchemaAwareResponder();
      return new FakeLlmProvider(
          req -> {
            if (req.userPrompt().contains("PROSE")) {
              return "I am not able to classify this dispute.";
            }
            if (req.userPrompt().contains("BROKEN")) {
              return "{\"category\": \"product_not_received\"}";
            }
            return responder.apply(req);
          });
    }
  }

  @Test
  void replayedDeadLettersAreAnsweredFromTheLedgerWithoutAProviderCall() throws Exception {
    assertThat(ledger).isInstanceOf(PostgresResultLedger.class);
    Map<String, String> events = new LinkedHashMap<>();
    for (int i = 0; i < PROSE; i++) {
      events.put("prose-" + i, event("D-P" + i, "PROSE Traders " + i));
    }
    for (int i = 0; i < BROKEN; i++) {
      events.put("broken-" + i, event("D-B" + i, "BROKEN Widgets " + i));
    }
    for (int i = 0; i < GOOD; i++) {
      events.put("good-" + i, event("D-G" + i, "Acme Streaming " + i));
    }

    try (KafkaProducer<String, String> producer = producer();
        KafkaConsumer<String, String> consumer = consumer()) {
      consumer.subscribe(List.of(OUTPUT, DLQ));
      for (Map.Entry<String, String> e : events.entrySet()) {
        producer.send(new ProducerRecord<>(INPUT, e.getKey(), e.getValue())).get();
      }
      List<ConsumerRecord<String, String>> first = drain(consumer, events.size());
      List<ConsumerRecord<String, String>> deadLetters = onTopic(first, DLQ);
      assertThat(deadLetters).hasSize(PROSE + BROKEN);
      assertThat(onTopic(first, OUTPUT)).hasSize(GOOD);
      long paidFirst = provider.calls();
      // One call per record, plus one repair prompt per unusable answer.
      assertThat(paidFirst).isEqualTo(events.size() + PROSE + BROKEN);

      // An operator redrives the dead-letter topic (headers and all) and replays the good inputs.
      for (ConsumerRecord<String, String> dead : deadLetters) {
        ProducerRecord<String, String> redrive =
            new ProducerRecord<>(INPUT, dead.key(), dead.value());
        for (Header h : dead.headers()) {
          redrive.headers().add(h);
        }
        producer.send(redrive).get();
      }
      for (int i = 0; i < GOOD; i++) {
        producer.send(new ProducerRecord<>(INPUT, "good-" + i, events.get("good-" + i))).get();
      }
      List<ConsumerRecord<String, String>> replay = drain(consumer, events.size());
      List<ConsumerRecord<String, String>> deadAgain = onTopic(replay, DLQ);
      long paidReplay = provider.calls() - paidFirst;

      assertThat(deadAgain).hasSize(PROSE + BROKEN);
      assertThat(onTopic(replay, OUTPUT)).hasSize(GOOD);
      assertThat(paidReplay).isZero();
      for (ConsumerRecord<String, String> r : replay) {
        assertThat(header(r, EnricherHeaders.RESULT_SOURCE)).isEqualTo("ledger");
        assertThat(r.headers().headers(EnricherHeaders.RESULT_SOURCE)).hasSize(1);
      }
      for (ConsumerRecord<String, String> r : deadLetters) {
        assertThat(header(r, EnricherHeaders.RESULT_SOURCE)).isEqualTo("provider");
        ConsumerRecord<String, String> again =
            deadAgain.stream().filter(d -> d.key().equals(r.key())).findFirst().orElseThrow();
        assertThat(header(again, EnricherHeaders.FAILURE_REASON))
            .isEqualTo(header(r, EnricherHeaders.FAILURE_REASON))
            .isEqualTo(r.key().startsWith("prose") ? "INVALID_JSON" : "SCHEMA_VIOLATION");
        assertThat(header(again, EnricherHeaders.FAILURE_DETAIL))
            .isEqualTo(header(r, EnricherHeaders.FAILURE_DETAIL));
        assertThat(again.value()).isEqualTo(events.get(r.key()));
        assertThat(header(again, EnricherHeaders.ORIGINAL_TOPIC)).isEqualTo(INPUT);
      }
      System.out.printf(
          "stored-failures: records=%d unusable=%d pass1_provider_calls=%d"
              + " replay_records=%d replay_dead_letters=%d replay_provider_calls=%d%n",
          events.size(), PROSE + BROKEN, paidFirst, replay.size(), deadAgain.size(), paidReplay);
    }
  }

  private static String event(String id, String merchant) {
    return "{\"disputeId\":\""
        + id
        + "\",\"merchant\":\""
        + merchant
        + "\",\"amount\":25.00,\"note\":\"I paid two weeks ago and the order was not delivered.\"}";
  }

  private static List<ConsumerRecord<String, String>> drain(
      KafkaConsumer<String, String> consumer, int expected) {
    List<ConsumerRecord<String, String>> seen = new ArrayList<>();
    Instant deadline = Instant.now().plus(Duration.ofSeconds(90));
    while (seen.size() < expected && Instant.now().isBefore(deadline)) {
      consumer.poll(Duration.ofMillis(500)).forEach(seen::add);
    }
    assertThat(seen).hasSize(expected);
    return seen;
  }

  private static List<ConsumerRecord<String, String>> onTopic(
      List<ConsumerRecord<String, String>> records, String topic) {
    return records.stream().filter(r -> r.topic().equals(topic)).toList();
  }

  private static String header(ConsumerRecord<String, String> record, String name) {
    var header = record.headers().lastHeader(name);
    assertThat(header).as("header %s", name).isNotNull();
    return new String(header.value(), StandardCharsets.UTF_8);
  }

  private static KafkaProducer<String, String> producer() {
    Properties props = new Properties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    return new KafkaProducer<>(props);
  }

  private static KafkaConsumer<String, String> consumer() {
    Properties props = new Properties();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
    props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-replay-reader");
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    return new KafkaConsumer<>(props);
  }
}
