package ru.cu;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.processor.StateRestoreListener;
import org.apache.kafka.streams.processor.api.ContextualProcessor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.WindowStore;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

/**
 * Сервис переводов между счетами на Kafka Streams.
 * <p/>
 * Параметры передаются переменными окружения (их задаёт сервис streams в compose.yaml):
 *   BOOTSTRAP      адреса брокеров
 *   INPUT_TOPIC    входной топик, по умолчанию transfers
 *   OUTPUT_PREFIX  префикс выходных топиков: <префикс>.ledger, <префикс>.balances, <префикс>.duplicates
 *   GUARANTEE      at_least_once или exactly_once
 * <p/>
 * Сборка: mvn package, результат – target/transfers-streams.jar.
 */
public class TransferStreamsApp {
    private static final Duration DEDUP_WINDOW = Duration.ofMinutes(1);
    private static final String SEEN_IDS = "seen-transfers";
    private static final String BALANCES = "account-balances";

    record Config(String bootstrap, String inputTopic, String outputPrefix, String guarantee) {

        static Config fromEnv() {
            return new Config(
                env("BOOTSTRAP", "kafka-1:9092,kafka-2:9092,kafka-3:9092"),
                env("INPUT_TOPIC", "transfers"),
                env("OUTPUT_PREFIX", null),
                env("GUARANTEE", "exactly_once")
            );
        }

        String ledgerTopic() { return outputPrefix + ".ledger"; }
        String balancesTopic() { return outputPrefix + ".balances"; }
        String duplicatesTopic() { return outputPrefix + ".duplicates"; }

        private static String env(String name, String defaultValue) {
            String value = System.getenv(name);
            if (value == null || value.isBlank()) {
                if (defaultValue == null) {
                    throw new IllegalArgumentException("Не задана переменная окружения " + name);
                }
                return defaultValue;
            }
            return value;
        }
    }

    public static void main(String[] args) throws InterruptedException {
        Config config = Config.fromEnv();
        System.out.println("Запуск: " + config);

        Topology topology = buildTopology(config);
        System.out.println(topology.describe());
        KafkaStreams streams = new KafkaStreams(topology, streamsProperties(config));
        streams.setStateListener((newState, oldState) ->
                System.out.println("Состояние приложения: " + oldState + " -> " + newState));
        streams.setGlobalStateRestoreListener(new StateRestoreListener() {
            @Override
            public void onRestoreStart(TopicPartition partition, String store, long startOffset, long endOffset) {
                System.out.printf("Восстановление %s из %s: оффсеты %d..%d%n", store, partition, startOffset, endOffset);
            }

            @Override
            public void onBatchRestored(TopicPartition partition, String store, long batchEndOffset, long numRestored) {
            }

            @Override
            public void onRestoreEnd(TopicPartition partition, String store, long totalRestored) {
                System.out.printf("Восстановление %s из %s завершено: %d записей%n", store, partition, totalRestored);
            }
        });

        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close(Duration.ofSeconds(30));
            stopped.countDown();
        }));
        streams.start();
        stopped.await();
    }

    static Properties streamsProperties(Config config) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "transfers-" + config.outputPrefix());
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrap());
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, switch (config.guarantee()) {
            case "exactly_once" -> StreamsConfig.EXACTLY_ONCE_V2;
            case "at_least_once" -> StreamsConfig.AT_LEAST_ONCE;
            default -> throw new IllegalArgumentException("Неизвестный GUARANTEE: " + config.guarantee());
        });
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 5_000);
        props.put(StreamsConfig.consumerPrefix(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG), 10_000);
        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 3);
        props.put(StreamsConfig.topicPrefix(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG), "2");
        return props;
    }

    static Topology buildTopology(Config config) {
        var seen = Stores.windowStoreBuilder(
                Stores.persistentWindowStore(SEEN_IDS, DEDUP_WINDOW, DEDUP_WINDOW, false),
                Serdes.String(), Serdes.Boolean());
        var balances = Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(BALANCES), Serdes.String(), Serdes.Long());

        return new Topology()
                .addSource("transfers", config.inputTopic())
                .addProcessor("post-transfer", PostTransfer::new, "transfers")
                .addStateStore(seen, "post-transfer")
                .addSink("duplicates", config.duplicatesTopic(), "post-transfer")
                .addSink("ledger", config.ledgerTopic(), "post-transfer")

                .addSource("postings", config.ledgerTopic())
                .addProcessor("update-balance", UpdateBalance::new, "postings")
                .addStateStore(balances, "update-balance")
                .addSink("balances", config.balancesTopic(), "update-balance");
    }

    private static class PostTransfer extends ContextualProcessor<String, String, String, String> {
        private WindowStore<String, Boolean> seen;

        @Override
        public void init(ProcessorContext<String, String> context) {
            super.init(context);
            seen = context.getStateStore(SEEN_IDS);
        }

        @Override
        public void process(Record<String, String> transfer) {
            String id = transfer.key();
            long time = transfer.timestamp();
            // Обе границы fetch включены. Ровно через минуту номер снова свободен.
            long first = time - DEDUP_WINDOW.toMillis() + 1;
            try (var matches = seen.fetch(id, first, time)) {
                if (matches.hasNext()) {
                    context().forward(transfer, "duplicates");
                    return;
                }
            }

            seen.put(id, true, time);
            String[] fields = transfer.value().split(" ");
            String from = fields[0];
            String to = fields[1];
            String amount = fields[2];
            context().forward(transfer.withKey(from).withValue(id + " -" + amount), "ledger");
            context().forward(transfer.withKey(to).withValue(id + " +" + amount), "ledger");
        }
    }

    private static class UpdateBalance extends ContextualProcessor<String, String, String, String> {
        private KeyValueStore<String, Long> balances;

        @Override
        public void init(ProcessorContext<String, String> context) {
            super.init(context);
            balances = context.getStateStore(BALANCES);
        }

        @Override
        public void process(Record<String, String> posting) {
            String account = posting.key();
            String value = posting.value();
            long delta = Long.parseLong(value.substring(value.indexOf(' ') + 1));
            Long previous = balances.get(account);
            long balance = (previous == null ? 0L : previous) + delta;
            balances.put(account, balance);
            context().forward(posting.withValue(Long.toString(balance)));
        }
    }
}
