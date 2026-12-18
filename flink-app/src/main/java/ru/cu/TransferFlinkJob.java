package ru.cu;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Сервис переводов между счетами на Apache Flink, заготовка домашней работы по неделям 13–14.
 * <p/>
 * Параметры задания:
 *   --bootstrap      адреса брокеров, по умолчанию kafka-1:9092,kafka-2:9092,kafka-3:9092
 *   --input-topic    входной топик, по умолчанию transfers
 *   --output-prefix  префикс выходных топиков: <префикс>.ledger, <префикс>.balances, <префикс>.duplicates
 *   --guarantee      at_least_once или exactly_once
 *
 * Сборка: mvn package, результат – target/transfers-flink.jar.
 * Запуск на кластере стенда:
 *   docker compose exec jobmanager flink run -d /flink-app/target/transfers-flink.jar --output-prefix eos --guarantee exactly_once
 */
public class TransferFlinkJob {

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        String bootstrap = params.get("bootstrap", "kafka-1:9092,kafka-2:9092,kafka-3:9092");
        String inputTopic = params.get("input-topic", "transfers");
        String outputPrefix = params.getRequired("output-prefix");
        String guarantee = params.get("guarantee", "exactly_once");
        System.out.printf("Запуск: bootstrap=%s, input=%s, prefix=%s, guarantee=%s%n",
                bootstrap, inputTopic, outputPrefix, guarantee);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Контрольные точки, источник, граф обработки и приёмники – разделы 4–5 задания.

        env.execute("transfers-" + outputPrefix);
    }
}
