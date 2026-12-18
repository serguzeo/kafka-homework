#!/bin/sh
# Проверка результата: читает выходные топики <префикс>.ledger, <префикс>.balances, <префикс>.duplicates
# консьюмером с read_committed и сверяет их с эталоном контрольного набора.
#
# Запуск:  docker compose run --rm tools check.sh <префикс> [--offline]
#   <префикс>   префикс выходных топиков, например eos или alos
#   --offline   не читать Kafka, повторно проверить дампы, сохранённые прошлым запуском в results/<префикс>/
#
# Переменные окружения:
#   BS          адреса брокеров (по умолчанию kafka-1:9092,kafka-2:9092,kafka-3:9092)
#   TOPIC       входной топик (по умолчанию transfers)
#   TIMEOUT_MS  сколько ждать новых записей, прежде чем считать топик прочитанным (по умолчанию 10000)
#
# Запускайте проверку после того, как поставщик закончил отправку, а приложение обработало все записи.
# Результат: results/<префикс>/check.txt; дампы топиков – там же. Код возврата 0, если C1–C4 выполнены.
set -eu

DIR=$(cd "$(dirname "$0")" && pwd)
BS=${BS:-kafka-1:9092,kafka-2:9092,kafka-3:9092}
TOPIC=${TOPIC:-transfers}
TIMEOUT_MS=${TIMEOUT_MS:-10000}

PREFIX=${1:-}
MODE=${2:-}
if [ -z "$PREFIX" ] || [ "${PREFIX#-}" != "$PREFIX" ]; then
    echo "Использование: check.sh <префикс выходных топиков> [--offline]" >&2
    exit 2
fi
if [ -n "$MODE" ] && [ "$MODE" != "--offline" ]; then
    echo "Неизвестный параметр: $MODE" >&2
    exit 2
fi

if command -v kafka-topics.sh >/dev/null 2>&1; then
    KBIN=""
else
    KBIN="${KAFKA_HOME:-/opt/kafka}/bin/"
fi

OUT="results/$PREFIX"
mkdir -p "$OUT"

# Читает топик целиком; печатает число прочитанных записей.
consume() {
    "${KBIN}kafka-console-consumer.sh" --bootstrap-server "$BS" --topic "$1" --from-beginning \
        --isolation-level "$2" \
        --formatter-property print.key=true \
        --command-property group.protocol=consumer \
        --timeout-ms "$TIMEOUT_MS" >"$3" 2>"$3.log" || true
    sed -n 's/^Processed a total of \([0-9]*\) messages.*/\1/p' "$3.log" | tail -1
}

# Печатает строку описания топика или сообщение об его отсутствии.
describe() {
    if line=$("${KBIN}kafka-topics.sh" --bootstrap-server "$BS" --describe --topic "$1" 2>/dev/null | head -1) \
        && [ -n "$line" ]; then
        echo "$line" | awk -F'\t' '{
            out = ""
            for (i = 1; i <= NF; i++) if ($i !~ /^TopicId:/) out = out (out == "" ? "" : "  ") $i
            print out }'
    else
        echo "Topic: $1  НЕ НАЙДЕН"
    fi
}

if [ "$MODE" != "--offline" ]; then
    echo "→ Настройки топиков"
    {
        describe "$TOPIC"
        for t in ledger balances duplicates; do
            describe "$PREFIX.$t"
        done
    } > "$OUT/topics.txt"
    sed 's/^/  /' "$OUT/topics.txt"
    if grep -q 'НЕ НАЙДЕН' "$OUT/topics.txt"; then
        echo "Не все топики найдены: проверьте префикс и создание топиков." >&2
        exit 1
    fi

    echo "→ Читаю $PREFIX.ledger (read_committed)"
    n=$(consume "$PREFIX.ledger" read_committed "$OUT/ledger.txt"); echo "  записей: ${n:-?}"
    echo "→ Читаю $PREFIX.ledger (read_uncommitted)"
    u=$(consume "$PREFIX.ledger" read_uncommitted "$OUT/ledger-uncommitted.txt"); echo "  записей: ${u:-?}"
    echo "→ Читаю $PREFIX.balances (read_committed)"
    n=$(consume "$PREFIX.balances" read_committed "$OUT/balances.txt"); echo "  записей: ${n:-?}"
    echo "→ Читаю $PREFIX.duplicates (read_committed)"
    n=$(consume "$PREFIX.duplicates" read_committed "$OUT/duplicates.txt"); echo "  записей: ${n:-?}"
    {
        echo "checked_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
        echo "ledger_read_uncommitted=${u:-}"
    } > "$OUT/meta.txt"
    rm -f "$OUT/ledger-uncommitted.txt"
else
    for f in ledger.txt balances.txt duplicates.txt meta.txt; do
        if [ ! -f "$OUT/$f" ]; then
            echo "Нет сохранённого дампа $OUT/$f: сначала выполните check.sh $PREFIX без --offline" >&2
            exit 1
        fi
    done
fi

awk -v mode=reference -f "$DIR/scripts/transfers.awk" > "$OUT/reference.txt"
echo
set +e
awk -v prefix="$PREFIX" \
    -v refFile="$OUT/reference.txt" -v metaFile="$OUT/meta.txt" \
    -v ledgerFile="$OUT/ledger.txt" -v balancesFile="$OUT/balances.txt" -v duplicatesFile="$OUT/duplicates.txt" \
    -f "$DIR/scripts/check.awk" \
    "$OUT/reference.txt" "$OUT/meta.txt" "$OUT/ledger.txt" "$OUT/balances.txt" "$OUT/duplicates.txt" \
    > "$OUT/check.txt"
STATUS=$?
set -e
cat "$OUT/check.txt"
echo
echo "Сохранено: $OUT/check.txt (дампы топиков – в $OUT/)"
exit $STATUS
