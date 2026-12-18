#!/bin/sh
# «Ненадёжный поставщик»: отправляет контрольный набор переводов в топик transfers.
#
# Запуск:  docker compose run --rm tools generate.sh [--summary | --print]
#   без параметров  отправить 8949 записей в Kafka (около 3 минут при RATE=50)
#   --summary       показать описание набора и эталонные балансы, Kafka не нужна
#   --print         напечатать записи в порядке отправки («ключ|значение»), Kafka не нужна
#
# Переменные окружения:
#   BS     адреса брокеров (по умолчанию kafka-1:9092,kafka-2:9092,kafka-3:9092)
#   TOPIC  входной топик (по умолчанию transfers)
#   RATE   записей в секунду, не меньше 12; 0 – без ограничения скорости (по умолчанию 50)
#   FORCE  1 – писать и в непустой топик (по умолчанию отказ: данные задублируются)
set -eu

DIR=$(cd "$(dirname "$0")" && pwd)
AWK_LIB="$DIR/scripts/transfers.awk"
BS=${BS:-kafka-1:9092,kafka-2:9092,kafka-3:9092}
TOPIC=${TOPIC:-transfers}
RATE=${RATE:-50}
FORCE=${FORCE:-0}

if command -v kafka-topics.sh >/dev/null 2>&1; then
    KBIN=""
else
    KBIN="${KAFKA_HOME:-/opt/kafka}/bin/"
fi

case "${1:-}" in
    --summary)
        awk -v mode=summary -f "$AWK_LIB"
        exit 0
        ;;
    --print)
        awk -v mode=stream -v rate=0 -f "$AWK_LIB"
        exit 0
        ;;
    "")
        ;;
    *)
        echo "Неизвестный параметр: $1. Допустимо: --summary, --print или без параметров." >&2
        exit 2
        ;;
esac

case "$RATE" in
    ''|*[!0-9]*) echo "RATE должен быть целым числом" >&2; exit 2 ;;
esac
if [ "$RATE" -ne 0 ] && [ "$RATE" -lt 12 ]; then
    echo "RATE=$RATE слишком мал: при скорости ниже 12 записей/с дубль может отстать от оригинала больше чем на 30 с" >&2
    exit 2
fi

echo "→ Проверяю топик $TOPIC"
if ! DESCRIBE=$("${KBIN}kafka-topics.sh" --bootstrap-server "$BS" --describe --topic "$TOPIC" 2>/dev/null); then
    echo "Топик $TOPIC не найден. Создайте его (раздел 3 задания) и повторите запуск." >&2
    exit 1
fi
echo "$DESCRIBE" | head -1 | sed 's/^/  /'

RECORDS=$("${KBIN}kafka-get-offsets.sh" --bootstrap-server "$BS" --topic "$TOPIC" --time latest 2>/dev/null \
    | awk -F: '{ s += $NF } END { print s + 0 }')
if [ "$RECORDS" -gt 0 ] && [ "$FORCE" != "1" ]; then
    echo "В топике $TOPIC уже $RECORDS записей. Пересоздайте топик перед новым опытом" >&2
    echo "или запустите с FORCE=1, если повтор данных – осознанная часть опыта." >&2
    exit 1
fi

if [ "$RATE" -eq 0 ]; then
    echo "→ Отправляю набор без ограничения скорости"
else
    echo "→ Отправляю набор со скоростью не выше $RATE записей/с (около $((8949 / RATE + 1)) с)"
fi
START=$(date +%s)
awk -v mode=stream -v rate="$RATE" -v progress=1 -f "$AWK_LIB" \
    | "${KBIN}kafka-console-producer.sh" --bootstrap-server "$BS" --topic "$TOPIC" \
        --reader-property parse.key=true \
        --reader-property 'key.separator=|' \
        --command-property acks=all \
        --command-property linger.ms=20
END=$(date +%s)

RECORDS=$("${KBIN}kafka-get-offsets.sh" --bootstrap-server "$BS" --topic "$TOPIC" --time latest 2>/dev/null \
    | awk -F: '{ s += $NF } END { print s + 0 }')
echo "✓ Готово за $((END - START)) с; в топике $TOPIC записей: $RECORDS"
