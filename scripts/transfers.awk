# Контрольный набор «ненадёжного поставщика» для домашней работы по неделям 13–14.
#
# Набор детерминирован: генератор псевдослучайных чисел Парка – Миллера считается в целых числах,
# поэтому результат одинаков в любой реализации awk (busybox, mawk, gawk, BSD awk).
#
# Режимы (переменная mode):
#   stream    – строки «<id>|<значение>» в порядке отправки; rate > 0 – не быстрее rate записей в секунду
#   reference – эталон для проверки: T <id> <со счёта> <на счёт> <сумма>, D <id> <число дублей>, B <счёт> <баланс>
#   summary   – краткое описание набора для человека

function rnd() {
    seed = seed * 16807
    seed = seed - int(seed / 2147483647) * 2147483647
    return seed
}

function rint(n) {
    r = rnd()
    return r - int(r / n) * n
}

function account(i) {
    return sprintf("a%03d", i)
}

function push(slot, line) {
    if (slot in queue) {
        queue[slot] = queue[slot] SUBSEP line
    } else {
        queue[slot] = line
    }
    if (slot > maxSlot) {
        maxSlot = slot
    }
}

BEGIN {
    seed = 2026
    N = 8000          # переводов
    A = 200           # клиентских счетов a001..a200
    MAX_DELAY = 300   # дубль отстаёт от оригинала не более чем на 300 переводов
    maxSlot = 0
    dupRecords = 0
    dupTransfers = 0

    for (i = 1; i <= N; i++) {
        id = sprintf("tx-%05d", i)
        if (i <= A) {
            from = "cash"
            to = account(i)
            amount = 5000 + rint(15001)
        } else {
            f = 1 + rint(A)
            t = 1 + rint(A - 1)
            if (t >= f) {
                t++
            }
            from = account(f)
            to = account(t)
            amount = 1 + rint(2000)
        }
        value = from " " to " " amount
        tFrom[i] = from
        tTo[i] = to
        tAmount[i] = amount
        balance[from] -= amount
        balance[to] += amount
        push((i - 1) * 10, id "|" value)

        if (rint(100) < 10) {
            copies = (rint(100) < 20) ? 2 : 1
            for (c = 1; c <= copies; c++) {
                d = 1 + rint(MAX_DELAY)
                push((i - 1 + d) * 10 + c, id "|" value)
            }
            dups[i] = copies
            dupRecords += copies
            dupTransfers++
        }
    }
    total = N + dupRecords

    if (mode == "reference") {
        for (i = 1; i <= N; i++) {
            printf "T tx-%05d %s %s %d\n", i, tFrom[i], tTo[i], tAmount[i]
            if (i in dups) {
                printf "D tx-%05d %d\n", i, dups[i]
            }
        }
        printf "B cash %d\n", balance["cash"]
        for (i = 1; i <= A; i++) {
            printf "B %s %d\n", account(i), balance[account(i)]
        }
        exit
    }

    if (mode == "summary") {
        printf "Контрольный набор (seed 2026, одинаков у всех)\n"
        printf "  переводов:              %d (первые %d – пополнения со счёта cash)\n", N, A
        printf "  счетов:                 %d клиентских a001..a%03d + cash\n", A, A
        printf "  продублированных:       %d переводов\n", dupTransfers
        printf "  записей-дублей:         %d\n", dupRecords
        printf "  всего записей:          %d\n", total
        printf "  дубль отстаёт от оригинала не более чем на %d переводов\n", MAX_DELAY
        printf "\nПервые записи в порядке отправки (ключ | значение):\n"
        shown = 0
        for (s = 0; s <= maxSlot && shown < 6; s++) {
            if (s in queue) {
                n = split(queue[s], lines, SUBSEP)
                for (k = 1; k <= n && shown < 6; k++) {
                    printf "  %s\n", lines[k]
                    shown++
                }
            }
        }
        printf "\nЭталонные балансы (каждый перевод учтён ровно один раз):\n"
        printf "  cash  %10d\n  a001  %10d\n  a002  %10d\n  a200  %10d\n", balance["cash"], balance["a001"], balance["a002"], balance["a200"]
        sum = balance["cash"]
        for (i = 1; i <= A; i++) {
            sum += balance[account(i)]
        }
        printf "  сумма балансов всех счетов: %d\n", sum
        exit
    }

    # mode == "stream"
    batch = rate > 0 ? int(rate / 10) : 0
    if (rate > 0 && batch < 1) {
        batch = 1
    }
    pause = rate > 0 ? batch / rate : 0
    sent = 0
    for (s = 0; s <= maxSlot; s++) {
        if (!(s in queue)) {
            continue
        }
        n = split(queue[s], lines, SUBSEP)
        for (k = 1; k <= n; k++) {
            print lines[k]
            sent++
            if (batch > 0 && sent % batch == 0) {
                fflush()
                system("sleep " pause)
            }
            if (progress && sent % 1000 == 0) {
                printf "  отправлено %d из %d\n", sent, total > "/dev/stderr"
            }
        }
    }
    fflush()
    if (progress) {
        printf "  отправлено %d из %d\n", sent, total > "/dev/stderr"
    }
}
