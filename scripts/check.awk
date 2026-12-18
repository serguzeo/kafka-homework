# Сверка выходных топиков с эталоном контрольного набора.
# Входные файлы (в этом порядке): эталон (transfers.awk, mode=reference), служебные сведения,
# проводки, балансы, дубли. Дампы топиков – строки «ключ<TAB>значение» в порядке чтения.

function example(kind, text) {
    if (exampleCount[kind] < 5) {
        exampleCount[kind]++
        examples[kind, exampleCount[kind]] = text
    }
}

function isNumber(s) {
    return s ~ /^[+-]?[0-9]+$/
}

FILENAME == refFile {
    if ($1 == "T") { nT++; tid[nT] = $2; tFrom[$2] = $3; tTo[$2] = $4; tAmount[$2] = $5; known[$2] = 1 }
    else if ($1 == "D") { expDup[$2] = $3; expDupTotal += $3 }
    else if ($1 == "B") { nB++; bAcc[nB] = $2; expBal[$2] = $3 }
    next
}

FILENAME == metaFile {
    split($0, kv, "=")
    meta[kv[1]] = kv[2]
    next
}

FILENAME == ledgerFile {
    ledgerRecords++
    split($0, kv, "\t")
    account = kv[1]
    n = split(kv[2], f, " ")
    if (n != 2 || !isNumber(f[2]) || account == "" || account == "null") {
        ledgerMalformed++
        example("malformed", $0)
        next
    }
    id = f[1]
    cnt[id]++
    entAcc[id, cnt[id]] = account
    entAmt[id, cnt[id]] = f[2] + 0
    entRaw[id, cnt[id]] = account " " kv[2]
    if (!(id in known) && !(id in unknownSeen)) {
        unknownSeen[id] = 1
        unknownIds++
        example("unknown", $0)
    }
    next
}

FILENAME == balancesFile {
    balanceRecords++
    split($0, kv, "\t")
    if (!isNumber(kv[2])) {
        balanceMalformed++
        example("malformed", "balances: " $0)
        next
    }
    lastBal[kv[1]] = kv[2] + 0
    next
}

FILENAME == duplicatesFile {
    dupRecords++
    split($0, kv, "\t")
    gotDup[kv[1]]++
    next
}

END {
    # C1. Проводки
    for (i = 1; i <= nT; i++) {
        id = tid[i]
        c = cnt[id] + 0
        a = tAmount[id] + 0
        desc = id " (" tFrom[id] " " tTo[id] " " a "): "
        got = ""
        for (k = 1; k <= c && k <= 4; k++) {
            got = got (k > 1 ? ", " : "") entRaw[id, k]
        }
        if (c == 0) { missing++; example("missing", desc "нет проводок"); continue }
        if (c > 2) { extra++; example("extra", desc "проводок " c ": " got); continue }
        if (c == 1) { partial++; example("partial", desc "одна проводка: " got); continue }
        ok1 = entAcc[id, 1] == tFrom[id] && entAmt[id, 1] == -a && entAcc[id, 2] == tTo[id] && entAmt[id, 2] == a
        ok2 = entAcc[id, 2] == tFrom[id] && entAmt[id, 2] == -a && entAcc[id, 1] == tTo[id] && entAmt[id, 1] == a
        if (ok1 || ok2) { okCount++ } else { wrong++; example("wrong", desc "неверные проводки: " got) }
    }

    # C2, C3. Балансы
    sum = 0
    for (acc in lastBal) {
        accounts++
        sum += lastBal[acc]
        if (!(acc in expBal)) { unexpectedAccounts++; example("balance", acc ": такого счёта нет в наборе") }
    }
    for (i = 1; i <= nB; i++) {
        acc = bAcc[i]
        if (!(acc in lastBal)) {
            mismatched++
            example("balance", acc ": ожидалось " expBal[acc] ", баланса нет")
        } else if (lastBal[acc] != expBal[acc]) {
            mismatched++
            example("balance", acc ": ожидалось " expBal[acc] ", получено " lastBal[acc])
        }
    }

    # C4. Дубли
    for (id in gotDup) {
        d = gotDup[id] - expDup[id]
        if (d > 0) { extraDups += d; example("dups", id ": отбраковано " gotDup[id] ", поставщик прислал дублей " (expDup[id] + 0)) }
    }
    for (id in expDup) {
        d = expDup[id] - gotDup[id]
        if (d > 0) { missedDups += d; example("dups", id ": отбраковано " (gotDup[id] + 0) ", поставщик прислал дублей " expDup[id]) }
    }

    c1 = (okCount == nT && unknownIds == 0 && ledgerMalformed == 0 && ledgerRecords == 2 * nT)
    c2 = (sum == 0 && balanceMalformed == 0 && accounts > 0)
    c3 = (mismatched == 0 && unexpectedAccounts == 0 && balanceMalformed == 0)
    c4 = (extraDups == 0 && missedDups == 0)

    uncommitted = meta["ledger_read_uncommitted"]
    printf "Результаты для префикса %s (чтение read_committed)\n\n", prefix
    printf "Проводки (%s.ledger)\n", prefix
    printf "  записей: %d, ожидалось %d\n", ledgerRecords, 2 * nT
    if (uncommitted != "") {
        printf "  записей при read_uncommitted: %d (из отменённых транзакций: %d)\n", uncommitted, uncommitted - ledgerRecords
    }
    printf "  переводов верно: %d из %d\n", okCount, nT
    printf "  без проводок: %d, с одной проводкой: %d, с лишними: %d, с неверными: %d\n", missing + 0, partial + 0, extra + 0, wrong + 0
    printf "  неизвестных идентификаторов: %d, строк не по формату: %d\n\n", unknownIds + 0, ledgerMalformed + 0
    printf "Балансы (%s.balances)\n", prefix
    printf "  записей: %d, счетов: %d из %d, сумма последних балансов: %d\n", balanceRecords, accounts + 0, nB, sum
    printf "  счетов с балансом не как в эталоне: %d, лишних счетов: %d\n\n", mismatched + 0, unexpectedAccounts + 0
    printf "Дубли (%s.duplicates)\n", prefix
    printf "  записей: %d, поставщик прислал: %d, лишних: %d, пропущенных: %d\n\n", dupRecords, expDupTotal, extraDups + 0, missedDups + 0

    split("missing partial extra wrong unknown malformed balance dups", kinds, " ")
    split("без проводок|одна проводка из двух|лишние проводки|неверные проводки|неизвестные идентификаторы|строки не по формату|балансы|дубли", titles, "|")
    for (k = 1; k <= 8; k++) {
        if (exampleCount[kinds[k]] > 0) {
            if (!printedHeader) { printf "Примеры расхождений\n"; printedHeader = 1 }
            printf "  %s:\n", titles[k]
            for (j = 1; j <= exampleCount[kinds[k]]; j++) {
                printf "    %s\n", examples[kinds[k], j]
            }
        }
    }
    if (printedHeader) { printf "\n" }

    printf "Проверки\n"
    printf "  %s C1  каждый перевод – ровно две верные проводки\n", c1 ? "✓" : "✗"
    printf "  %s C2  сумма балансов равна 0\n", c2 ? "✓" : "✗"
    printf "  %s C3  балансы совпадают с эталоном\n", c3 ? "✓" : "✗"
    printf "  %s C4  отбракованы ровно дубли поставщика\n", c4 ? "✓" : "✗"
    exit (c1 && c2 && c3 && c4) ? 0 : 1
}
