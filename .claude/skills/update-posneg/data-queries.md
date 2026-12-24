# Queries on the data

For a text the tally can't settle (SKILL.md, step 3). The user runs them on the data VM.

Examples of what one can settle: which tests carry the text and with what share; `TEST_OUTCOME` (A, N) and the values
next to it (a text on rows with outcome A is rarely negative); the text next to the same people's other results; whether a
date in a text is the event's. Write it for this text, with `$RUN` (the VM's variable for the latest run), and test it on
a synthetic run first. It returns aggregates only, each of at least 5 people (`HAVING people >= 5`), never rows or
FINNGENIDs. Give each long value a bash variable, and say what each outcome would mean for the answer.

## Is a date in the text the event's?
A date matters for privacy: `APPROX_EVENT_DATETIME` is shifted by up to two weeks, but dates in the free text are not, so a
text with the date of the event undoes the shift. Do its dates fall within 14 days of the event?
```bash
D='\\b[0-3]?[0-9][.][01]?[0-9][.](?:19|20)?[0-9]{2}\\b'
F="file('$RUN', Parquet)"
S="SELECT FINNGENID p, extract(MEASUREMENT_FREE_TEXT, '$D') d, APPROX_EVENT_DATETIME e FROM $F WHERE d <> ''"
T="toDate(parseDateTimeBestEffortOrNull(if(match(d, '[.][0-9]{2}$'), concat(substring(d, 1, length(d)-2), '20', right(d, 2)), d)))"
G="abs(dateDiff('day', $T, toDate(left(e, 10))))"
Q="SELECT multiIf($G <= 14, 'within 14 days', $G > 14, 'further', 'not a date') gap, uniqExact(p) people FROM ($S)"
clickhouse local -q "$Q GROUP BY gap HAVING people >= 5 ORDER BY gap FORMAT PrettyCompact"
```
Mostly within 14 days: event dates. Tell the user such a text mustn't be public (no row in the table). Mostly further: a
method or form date.
