# Script expression semantics guide

Kahuna script is the language a transaction script is written in. This guide covers the parts of it whose
behavior a script author must know exactly: what counts as a condition, how numbers compare, what
happens when a number leaves its range, when an operand is evaluated, how `SWITCH` picks a branch, how a range is bounded, which statement the
`NOT FOUND`, `NOT SET`, `NOT DELETED` and `NOT EXTENDED` guards ask about, and which statements a
transaction refuses. It is not a full language reference.

## Conditions are boolean

`IF`, `&&`, `||` and `!` all take a boolean. A number, a string, or a null in a condition is a script
error that names the line.

```
IF 1 THEN … END            -- error: expected a boolean, found LongType
IF x == 1 THEN … END       -- correct
IF count(items) > 0 THEN … -- correct
```

Use a comparison to turn a value into a condition. A cast function such as `to_bool` also produces a
boolean where that is what you mean.

The language had two rules before: `IF` required a boolean and quietly took the `ELSE` branch for
anything else, while `&&` treated any non-zero number as true. So `IF 1 THEN` ran the `ELSE` branch and
`IF 1 && 1 THEN` ran the `THEN` branch. One rule now covers both, and a condition that is not a boolean
is reported rather than guessed at.

## `&&` and `||` stop as soon as the answer is known

A false left operand of `&&` returns false, and the right operand is never evaluated. A true left
operand of `||` returns true, with the same effect. This makes the ordinary guard work:

```
IF d != 0 && n / d > 1 THEN … END
```

With `d` equal to zero the division never runs. The operand that is skipped is not type-checked either,
so `false && 1` is false rather than an error.

Expression evaluation has no side effect a script can depend on, so a skipped operand changes only the
work avoided and the errors not raised.

## Division by zero is an error for every numeric type

`1 / 0` and `1.0 / 0.0` both raise a script error that names the line. Neither produces an infinity, and
neither leaks a runtime exception to the caller. A zero divisor written as a numeric string, such as
`1 / '0'`, is the same error.

## Integer overflow is an error

Two integers add, subtract, multiply and divide as 64-bit integers. A result outside the range
`-9223372036854775808` to `9223372036854775807` is a script error that names the line. It never wraps
around, and it never turns into a double:

```
RETURN 9223372036854775807 + 1          -- error: Integer overflow: 9223372036854775807 + 1
RETURN 9223372036854775806 + 1          -- 9223372036854775807
RETURN (-9223372036854775807 - 1) / -1  -- error: the one quotient outside the range
RETURN abs(-9223372036854775807 - 1)    -- error: the smallest integer has no positive counterpart
RETURN -(-9223372036854775807 - 1)      -- error: Cannot negate -9223372036854775808
```

A numeric string operand follows the same rule, so `'9223372036854775807' + 1` is the same error.

An earlier version wrapped silently. A counter at the top of the range went to the bottom of it on the
next increment, and the wrapped value was stored. A promotion to a double would be no better: a double
holds every integer only up to 2^53, so a counter or a revision would lose its low digits without notice.
A refused statement writes nothing, so the key keeps its last correct value.

## Numeric limits: `max_int()`, `min_int()`, `max_double()` and `min_double()`

Four functions with no arguments return the limits of the two numeric types:

| Function | Type | Value |
|---|---|---|
| `max_int()` | integer | `9223372036854775807` |
| `min_int()` | integer | `-9223372036854775808` |
| `max_double()` | double | `1.7976931348623157E+308` |
| `min_double()` | double | `-1.7976931348623157E+308` |

`min_double()` is the most negative double, as `double.MinValue` is in .NET. It is not the smallest
positive double, which is what the same name means in C and Java.

Two of these values have no practical literal. `min_int()` has none at all, because its magnitude is one
above the largest integer. `max_double()` needs all 309 digits, because a float literal has no exponent
form.

Because an overflow stops the script, a script that wants another outcome checks the headroom before the
operation, and then chooses what to do:

```
LET v = GET counter
IF to_int(v) > max_int() - @n THEN
  SET counter max_int()      -- cap the counter, or THROW, or reset it
  RETURN 'capped'
END
SET counter (v + @n)
```

The limits are also a start value for a search: `LET lowest = max_double()` before a loop that keeps the
smallest value it sees.

The four names are built-in names, so a user-defined function cannot be registered under any of them.

## Every number is finite

A double in a script is always a finite number. NaN, `Infinity` and `-Infinity` are never script values,
and every operation that would produce one is a script error that names the line:

- a float literal too large for a double, or a non-zero float literal so small that it reads as zero;
- `+`, `-`, `*` and `/` on doubles, when the result overflows;
- `pow()`, for example `pow(10, 400)`, `pow(0, -1)` or `pow(-1, 0.5)`;
- a value returned by a user-defined function, at the top level or inside an array.

A string that spells `NaN`, `Infinity` or a number too large for a double is not a numeric string. An
operator refuses it as an invalid operand, and `to_double` refuses to convert it.

A double result that is too small to represent becomes zero, as in any floating-point arithmetic. That is
a loss of precision, not a different value, so it is not an error.

Because no script value is NaN, every comparison has a definite answer. With NaN, `x < 1` and `x >= 1`
would both be false, and `x == x` would be false too.

A key that already holds the text `NaN`, `Infinity` or `-Infinity` (written by a client, or by a script
before this rule) stays readable with `GET`. A script can return or compare that text as a string, but
it cannot use it in arithmetic or convert it with `to_double`.

## Numeric equality is exact

`==` and `!=` compare numbers exactly.

```
RETURN 1 == 1.0009        -- false
RETURN 1 == 1.0           -- true
```

An earlier version compared doubles within a fixed tolerance of 0.001, so two clearly different values
read as equal and a script had no way to ask for an exact answer. Counters, revisions and any quantity
that must match precisely need an exact comparison.

An integer and a double also compare by their exact values, in `==`, `!=`, `<`, `<=`, `>`, `>=` and in a
`SWITCH` case. The integer is not converted to a double first, because that conversion loses the low
digits of an integer above 2^53:

```
RETURN 9007199254740993 == 9007199254740992.0   -- false (2^53 + 1 against 2^53)
RETURN 9007199254740993 > 9007199254740992.0    -- true
RETURN 9223372036854775807 < 9223372036854775808.0  -- true (the double is 2^63)
RETURN 0 == -0.0                                -- true
```

`min(a, b)` and `max(a, b)` choose by the same exact comparison, and return the chosen argument with its
own type: `max(3, 2.5)` is the integer `3`, and `min(3, 2.5)` is the double `2.5`. When the two are equal,
the first argument is returned.

A script that wants a tolerance states its own:

```
RETURN nearly_equals(1, 1.0009, 0.001)     -- true
RETURN nearly_equals(1, 1.0009, 0.0001)    -- false
```

`nearly_equals(a, b, tolerance)` takes two numbers and a non-negative tolerance, and is true when the two
differ by no more than that tolerance.

## Ranges include both bounds

`a..b` is every integer from `a` through `b`, both included. `10..15` is the six values 10, 11, 12, 13,
14 and 15.

A start above the end is an empty range rather than an error, so a loop over `0..n-1` runs no iterations
when `n` is zero:

```
FOR i IN 0..count(items)-1 DO … END
```

A range is materialized when it is evaluated, so its length is capped at 100,000 elements. A larger range
is a script error. Iterate in batches if you need more.

## Literals and unary minus

An integer literal is written in decimal or in hexadecimal with a `0x` prefix. `0x1A` is 26. A
hexadecimal literal is a bit pattern, so one with the top bit set reads back negative, exactly as the
same literal does in C#.

A minus sign is an operator, never part of the literal. `5-3` is a subtraction whether or not
it is padded with spaces, and a value or a variable can be negated:

```
RETURN 5-3        -- 2
RETURN -5         -- -5
RETURN -x         -- negates the variable
RETURN -2 * 3     -- -6, because unary minus binds tighter than multiplication
```

A literal outside the range of its type is a script error naming the line, not an overflow exception.
This covers an integer literal above `9223372036854775807`, a float literal too large for a double, and
a non-zero float literal so small that it would read as zero. The smallest integer,
`-9223372036854775808`, has no literal form, because its magnitude is one above the largest integer;
use `min_int()`.

Numbers in strings, in `to_int`, `to_double` and the operators, are always read with the invariant
culture: the decimal separator is `.` and there is no thousands separator, whatever the culture of the
server.

## Converting numbers: `to_int` and `to_double`

`to_int` (and its aliases `to_integer`, `to_long` and `to_number`) converts a double by truncation toward
zero. A double outside the 64-bit integer range is a script error, not the nearest integer:

```
RETURN to_int(2.5)           -- 2
RETURN to_int(-1.5)          -- -1
RETURN to_int(round(2.7, 0)) -- 3, when rounding is what you want
RETURN to_int(pow(2, 63))    -- error: out of range
```

`to_int` of a string reads a whole number, and `to_double` of a string reads any finite number. An empty
string converts to `0` in both. A string that is not a number, or that spells `NaN`, `Infinity` or a
value too large for the type, is a script error.

`round(x, digits)` accepts 0 to 15 digits. Any other count is a script error. A value exactly halfway
rounds to the even neighbor, so `round(2.5, 0)` is `2` and `round(3.5, 0)` is `4`.

## Numeric statement options

The integers that statements take as options are checked the same way, so a value outside the range a
statement accepts is a script error that names the line. It is never cut down to fit:

- `SET … EX ms` takes an integer from 0 to 2147483647 milliseconds. `0` means no expiry.
- `EXTEND key ms` takes an integer literal from 0 to 2147483647 milliseconds.
- `GET key AT revision` and `EXISTS key AT revision` take a non-negative integer literal.
- `GET … AS OF ms` takes a whole number of milliseconds above zero, and `SET … CMPREV revision` takes a
  whole number. Each accepts an integer, a double that holds a whole number, or a string that holds one.
  A fraction, a value outside the 64-bit range or a string that is not a whole number is an error.

The integer literal of `EXTEND` and `AT` reads like any other integer literal, so the hexadecimal form
works: `EXTEND key 0xEA60` extends by 60,000 milliseconds.

## Every character must be recognized

A character that starts no token is a script error that names the character and its column. Nothing is
silently dropped:

```
SET a 1; SET b 2      -- error: Unexpected character ';'
LET x = 5 % 2         -- error: Unexpected character '%'
```

Statements are separated by nothing but whitespace; there is no statement terminator. When a script has
both a rejected character and a syntax error that follows from it, the character is reported, because it
is the cause and the syntax error is the symptom.

## String escapes

A backslash escape inside a string literal is decoded. Until now the scanner recognized these sequences
but passed them through unchanged, so `"a\nb"` was the four characters `a`, `\`, `n`, `b`, and a value
could not hold a line break at all: the escape did nothing, and a raw control character is not accepted
inside a literal.

These are the recognized escapes:

| Escape | Character |
| --- | --- |
| `\n` `\t` `\r` | line feed, tab, carriage return |
| `\a` `\b` `\f` `\v` `\0` | bell, backspace, form feed, vertical tab, null |
| `\\` | one backslash |
| `\"` `\'` `` \` `` | the matching quote or backtick |
| `\NNN` | the character with that one-to-three-digit octal code, so `\0` is null and `\101` is `A` |
| `\xHH` | the character with that two-digit hexadecimal code |
| `\uHHHH` | the character with that four-digit code |
| `\UHHHHHHHH` | the character with that eight-digit code |

Both quote forms and the backtick identifier form decode the same way.

A single- or double-quoted literal may also hold raw line breaks, so a value can be typed across lines.
The line breaks are kept exactly as written, including any indentation on the following lines:

```
SET x 'first line
second line'      -- the value is "first line\nsecond line"
```

A backtick identifier must stay on one line. Other raw control characters, such as a tab, are still
rejected inside a literal; write them as escapes.

A backtick identifier ends at the first backtick that has no backslash before it, so one line can hold several
of them:

```
SET `orders/1` 10 SET `orders/2` 20      -- two statements, two keys
```

A backtick or a single quote inside the name needs a backslash: `` `it\'s` `` is the name `it's`. A raw one is a
script error.

Any other escape is a script error. Whether `\q` was meant as `q` or as `\q` is unknowable, so neither
reading is guessed. A literal that holds no backslash is untouched, and costs nothing.

## Script size limits

Two limits bound what one request may submit. Both are configurable, and both defaults sit far above any
script a person writes.

| Limit | Default | Option |
| --- | --- | --- |
| Script length, in bytes | 65536 | `--max-script-length` |
| Syntax tree depth | 256 | `--max-script-depth` |

An over-length script is refused before it is parsed. A script past the depth limit is a script error
that names the line.

One depth number covers both shapes that reach the limit, because a statement list is left-recursive:
a flat run of statements is itself a deep spine whose depth is the statement count, exactly as a chain of
operators is deep. Every walker over the tree uses one call frame per level, so an unbounded tree let a
single request exhaust the stack and abort the whole node. Raising the limit trades that margin away.

## `BEGIN` options

`BEGIN` takes a comma-separated option list, and every option in it applies:

```
BEGIN (locking=optimistic, timeout=20000)
  …
END
```

An earlier version discarded every option of a list holding two or more, so such a transaction ran on
defaults: `BEGIN (locking=optimistic, timeout=20000)` ran pessimistic with the default timeout.
Check any script that relies on a multi-option `BEGIN`, since it was not doing what it said.

The accepted options are:

| Option | Values | Default |
|---|---|---|
| `locking` | `pessimistic`, `optimistic` | `pessimistic` |
| `autoCommit` | `true`, `false`, `yes`, `no` | `false` |
| `asyncRelease` | `true`, `false`, `yes`, `no` | `false` |
| `timeout` | milliseconds, greater than zero | the server's default transaction timeout |
| `admissionWait` | milliseconds, zero or more | the server's default admission wait |
| `snapshot` | non-zero Unix epoch milliseconds | none (reads see the latest committed state) |
| `priority` | `background`, `low`, `normal`, `high`, `critical` | the priority the request carried |
| `readValidation` | `none`, `trackAndValidate` | `none` |
| `decisionDurability` | `bestEffort`, `durable` | `bestEffort` |

Option names and values are case-sensitive. An unknown name is a script error: an earlier version
dropped it, so `BEGIN (lockng=optimistic)` or `BEGIN (Locking=optimistic)` ran pessimistic with no
sign that anything was wrong.

Repeating an option is a script error. Which of two values the author meant is unknowable, and a
silently discarded option is the failure the option list exists to avoid.

`timeout` must be greater than zero. Zero is refused rather than read as "no limit": a transaction holds
locks and an admission slot for as long as it runs, and the deadline is the only thing that ends one that
never completes. A value above the server's maximum transaction timeout is clamped to that maximum, the
same as for an interactive transaction. An earlier version let a script run for whatever it asked.

`readValidation=trackAndValidate` checks every key the script read against concurrent writes at commit,
and aborts the transaction if one of them changed. An optimistic transaction always does this, whatever
the option says; the option adds the check to a pessimistic one. It cannot be combined with `snapshot`:
a read pinned to a past timestamp cannot see a write that lands after it, so the check would promise a
guarantee it cannot keep.

`decisionDurability=durable` writes the commit decision to durable storage before the script returns.
A durable transaction cannot modify an ephemeral key, so an `ESET`, `EDELETE` or `EEXTEND` that is part of
the commit aborts it.

A script transaction cannot be a yielding transaction. See the yielding transactions guide.

`admissionWait` is the separate budget for queueing to start, as distinct from `timeout`, which is how
long the transaction may then run. An explicit `admissionWait=0` means "start only if a slot is free
right now" and gives up immediately otherwise; omitting the option takes the operator's default. An
earlier version mapped an explicit zero onto the default, so a caller could not opt out of queueing at
all. A negative value is a script error.

## Array literals

A bracket at the start of an expression builds an array. Elements are evaluated in source order and
may have different types or contain arrays:

```
LET empty = []
LET items = ["a", "b", "c"]
LET mixed = [1, "two", true, [3, 4]]
RETURN items["1"]
```

This returns `b`. A bracket after an expression indexes its result, so `["a", "b"][0]` returns `a`.
Trailing commas and missing elements are syntax errors: `[1,]`, `[,]`, and `[1,,2]` are refused.

Two limits apply. The parsed expression must fit `MaxScriptDepth` (default 256); the element list
also consumes depth, so a literal of roughly 250 elements can reach that limit even without nested
arrays. The evaluated literal must contain at most 100,000 values, counting nested arrays and their
contents each time they appear. Reusing an array twice counts both copies in the expanded value.
Exceeding either limit produces a script error. Build large collections in bounded batches.

`to_json` writes array values as JSON, including nested arrays: `to_json([1, [2, 3]])` returns the
string `[1,[2,3]]`. Lone UTF-16 surrogates encode as U+FFFD. When an array is returned directly, a nested
array travels as JSON text in its result slot: `RETURN [[1], [2]]` produces slots containing `[1]` and
`[2]`. Use `RETURN to_json(...)` when a consumer needs one JSON string for the whole array.

## Array indexing

An index may be a whole number, a double holding a whole number, or a string holding one. A helper
already converted all three, but the bounds check inspected the original expression rather than the
converted index, so every non-integer subscript was reported as out of range.

A fractional index such as `arr[1.9]` is a script error rather than being truncated to `arr[1]`, and an
empty string is a script error rather than being read as `arr[0]`. Both are far more likely to be an
arithmetic mistake or an unset variable than a deliberate request for that element.

## String functions

Seven functions read inside a string. Every one of them compares characters ordinally: it compares the
characters themselves, never a locale's idea of how they sort or fold. Keys, identifiers and packed field
values are not language, and a culture-aware comparison would make one script answer differently on two
nodes whose locales differ.

| Function | Result |
| --- | --- |
| `substring(s, start)` | the rest of `s` from `start` |
| `substring(s, start, length)` | `length` characters of `s` from `start` |
| `starts_with(s, prefix)` | `true` when `s` begins with `prefix` |
| `ends_with(s, suffix)` | `true` when `s` ends with `suffix` |
| `index_of(s, needle)` | the position of the first `needle`, counted from zero, or `-1` |
| `split(s, separator)` | an array of the parts between the separators |
| `trim(s)` | `s` without its leading and trailing whitespace |

Every argument must be a string. A number or a boolean where a string belongs is a script error, which is
the rule `concat`, `upper` and `length` already follow.

Positions count characters from zero. A start equal to the length of the string is the position just past
the last character, and it reads as the empty string, so this works when the separator is the last
character:

```
RETURN substring('a:b:', index_of('a:b:', ':') + 1)   -- 'b:'
RETURN substring('hello', 5)                          -- ''
```

A start past that point, a length that runs past the end, a negative length, and a fractional position are
all script errors that name the line:

```
RETURN substring('hello', 6)        -- error: Start index must be between 0 and 5
RETURN substring('hello', 2, 4)     -- error: Length must not exceed the 3 characters after index 2
RETURN substring('hello', 1, -1)    -- error: Length must not be negative
RETURN substring('hello', 1.5)      -- error: Start index must be a whole number
```

The refusal is deliberate, for the same reason a fractional subscript is refused. A clamp would answer
with a part of the string the arithmetic never asked for, and the author would read a wrong value instead
of seeing the mistake that produced it.

`split` returns the array type the language already has, the one `GET BY BUCKET` and the range operator
produce, so `count()`, subscripting and `FOR … IN` all accept it:

```
LET parts = split(raw, ':')
LET epoch = to_int(parts[0])
FOR p IN split(raw, ':') DO … END
```

Four rules fix what `split` returns:

1. A string with no separator in it is one part, not an empty array.
2. A split of the empty string is one empty part.
3. Every empty part is kept. A leading separator, a trailing separator and two adjacent separators each
   produce an empty part, so the position of a field never depends on whether an earlier field was empty.
4. An empty separator is a script error. One part per character and no cut at all are both plausible
   readings of it, so neither is guessed.

The parts are counted before any of them is built, so the array is sized once and a string that would
produce more than 100,000 parts is refused before the list is allocated. That is the same limit a range
is held to, for the same reason.

## The cluster clock: `hlc()` and `current_time()`

`current_time()` is the wall clock of the node that ran the script, in milliseconds since the unix epoch.
`hlc()` is the physical component of the cluster's hybrid logical clock, on the same scale.
`hlc_counter()` is the logical counter of the same reading, which separates events that fall inside one
millisecond.

Any comparison that decides an order, an expiry or a deadline across nodes reads
`hlc()`. A stamp a person will read is what `current_time()` is for.

```
SET lease/{@id} hlc() + 30000          -- a deadline other nodes will compare
SET audit/{@id} current_time()         -- a stamp for a human to read
```

Two nodes' wall clocks disagree, and a script does not choose which node
answers it. A deadline written on one node and compared on another is safe only while one node answers
every call for that key, and it changes clock source silently on a leader change. The hybrid logical clock
is the one both nodes advance, so a reading taken after another reading is never below it, wherever each
was taken.

One script execution observes one reading. Two calls to `hlc()` in one script return the same value, and
`hlc_counter()` always describes the same instant `hlc()` does, so a script cannot pair the milliseconds of
one timestamp with the counter of another. Reading the clock also advances it: a timestamp a node hands out
but does not record could be minted again, and two events that share one timestamp cannot be ordered.

Both functions take no argument. An argument is a script error that names the line.

`current_time()` is unchanged and is not deprecated.

## `NOT FOUND`, `NOT SET`, `NOT DELETED` and `NOT EXTENDED`

These guards ask about an earlier statement, not about a value:

- `NOT FOUND` is true when the last **read** statement did not find what it read. The reads are `GET`,
  `EXISTS`, `GET BY BUCKET`, `SCAN BY PREFIX` and their ephemeral forms. A `GET` or an `EXISTS` of a
  present key is found; a `GET BY BUCKET` or a scan is found when it returns at least one key.
- `NOT SET` is true when the last **write** statement did not take effect. A `SET` whose `NX`, `XX` or
  `CMP`/`CMPREV` condition failed did not take effect, and neither did a `DELETE` or `EXTEND` of a key that
  does not exist. A `SET`, `DELETE` or `EXTEND` that changed its key did.
- `NOT DELETED` is true when the last `DELETE` (or `EDELETE`) deleted nothing because the key did not
  exist. Only a delete changes its answer.
- `NOT EXTENDED` is true when the last `EXTEND` (or `EEXTEND`) extended nothing because the key did not
  exist. Only an extend changes its answer.

`NOT SET` asks about the last write of any kind. `NOT DELETED` and `NOT EXTENDED` ask about the last write
of their own kind, so a write of another kind in between does not change their answer:

```
DELETE session
SET audit 'logout'
IF NOT DELETED THEN … END     -- true when session did not exist; the SET does not decide it
IF NOT SET THEN … END         -- false: the last write, the SET, took effect
```

`NOT DELETED` and `NOT EXTENDED` are each read as one word, so `deleted` and `extended` alone are still
ordinary names: `LET deleted = 1` and `SET extended 'x'` work. The one exception is a boolean variable
with one of these names: `NOT deleted` is the guard, so negate the variable with `!deleted` or
`NOT (deleted)`. (`found` and `set` are keywords on their own, so they cannot be names at all.)

```
GET config
LET retries = 3               -- a LET is not a read: NOT FOUND still answers for GET config
SET audit 'checked'           -- a write is not a read either
IF NOT FOUND THEN … END       -- true when config is missing

SET leader 'node-A' NX
GET leader                    -- a read is not a write: NOT SET still answers for the SET
IF NOT SET THEN THROW 'election failed' END
```

Only reads change what `NOT FOUND` answers and only writes change what `NOT SET` answers. Any other
statement — `LET`, an `IF`, an expression, a read for `NOT SET` or a write for `NOT FOUND` — between the
statement and the guard does not change the answer. A guard with no earlier statement of the kind it asks
about — a read for `NOT FOUND`, a write for `NOT SET`, a delete for `NOT DELETED`, an extend for
`NOT EXTENDED` — is a script error that names the line.

A script whose first statements are two or more `SET`s (or two or more `DELETE`s) over distinct keys runs
them as one batch. The batch answers exactly as the same statements run one at a time: `NOT SET` and
`NOT DELETED` after it answer for the batch's last statement, and a failed conditional `SET` inside it
writes nothing while
the batch's other writes still commit.

A failed condition is not an error. The script continues, and the transaction commits whatever the
script did write. A statement that the store refused is different: a conflict, a retryable refusal, an
invalid key, or a snapshot read below the kept history. It did not run, so it stops the script before the guard
runs. The transaction commits nothing and reports the refusal. `NOT FOUND` is therefore never true for a
key that could not be read, and `NOT SET` is never true for a write that could not be tried.

## `SWITCH` runs one branch, chosen by equality

`SWITCH` compares one value against a list of `CASE` values and runs the body of the first `CASE` that
matches. A `CASE` can list several values, separated by commas. The optional `ELSE` body runs when no
`CASE` matches; without it, a `SWITCH` with no match does nothing.

```
SWITCH status
  CASE 'open' THEN
    ESET @k 'accepting'
  CASE 'closed', 'expired' THEN
    THROW 'not accepting'
  ELSE
    RETURN null
END
```

- The subject is evaluated once, before any `CASE` value.
- `CASE` values are evaluated in source order, and evaluation stops at the first match. A value after the
  match is never evaluated, so `CASE 1, 1 / 0` matches a subject of `1` without a division error.
- A `CASE` matches exactly when `subject == value` would be true, by the rules in
  [Numeric equality is exact](#numeric-equality-is-exact). A numeric string matches the number it spells,
  `null` matches only `null`, and a pair that `==` cannot compare (`1` against `'abc'`) is the same script
  error `==` reports.
- Exactly one body runs. Control never falls through to the next `CASE`, and there is no `BREAK`.
- The subject and the values are expressions, not only literals: `CASE limit * 2 THEN` is valid.
- Every `CASE` needs at least one statement. A `SWITCH` needs at least one `CASE`, and `ELSE` comes last.

A pessimistic transaction takes its locks before the script runs, so it cannot know which `CASE` will
match. The keys named in every `CASE` body and in the `ELSE` body are locked, the same way both branches
of an `IF` are. `SWITCH` and `CASE` are reserved words, so neither can be a variable name or an unquoted
key name.

## Statements a transaction refuses

`SCAN BY PREFIX` and `ESCAN BY PREFIX` run outside a transaction only. Inside `BEGIN … END` they are a
script error that names the line.

A prefix scan fans out across every partition and carries no transaction identity, so within a
transaction it would read a snapshot blind to the transaction's own uncommitted writes, and it would take
no prefix lock to make the read repeatable. The refusal prevents a result that silently violates both
properties.

`GET BY BUCKET` is the prefix read that does work inside a transaction. It carries the transaction id, so
it sees the transaction's own writes and records what it read.

## User-defined functions

A deployment can extend the language with its own C# functions. A registered function is called
exactly like a built-in:

```
LET total = acme_price_with_tax(@amount, 'ES')
SET users/{@id}/checksum acme_crc32(@payload)
```

Three rules apply to every call site.

1. **Built-in names are reserved.** A registration under `abs`, `concat`, `to_int` or any other
   built-in name — including every alias, such as `to_integer` and `to_long` for the same function —
   is refused when the node starts. A script's built-ins therefore mean one fixed thing on every
   node, whatever a deployment registers.
2. **An unknown function is a deterministic `Errored`.** It is never `MustRetry` and never `Aborted`,
   so a client does not retry it. The message names the node and the fingerprint of its registered
   set, because the usual cause is one node of a cluster that loaded a different extension build.
3. **A function cannot appear in key position.** `SET acme_key() 'v'` is a syntax error. A key is an
   identifier, a quoted string or a placeholder, which is what lets a transaction plan its locks
   before it runs any expression.

A function that fails — it throws, it receives the wrong number of arguments, or it returns a double
that is not finite — rolls its transaction back and returns `Errored` with the function named. Nothing is written and no lock is
held afterwards.

See the user-defined functions guide for how to write and install one.
