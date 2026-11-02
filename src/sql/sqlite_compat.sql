-- SQLite's scalar functions, on Postgres (docs/plan/postgres.md §5).
--
-- works-core's SQL calls date(), datetime(), julianday(), strftime() and
-- friends with SQLite's semantics: text timestamps in UTC, modifiers such as
-- '+7 days' or 'start of month', NULL for input it cannot read. These
-- reproduce them, so the SQL runs unchanged; the translator only qualifies the
-- calls (proxydb_fn.date(…)), because Postgres reads date('…') with a single
-- literal as a cast to its own date type. Every function is in proxydb_fn,
-- which is on every tenant's search_path. Re-created on every proxydb start.

-- The timestamp a SQLite time value and its modifiers name, or NULL.
CREATE OR REPLACE FUNCTION proxydb_fn.sqlite_ts(v text, mods text[]) RETURNS timestamp
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
  ts timestamp;
  m text;
  parts text[];
  unixepoch boolean := coalesce('unixepoch' = ANY (SELECT lower(trim(x)) FROM unnest(mods) x), false);
BEGIN
  IF v IS NULL THEN RETURN NULL; END IF;
  IF lower(trim(v)) = 'now' THEN
    ts := now() AT TIME ZONE 'UTC';
  ELSIF trim(v) ~ '^[-+]?[0-9]+(\.[0-9]+)?$' THEN
    -- A bare number is a julian day number, or seconds with 'unixepoch'.
    IF unixepoch THEN
      ts := to_timestamp(trim(v)::numeric) AT TIME ZONE 'UTC';
    ELSE
      ts := to_timestamp((trim(v)::numeric - 2440587.5) * 86400) AT TIME ZONE 'UTC';
    END IF;
  ELSE
    BEGIN
      ts := trim(v)::timestamp;
    EXCEPTION WHEN others THEN
      RETURN NULL;
    END;
  END IF;
  FOREACH m IN ARRAY coalesce(mods, '{}') LOOP
    m := lower(trim(m));
    IF m IS NULL THEN RETURN NULL;
    ELSIF m IN ('unixepoch', 'utc', 'localtime', 'auto', 'subsec', 'subsecond') THEN
      NULL; -- everything here is UTC already
    ELSIF m = 'start of day' THEN ts := date_trunc('day', ts);
    ELSIF m = 'start of month' THEN ts := date_trunc('month', ts);
    ELSIF m = 'start of year' THEN ts := date_trunc('year', ts);
    ELSIF m ~ '^weekday [0-6]$' THEN
      ts := ts + (((substr(m, 9)::int - extract(dow FROM ts)::int) + 7) % 7) * interval '1 day';
    ELSE
      parts := regexp_match(m, '^([-+]?[0-9]+(\.[0-9]+)?)\s*(second|minute|hour|day|month|year)s?$');
      IF parts IS NULL THEN RETURN NULL; END IF;
      ts := ts + (parts[1] || ' ' || parts[3])::interval;
    END IF;
  END LOOP;
  RETURN ts;
END $$;

CREATE OR REPLACE FUNCTION proxydb_fn.date(v text, VARIADIC mods text[] DEFAULT '{}') RETURNS text
LANGUAGE sql IMMUTABLE AS $$ SELECT to_char(proxydb_fn.sqlite_ts(v, mods), 'YYYY-MM-DD') $$;
CREATE OR REPLACE FUNCTION proxydb_fn.date(v numeric, VARIADIC mods text[] DEFAULT '{}') RETURNS text
LANGUAGE sql IMMUTABLE AS $$ SELECT proxydb_fn.date(v::text, VARIADIC mods) $$;

CREATE OR REPLACE FUNCTION proxydb_fn.datetime(v text, VARIADIC mods text[] DEFAULT '{}') RETURNS text
LANGUAGE sql IMMUTABLE AS $$ SELECT to_char(proxydb_fn.sqlite_ts(v, mods), 'YYYY-MM-DD HH24:MI:SS') $$;
CREATE OR REPLACE FUNCTION proxydb_fn.datetime(v numeric, VARIADIC mods text[] DEFAULT '{}') RETURNS text
LANGUAGE sql IMMUTABLE AS $$ SELECT proxydb_fn.datetime(v::text, VARIADIC mods) $$;

CREATE OR REPLACE FUNCTION proxydb_fn.time(v text, VARIADIC mods text[] DEFAULT '{}') RETURNS text
LANGUAGE sql IMMUTABLE AS $$ SELECT to_char(proxydb_fn.sqlite_ts(v, mods), 'HH24:MI:SS') $$;

-- A real, like SQLite's: day numbers and their fractions.
CREATE OR REPLACE FUNCTION proxydb_fn.julianday(v text, VARIADIC mods text[] DEFAULT '{}') RETURNS double precision
LANGUAGE sql IMMUTABLE AS $$ SELECT extract(epoch FROM proxydb_fn.sqlite_ts(v, mods))::double precision / 86400 + 2440587.5 $$;
CREATE OR REPLACE FUNCTION proxydb_fn.julianday(v numeric, VARIADIC mods text[] DEFAULT '{}') RETURNS double precision
LANGUAGE sql IMMUTABLE AS $$ SELECT proxydb_fn.julianday(v::text, VARIADIC mods) $$;

CREATE OR REPLACE FUNCTION proxydb_fn.unixepoch(v text, VARIADIC mods text[] DEFAULT '{}') RETURNS bigint
LANGUAGE sql IMMUTABLE AS $$ SELECT floor(extract(epoch FROM proxydb_fn.sqlite_ts(v, mods)))::bigint $$;

-- The format directives SQLite documents; anything else passes through.
CREATE OR REPLACE FUNCTION proxydb_fn.strftime(fmt text, v text, VARIADIC mods text[] DEFAULT '{}') RETURNS text
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
  ts timestamp := proxydb_fn.sqlite_ts(v, mods);
  out text := '';
  i int := 1;
  c text;
BEGIN
  IF ts IS NULL OR fmt IS NULL THEN RETURN NULL; END IF;
  WHILE i <= length(fmt) LOOP
    c := substr(fmt, i, 1);
    IF c = '%' AND i < length(fmt) THEN
      i := i + 1;
      c := substr(fmt, i, 1);
      out := out || CASE c
        WHEN 'Y' THEN to_char(ts, 'YYYY')
        WHEN 'm' THEN to_char(ts, 'MM')
        WHEN 'd' THEN to_char(ts, 'DD')
        WHEN 'H' THEN to_char(ts, 'HH24')
        WHEN 'M' THEN to_char(ts, 'MI')
        WHEN 'S' THEN to_char(ts, 'SS')
        WHEN 'f' THEN to_char(ts, 'SS.MS')
        WHEN 's' THEN floor(extract(epoch FROM ts))::bigint::text
        WHEN 'w' THEN extract(dow FROM ts)::int::text
        WHEN 'u' THEN extract(isodow FROM ts)::int::text
        WHEN 'j' THEN to_char(ts, 'DDD')
        WHEN 'W' THEN lpad(((extract(doy FROM ts)::int + 6 - ((extract(dow FROM ts)::int + 6) % 7)) / 7)::text, 2, '0')
        WHEN 'J' THEN (extract(epoch FROM ts)::double precision / 86400 + 2440587.5)::text
        WHEN 'F' THEN to_char(ts, 'YYYY-MM-DD')
        WHEN 'T' THEN to_char(ts, 'HH24:MI:SS')
        WHEN '%' THEN '%'
        ELSE '%' || c
      END;
    ELSE
      out := out || c;
    END IF;
    i := i + 1;
  END LOOP;
  RETURN out;
END $$;
CREATE OR REPLACE FUNCTION proxydb_fn.strftime(fmt text, v numeric, VARIADIC mods text[] DEFAULT '{}') RETURNS text
LANGUAGE sql IMMUTABLE AS $$ SELECT proxydb_fn.strftime(fmt, v::text, VARIADIC mods) $$;

-- CAST(x AS INTEGER): SQLite truncates toward zero, and reads the leading
-- integer of a text ('3.9' -> 3, 'x' -> 0); Postgres rounds and refuses.
CREATE OR REPLACE FUNCTION proxydb_fn.sqlite_int(v bigint) RETURNS bigint
LANGUAGE sql IMMUTABLE STRICT AS $$ SELECT v $$;
CREATE OR REPLACE FUNCTION proxydb_fn.sqlite_int(v numeric) RETURNS bigint
LANGUAGE sql IMMUTABLE STRICT AS $$ SELECT trunc(v)::bigint $$;
CREATE OR REPLACE FUNCTION proxydb_fn.sqlite_int(v double precision) RETURNS bigint
LANGUAGE sql IMMUTABLE STRICT AS $$ SELECT trunc(v)::bigint $$;
CREATE OR REPLACE FUNCTION proxydb_fn.sqlite_int(v text) RETURNS bigint
LANGUAGE sql IMMUTABLE STRICT AS $$ SELECT coalesce((substring(v FROM '^\s*([-+]?[0-9]+)'))::bigint, 0) $$;

CREATE OR REPLACE FUNCTION proxydb_fn.ifnull(a anycompatible, b anycompatible) RETURNS anycompatible
LANGUAGE sql IMMUTABLE AS $$ SELECT coalesce(a, b) $$;
CREATE OR REPLACE FUNCTION proxydb_fn.instr(haystack text, needle text) RETURNS bigint
LANGUAGE sql IMMUTABLE STRICT AS $$ SELECT strpos(haystack, needle)::bigint $$;
-- Scalar max/min: NULL if any argument is NULL, as in SQLite (greatest and
-- least skip NULLs). The one-argument aggregates are untouched.
CREATE OR REPLACE FUNCTION proxydb_fn.max(a anycompatible, b anycompatible) RETURNS anycompatible
LANGUAGE sql IMMUTABLE AS $$ SELECT CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE greatest(a, b) END $$;
CREATE OR REPLACE FUNCTION proxydb_fn.min(a anycompatible, b anycompatible) RETURNS anycompatible
LANGUAGE sql IMMUTABLE AS $$ SELECT CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE least(a, b) END $$;
CREATE OR REPLACE FUNCTION proxydb_fn.max(a anycompatible, b anycompatible, c anycompatible) RETURNS anycompatible
LANGUAGE sql IMMUTABLE AS $$ SELECT proxydb_fn.max(proxydb_fn.max(a, b), c) $$;
CREATE OR REPLACE FUNCTION proxydb_fn.min(a anycompatible, b anycompatible, c anycompatible) RETURNS anycompatible
LANGUAGE sql IMMUTABLE AS $$ SELECT proxydb_fn.min(proxydb_fn.min(a, b), c) $$;

-- printf, for the directives works-core uses: %d with width and zero-padding,
-- %s, %%. Numeric and text arguments; anything else passes through.
CREATE OR REPLACE FUNCTION proxydb_fn.printf(fmt text, VARIADIC args text[]) RETURNS text
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
  out text := '';
  i int := 1;
  n int := 1;
  m text[];
  v text;
BEGIN
  IF fmt IS NULL THEN RETURN NULL; END IF;
  WHILE i <= length(fmt) LOOP
    IF substr(fmt, i, 2) = '%%' THEN
      out := out || '%';
      i := i + 2;
    ELSIF substr(fmt, i, 1) = '%' THEN
      m := regexp_match(substr(fmt, i), '^%(0?)([0-9]*)([ds])');
      IF m IS NULL THEN
        out := out || '%';
        i := i + 1;
        CONTINUE;
      END IF;
      v := coalesce(args[n], '');
      n := n + 1;
      IF m[3] = 'd' THEN
        v := proxydb_fn.sqlite_int(v)::text;
      END IF;
      IF m[2] <> '' AND length(v) < m[2]::int THEN
        IF m[1] = '0' AND m[3] = 'd' AND left(v, 1) = '-' THEN
          v := '-' || lpad(substr(v, 2), m[2]::int - 1, '0');
        ELSE
          v := lpad(v, m[2]::int, CASE WHEN m[1] = '0' AND m[3] = 'd' THEN '0' ELSE ' ' END);
        END IF;
      END IF;
      out := out || v;
      i := i + length(m[1]) + length(m[2]) + 2;
    ELSE
      out := out || substr(fmt, i, 1);
      i := i + 1;
    END IF;
  END LOOP;
  RETURN out;
END $$;
CREATE OR REPLACE FUNCTION proxydb_fn.printf(fmt text, VARIADIC args numeric[]) RETURNS text
LANGUAGE sql IMMUTABLE AS $$ SELECT proxydb_fn.printf(fmt, VARIADIC args::text[]) $$;
