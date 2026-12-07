---
title: URI functions
---

<details>
<summary>Changelog (last updated v2.2.2)</summary>

v2.2.2: a URI is stored, returned and compared in its normal form

: A URI is normalised whenever it becomes a value, and two URIs are equal exactly when their normal forms are — see [Normal form](#normal-form).

  The normal form is RFC 3986's syntax-based normalisation (§6.2.2), then RFC 3987's conversion to an IRI (§3.2), which decodes a percent-encoded non-ASCII character; Unicode normalisation (NFC) isn't applied.
  Previously a URI was stored and returned as it was written.
  Now `URI 'HTTP://Example.com/a/../b'` is returned as `http://example.com/b`, `URI 'http://h/%7Ea'` as `http://h/~a`, and `URI 'http://h/caf%C3%A9'` as `http://h/café`.
  Equality everywhere — `=`, joins and `GROUP BY` — compares the stored normal form, so all three agree on which URIs are equal.

  URIs written before the upgrade keep their spelling, and no longer match a differently-spelled equal URI — a literal included, as literals are now normalised.
  To find them, compare each URI's text with its normal form:

  ```sql
  SELECT _id, u FROM docs
  WHERE CAST(u AS VARCHAR) <> CAST(CAST(CAST(u AS VARCHAR) AS URI) AS VARCHAR)
  ```

  To re-write them in their normal form:

  ```sql
  UPDATE docs SET u = CAST(CAST(u AS VARCHAR) AS URI)
  WHERE CAST(u AS VARCHAR) <> CAST(CAST(CAST(u AS VARCHAR) AS URI) AS VARCHAR)
  ```

v2.2.2: pgwire reports a URI column as the type `uri`

: A URI column has its own Postgres type, `uri`, sent as the URI's text — see [Over the Postgres wire protocol](#over-the-postgres-wire-protocol).

  Previously a URI column had no type of its own: it went out in the session's fallback output format, as `json` (or `transit`, where the client had chosen it), and `information_schema.columns` reported it as `json`.

  A client that decoded the column as JSON or transit reads it as text instead and parses it as a URI.
  The XTDB JDBC driver's `getObject` does this itself, returning a `java.net.URI`.

</details>

XTDB has support for first-class URIs, with the following functions:

## Constructors

`URI 'https://…​'`
: URI constructor

`CAST('…​' AS URI)`, `'…​'::URI`
: cast a string to a URI

## Normal form

A URI is normalised whenever it becomes a value — a `URI '…'` literal, a `#xt/uri` literal wherever it is read (in XTQL, Clojure or EDN), a cast from a string, a query parameter, a document value, or an Arrow `uri` value over ADBC/Flight SQL or `COPY … FROM STDIN` — and is returned in its normal form rather than as it was written.

The normal form is [RFC 3986 §6.2.2](https://www.rfc-editor.org/rfc/rfc3986#section-6.2.2)'s syntax-based normalisation, then [RFC 3987 §3.2](https://www.rfc-editor.org/rfc/rfc3987#section-3.2)'s conversion from a URI to an IRI:

- A percent-escape of an unreserved character — a letter, a digit, `-`, `.`, `_` or `~` — is decoded, in every part of the URI: `%7E` becomes `~`.
- A run of percent-escapes that is valid UTF-8 for a non-ASCII character is decoded to that character, in every part of the URI: `caf%C3%A9` becomes `café`.
  It stays encoded where RFC 3987 doesn't allow the character in an IRI — a private-use character outside the query, a bidirectional formatting mark such as U+200F, a non-character such as U+FFFE — and where it is a control or space character, such as U+0085 or U+3000.
  Invalid UTF-8 stays encoded, overlong and truncated sequences included.
- Every other escape stays encoded, with its hex digits upper-cased: `%2f` becomes `%2F`.
- The scheme and the host are lower-cased; the user info, path, query and fragment keep their case.
- Dot segments are removed from a path that starts with `/`, as RFC 3986 §5.2.4 removes them, after the escapes are decoded: `/a/./b/../c` becomes `/a/c`, and `/a/%2E%2E/c` becomes `/c`.
  A `..` above the root is dropped — `/../a` becomes `/a` — and empty segments are kept: `/a//b` stays as it is.
  A relative path keeps its dot segments, as they mean something until it is resolved against a base: `a/../b` stays as it is.

Nothing that depends on the scheme is normalised (§6.2.3): `:080` and an empty `:` port stay as written, `http://h` doesn't gain a `/`, and `file:/a` and `file:///a` are different URIs.
Non-ASCII characters are kept as written rather than percent-encoded.
Unicode normalisation isn't applied: a precomposed `é` and an `e` followed by a combining accent are different URIs.

Two URIs are equal exactly when their normal forms are the same, whether compared by `=`, grouped or joined.
`URI 'HTTP://Example.com/a/../b'` is returned as `http://example.com/b`, and is equal to `URI 'http://example.com/b'`.

## Over the Postgres wire protocol

A URI column has the type `uri`, sent as the URI's text.
`information_schema.columns` reports it with `data_type` `USER-DEFINED` and `udt_name` `uri`.
The XTDB JDBC driver reads a `uri` value as a `java.net.URI`.

## Extraction functions

The following functions extract components from a URI:

`URI_SCHEME(URI 'https://xtdb.com')`
: returns the scheme of the URI (e.g. `https`)

`URI_USER_INFO(URI 'https://user:pass@xtdb.com')`
: returns the user info of the URI (e.g. `user:pass`)

`URI_HOST(URI 'https://xtdb.com')`
: returns the host of the URI (e.g. `xtdb.com`)

`URI_PORT(URI 'https://xtdb.com:8080')`
: returns the port of the URI (e.g. `8080`)

`URI_PATH(URI 'https://xtdb.com:8080/path/to/resource')`
: returns the path of the URI (e.g. `/path/to/resource`), or an empty
    string if the path is not specified in the URI.

`URI_QUERY(URI 'https://xtdb.com:8080/path/to/resource?query=string')`
: returns the query of the URI (e.g. `query=string`)

`URI_FRAGMENT(URI 'https://xtdb.com:8080/path/to/resource#fragment')`
: returns the fragment of the URI (e.g. `fragment`)

All functions (unless otherwise specified) return `NULL` if the component is not specified in the URI.
