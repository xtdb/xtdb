---
title: URI functions
---

XTDB has support for first-class URIs, with the following functions:

## Constructors

`URI 'https://…​'`
: URI constructor

`CAST('…​' AS URI)`, `'…​'::URI`
: cast a string to a URI

## Normal form

A URI is normalised whenever it becomes a value — a `URI '…'` or XTQL `#xt/uri` literal, a cast from a string, a query parameter, a document value, or an Arrow `uri` value over ADBC/Flight SQL or `COPY … FROM STDIN` — and is returned in its normal form rather than as it was written.

- Dot segments are removed from an absolute path, as [RFC 3986 §5.2.4](https://www.rfc-editor.org/rfc/rfc3986#section-5.2.4) removes them: `/a/./b/../c` becomes `/a/c`.
  A `..` above the root is dropped — `/a/../../b` becomes `/b` — and empty segments are kept, so `/a//b` stays as it is.
  A relative path keeps its dot segments: `../a` and `a/../b` are returned as written.
- The scheme and the host are lower-cased; the user info, path, query and fragment keep their case.
- The hex digits of percent-escapes are upper-cased: `%2f` becomes `%2F`.
- A port is written as its number, and an empty port is dropped: `:080` becomes `:80`, and `:` disappears.
- A URI with a scheme and an absolute path but no authority is written with an empty authority: `file:/a` becomes `file:///a`.
- An opaque URI (e.g. `mailto:A@B.com`) only has its scheme lower-cased and its percent-escapes upper-cased.
- Non-ASCII characters are kept as written rather than percent-encoded.
  An authority that isn't a server name — one containing a non-ASCII character or an underscore, say — is kept as written, case included.

Two URIs that differ only in these ways are the same value — equal, and in the same group or join bucket — so `URI 'HTTP://Example.com/a/../b'` is returned as `http://example.com/b`, and is equal to `URI 'http://example.com/b'`.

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
