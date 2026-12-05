---
title: URI functions
---

<details>
<summary>Changelog (last updated v2.2.2)</summary>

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
