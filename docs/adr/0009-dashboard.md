# 0009. The dashboard is an ordinary client behind a login

## Problem

Operators look at runs and control them in a browser. Three questions are open: how the dashboard gets its data, how pages stay up to
date, and how a login works without a user database. The API key must never reach the browser.

## Options

- Data: read the tables directly, add calls that only the dashboard uses, or use the public client of the SDK.
- Updates: a stream (server-sent events), or asking again.
- Login: sessions in a table, a signed cookie, or an external identity provider.

## Decision

**The dashboard uses the public client.** All gRPC calls are made by its server. It has no access to PostgreSQL, so it cannot break a
guarantee, and everything it can do is also possible from code.

**Pages ask again every two seconds.** The page of a run only asks for the events after the last one that it has. Hidden pages pause, and
pages of closed runs stop. If Estafet does not answer, the old data stays and a message says how old it is.

**A session is a cookie with its end and a signature** (HMAC-SHA-256). The key comes from the password and the API key. There is one
password for everybody. `proxy.ts` turns away requests without a session, and every page, route and action checks it again.

## Consequences

- What is on the screen can be two seconds old. In return, there is no connection to keep alive or to restore, and restarts of the servers
  need no special case.
- Payloads longer than 10,000 characters are cut before they are sent to the browser.
- There are no roles, and the history does not tell which person sent a signal. A team needs an identity provider in front of it.
- Logging out removes the cookie. A stolen cookie works until it ends, 12 hours after the login. A new password ends all sessions at once.
- A wrong password costs half a second, but nobody is locked out. Do not open the dashboard to the internet without a rate limit.
