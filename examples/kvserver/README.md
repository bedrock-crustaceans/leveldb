# kvserver

A minimal HTTP key/value server on `leveldb-tokio`, listening on port 8080.

- `GET /kvs/get/<key>` returns the value, or 404.
- `PUT /kvs/put/<key>` stores the request body.
