package logstoretest

// MaxQueryLen is the store's -search.maxQueryLen in bytes: the deployed logstore service passes
// it (deploy/docker-compose/docker-compose.yml) and Start runs the test store with it. This is the
// only pin; TestComposeStackContract/archive_services reads it as text. A search names every
// container it reads in one query (logstore.scopeSetExpr). The store's 16 KiB default refused a
// search over about 240 containers (owner hotfix 2026-11-29, D-343).
// logstore's TestSearchQueriesFitTheStoresQueryLimit checks that the longest query a search can
// build fits under this limit.
//
// This file has no build tag, so logstore's unit tests can read the limit too.
const MaxQueryLen = 131072 // 128 KiB
