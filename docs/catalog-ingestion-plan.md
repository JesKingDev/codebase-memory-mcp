# Catalog Ingestion + Declared-Dependency Cross-Repo Edges — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Teach codebase-memory-mcp to read each repo's Backstage `catalog-info.yaml` and, on `cross-repo-intelligence`, join declared dependencies across repos into `CROSS_*` edges — so an estate's async/eventing topology appears in the graph even when its brokers are config-injected ARNs the code extractor can't see.

**Architecture:** A new predump pass (`predump_catalog`) parses the repo-root `catalog-info.yaml` during `index_repository` and writes `CatalogComponent` / `API` / `Resource` nodes and `DECLARES_PROVIDES` / `DECLARES_CONSUMES` / `DEPENDS_ON` edges into the project store. A new canonicalizer (`cbm_resource_canon_name`) normalizes ref names. Two new matcher phases in `pass_cross_repo.c` join canonical refs across stores into `CROSS_ASYNC_CALLS` (event contracts) and `CROSS_CHANNEL` / `CROSS_DATASTORE` (shared resources), each stamped `source:"catalog"`.

**Tech Stack:** C (C11), the existing `src/foundation/yaml.c` parser, the `cbm_store_*` node/edge API, SQLite, the `greatest`-style test harness in `tests/`.

## Global Constraints

- **Canonicalizer parity:** `cbm_resource_canon_name` MUST implement the exact rules in the standards-monorepo plan `docs/rearch/catalog-domain-guardrails-plan.md` → Task 2 (`derive_canon`). The pre-commit gate and this graph pass must agree on resource identity, or a topic joins in one place and not the other. That doc is the single written spec of the rules.
- **Provenance:** every node and edge this pass writes carries `"source":"catalog"` in its `properties_json`, distinct from `"code"`, so the declared-vs-implemented diff is a `WHERE source=…` query.
- **YAML parser limits (hard):** `cbm_yaml_parse` is NOT multi-document and does NOT parse block scalars or flow style (`src/foundation/yaml.h:10`). `catalog-info.yaml` is multi-document (`---`) and its `tkww.com/data-reads|writes` annotations are block scalars. v1 splits on `^---$` and parses each doc; `data-reads`/`data-writes` (→ `READS`/`WRITES` edges) are DEFERRED to a follow-up that extends the parser. Do not claim READS/WRITES coverage in v1.
- **Reconciliation key:** map a catalog `Component` to its project via the `github.com/project-slug` annotation, not the entity `name` (they differ).
- **Existing behavior is untouched:** the code-fact matchers (`match_http_routes`, `match_channels`, …) keep running; the new phases are additive.

---

## Visual TL;DR

```mermaid
flowchart LR
  subgraph index[index_repository — per repo]
    CY[catalog-info.yaml] --> PC[predump_catalog]
    PC --> N[CatalogComponent / API / Resource nodes<br/>+ DECLARES_* / DEPENDS_ON edges<br/>source: catalog]
  end
  subgraph xrepo[cross-repo-intelligence]
    N --> MA[match_declared_apis]
    N --> MR[match_declared_resources]
    MA --> CE1[CROSS_ASYNC_CALLS]
    MR --> CE2[CROSS_CHANNEL / CROSS_DATASTORE]
  end
  CAN[cbm_resource_canon_name] --- MA
  CAN --- MR
```

---

## File Structure

| File | Responsibility |
|---|---|
| `src/pipeline/canon_resource.c` / `.h` | `cbm_resource_canon_name` — the parity canonicalizer |
| `src/pipeline/pass_catalog.c` / `.h` | Parse `catalog-info.yaml`; emit catalog nodes + declared edges |
| `src/pipeline/pipeline.c:824-849` | Register `predump_catalog` in the predump table |
| `src/pipeline/pass_cross_repo.c` | Add `match_declared_apis`, `match_declared_resources`; wire into the entry point |
| `src/pipeline/pass_cross_repo.h` | New `cbm_cross_repo_result_t` counter fields |
| `src/mcp/mcp.c` | `append_cross_repo_summary` — include the new edge counts |
| `tests/test_canon_resource.c`, `tests/test_catalog.c`, `tests/test_cross_repo.c` | Coverage |

---

### Task 1: The canonicalizer (`cbm_resource_canon_name`)

**Files:**
- Create: `src/pipeline/canon_resource.c`, `src/pipeline/canon_resource.h`
- Test: `tests/test_canon_resource.c`

**Interfaces:**
- Produces: `bool cbm_resource_canon_name(const char *ns, const char *name, char *out, size_t out_sz);` — writes `"<transport>/<canonical-name>"`; returns false on truncation/NULL.

- [ ] **Step 1: Write the failing test** (cases copied from the guardrail plan's parity table)

```c
/* tests/test_canon_resource.c */
#include "pipeline/canon_resource.h"
#include "greatest.h"

static const char *canon(const char *ns, const char *name) {
    static char buf[128];
    ASSERT(cbm_resource_canon_name(ns, name, buf, sizeof(buf)));
    return buf;
}
TEST canon_rules(void) {
    ASSERT_STR_EQ("sns/data-sync",     canon("registry-sns", "data-sync"));
    ASSERT_STR_EQ("sns/data-sync",     canon("registry-sns", "data-sync-topic"));
    ASSERT_STR_EQ("sns/data-sync",     canon("registry-sns", "datasync-topic"));
    ASSERT_STR_EQ("sns/product-sync",  canon("registry-sns", "production-topic-product-sync"));
    ASSERT_STR_EQ("sqs/data-sync",     canon("registry-sqs", "prod-data-sync"));
    ASSERT_STR_EQ("sqs/data-sync-dlq", canon("registry-sqs", "prod-data-sync-dlq")); /* DLQ preserved */
    ASSERT_STR_EQ("event/registry-couple-v1-member",
                  canon("rabbitmq-registry", "registry.couple.v1.member"));  /* dotted → dashed */
    PASS();
}
SUITE(canon_resource) { RUN_TEST(canon_rules); }
```

- [ ] **Step 2: Run to verify it fails** — Run: `make test-canon_resource` — Expected: link error, `cbm_resource_canon_name` undefined.

- [ ] **Step 3: Implement `canon_resource.c`**

```c
/* src/pipeline/canon_resource.c */
#include "pipeline/canon_resource.h"
#include <stdio.h>
#include <string.h>
#include <ctype.h>

static const char *ns_transport(const char *ns) {
    if (!strcmp(ns, "registry-sns")) return "sns";
    if (!strcmp(ns, "registry-sqs")) return "sqs";
    if (!strcmp(ns, "registry-rabbitmq") || !strcmp(ns, "registry-databus")) return "rabbitmq";
    if (!strcmp(ns, "registry-events") || !strcmp(ns, "rabbitmq-registry")) return "event";
    if (!strncmp(ns, "sns-", 4)) return "sns";     /* account-scoped ARN namespace */
    return ns;                                     /* datastore namespaces pass through */
}
bool cbm_resource_canon_name(const char *ns, const char *name, char *out, size_t out_sz) {
    if (!ns || !name || !out) return false;
    char n[256];
    size_t j = 0;
    for (size_t i = 0; name[i] && j + 1 < sizeof(n); i++) n[j++] = (char)tolower((unsigned char)name[i]);
    n[j] = '\0';
    static const char *stage[] = {"production-topic-", "production-", "prod-"};
    for (size_t s = 0; s < 3; s++) {
        size_t pl = strlen(stage[s]);
        if (!strncmp(n, stage[s], pl)) { memmove(n, n + pl, strlen(n + pl) + 1); break; }
    }
    size_t len = strlen(n);
    bool dlq = len >= 4 && !strcmp(n + len - 4, "-dlq");
    if (dlq) { n[len - 4] = '\0'; len -= 4; }
    static const char *suf[] = {"-topic", "-sns"};
    for (size_t s = 0; s < 2; s++) {
        size_t sl = strlen(suf[s]);
        if (len >= sl && !strcmp(n + len - sl, suf[s])) { n[len - sl] = '\0'; len -= sl; break; }
    }
    for (size_t i = 0; i < len; i++) if (n[i] == '.' || n[i] == '_') n[i] = '-';   /* normalize seps */
    /* collapse repeated dashes in place */
    char c[256]; size_t k = 0;
    for (size_t i = 0; i < len; i++) {
        if (n[i] == '-' && k > 0 && c[k - 1] == '-') continue;
        c[k++] = n[i];
    }
    c[k] = '\0';
    int wrote = snprintf(out, out_sz, "%s/%s%s", ns_transport(ns), c, dlq ? "-dlq" : "");
    return wrote > 0 && (size_t)wrote < out_sz;
}
```

- [ ] **Step 4: Run to verify it passes** — Run: `make test-canon_resource` — Expected: PASS.
- [ ] **Step 5: Commit** — `git commit -am "feat(pipeline): cbm_resource_canon_name (catalog/MCP parity canonicalizer)"`

---

### Task 2: Catalog extraction pass (`predump_catalog`)

**Files:**
- Create: `src/pipeline/pass_catalog.c`, `src/pipeline/pass_catalog.h`
- Modify: `src/pipeline/pipeline.c:829-834` (register the pass), `src/pipeline/pipeline.c` predump wrapper block near `:809`
- Test: `tests/test_catalog.c`

**Interfaces:**
- Consumes: `cbm_yaml_parse`/`cbm_yaml_get_str`/`cbm_yaml_get_str_list` (`foundation/yaml.h`); `cbm_store_upsert_node`/`cbm_store_insert_edge` (`store/store.h`); `cbm_resource_canon_name` (Task 1).
- Produces: `void cbm_pass_catalog(cbm_pipeline_ctx_t *ctx);` — reads `<repo_root>/catalog-info.yaml`, writes catalog nodes/edges into the project store. No-op (not an error) when the file is absent.
- Node contract: `Resource` node `qualified_name = "__resource__" + canon`; `API` node `qualified_name = "__api__" + canon`; `CatalogComponent` `qualified_name = "__component__" + project-slug`. Edge `type ∈ {DECLARES_PROVIDES, DECLARES_CONSUMES, DEPENDS_ON}`, `properties_json = {"source":"catalog","declared_ref":…,"canonical_ref":…}`.

- [ ] **Step 1: Write the failing test** (a two-doc catalog fixture → expect nodes + edges)

```c
/* tests/test_catalog.c — write a fixture catalog, run the pass, assert graph */
TEST catalog_emits_declared_edges(void) {
    /* fixture: a Component that dependsOn one sns resource + providesApis one event */
    const char *yaml =
        "kind: Component\n"
        "metadata:\n"
        "  annotations:\n"
        "    github.com/project-slug: tkww/lambda-reg-data-sync\n"
        "spec:\n"
        "  type: service\n"
        "  dependsOn:\n"
        "    - resource:registry-sns/data-sync-topic\n"
        "  providesApis:\n"
        "    - api:registry-events/data-sync\n";
    catalog_fixture_t fx; ASSERT(catalog_fixture_begin(&fx, yaml));
    ASSERT(cbm_pass_catalog_run_path(fx.project, fx.catalog_path) == 0);
    /* one Resource node canonicalized to sns/data-sync */
    ASSERT_EQ(1, catalog_count_nodes(&fx, "Resource", "__resource__sns/data-sync"));
    /* one DEPENDS_ON edge with source:catalog */
    ASSERT_EQ(1, catalog_count_edges(&fx, "DEPENDS_ON"));
    ASSERT_EQ(1, catalog_count_edges(&fx, "DECLARES_PROVIDES"));
    catalog_fixture_end(&fx);
    PASS();
}
```

- [ ] **Step 2: Run to verify it fails** — `make test-catalog` — Expected: undefined `cbm_pass_catalog_run_path`.

- [ ] **Step 3: Implement `pass_catalog.c`** — core logic (multi-doc split → per-doc parse → emit). Full code:

```c
/* src/pipeline/pass_catalog.c (core; helpers elided to their own statics) */
#include "pipeline/pass_catalog.h"
#include "pipeline/canon_resource.h"
#include "foundation/yaml.h"
#include "store/store.h"
#include <stdio.h>
#include <string.h>
#include <stdlib.h>

/* Split a multi-document YAML buffer on lines equal to "---"; call fn per doc. */
static int for_each_document(char *buf, int (*fn)(const char *doc, void *ctx), void *ctx) {
    char *start = buf, *p = buf; int rc = 0;
    for (;;) {
        char *nl = strchr(p, '\n');
        int is_sep = (!strncmp(p, "---", 3) && (p[3] == '\n' || p[3] == '\0'));
        if (is_sep || !nl) {
            char saved = 0; char *end = is_sep ? p : (nl ? nl + 1 : p + strlen(p));
            saved = *end; *end = '\0';
            if (end > start) rc = fn(start, ctx);
            *end = saved;
            if (rc || !nl) break;
            start = p = (is_sep ? (nl ? nl + 1 : end) : nl + 1);
        } else {
            p = nl + 1;
        }
    }
    return rc;
}

/* Resolve or create the canonical Resource/API node; return its id (0 on fail). */
static int64_t upsert_ref_node(cbm_store_t *s, const char *project, const char *label,
                               const char *qn, const char *name) {
    cbm_node_t n = {.project = project, .label = label, .name = name,
                    .qualified_name = qn, .file_path = "catalog-info.yaml",
                    .properties_json = "{\"source\":\"catalog\"}"};
    return cbm_store_upsert_node(s, &n);
}

/* Emit one declared edge (component_id → ref node) of the given type. */
static int emit_declared(cbm_store_t *s, const char *project, int64_t comp_id,
                         const char *edge_type, const char *ref) {
    /* ref = "resource:ns/name" | "api:ns/name" | "component:..." */
    const char *body = strchr(ref, ':'); if (!body) return 0; body++;
    const char *slash = strchr(body, '/');
    if (!slash) return 0;
    char ns[64]; size_t nl = (size_t)(slash - body);
    if (nl >= sizeof(ns)) return 0;
    memcpy(ns, body, nl); ns[nl] = '\0';
    const char *nm = slash + 1;
    if (!strncmp(ref, "component:", 10)) return 0;   /* component refs: v2 */
    char canon[128];
    if (!cbm_resource_canon_name(ns, nm, canon, sizeof(canon))) return 0;
    const char *label = !strncmp(ref, "api:", 4) ? "API" : "Resource";
    char qn[160]; snprintf(qn, sizeof(qn), "__%s__%s",
                           label[0] == 'A' ? "api" : "resource", canon);
    int64_t ref_id = upsert_ref_node(s, project, label, qn, canon);
    if (ref_id <= 0) return -1;
    char props[512];
    snprintf(props, sizeof(props),
             "{\"source\":\"catalog\",\"declared_ref\":\"%s\",\"canonical_ref\":\"%s\"}", ref, canon);
    cbm_edge_t e = {.project = project, .source_id = comp_id, .target_id = ref_id,
                    .type = edge_type, .properties_json = props};
    return cbm_store_insert_edge(s, &e) > 0 ? 0 : -1;
}
/* per-document handler reads github.com/project-slug, spec.type, and the three
 * ref lists via cbm_yaml_get_str / cbm_yaml_get_str_list, upserts the
 * CatalogComponent node, then loops emit_declared over dependsOn (DEPENDS_ON),
 * providesApis (DECLARES_PROVIDES), consumesApis (DECLARES_CONSUMES).
 * cbm_pass_catalog(ctx) resolves <root>/catalog-info.yaml from ctx, slurps it,
 * and runs for_each_document. Absent file → return 0 (no-op). */
```

- [ ] **Step 4: Register the pass** in `pipeline.c` — add the wrapper near line 809 and the table entry:

```c
static void predump_catalog(cbm_pipeline_ctx_t *ctx) { cbm_pass_catalog(ctx); }
/* in run_predump_passes passes[]: */
        {predump_catalog, "catalog", false},
/* and bump: */
    enum { PREDUMP_PASS_COUNT = 7 };
```

- [ ] **Step 5: Run to verify it passes** — `make test-catalog` — Expected: PASS.
- [ ] **Step 6: Commit** — `git commit -am "feat(pipeline): predump_catalog — ingest catalog-info.yaml declared deps"`

---

### Task 3: Declared cross-repo matchers

**Files:**
- Modify: `src/pipeline/pass_cross_repo.c` (add `match_declared_apis`, `match_declared_resources`; wire into `cbm_cross_repo_match_cancellable` after the `match_channels` call at ~1298)
- Modify: `src/pipeline/pass_cross_repo.h` (result counters)
- Test: `tests/test_cross_repo.c`

**Interfaces:**
- Produces: `CROSS_ASYNC_CALLS` where repo A `DECLARES_PROVIDES → API(canon)` and repo B `DECLARES_CONSUMES → API(canon)`; `CROSS_CHANNEL` (messaging transports) / `CROSS_DATASTORE` (registry-pg/mssql/redis4/es5) where two repos `DEPENDS_ON` the same canonical `Resource`. Both stamp `source:"catalog"`.
- Consumes: same store join pattern as `match_channels` (`src/pipeline/pass_cross_repo.c:836`).

- [ ] **Step 1: Write the failing test** — seed provider (`providesApis: api:registry-events/data-sync`) into project A and consumer (`consumesApis: api:registry-events/data-sync-topic`) into B; assert one `CROSS_ASYNC_CALLS` with `source:catalog`.

```c
TEST cross_repo_declared_api_join(void) {
    cross_repo_fixture_t fx; ASSERT(cross_repo_fixture_begin(&fx));
    ASSERT(seed_catalog_provider(&fx, "proj-a", "api:registry-events/data-sync"));
    ASSERT(seed_catalog_consumer(&fx, "proj-b", "api:registry-events/data-sync-topic")); /* alias */
    const char *targets[] = {"proj-b"};
    cbm_cross_repo_result_t r = cbm_cross_repo_match("proj-a", targets, 1);
    ASSERT_FALSE(r.failed);
    ASSERT_EQ(1, r.declared_api_edges);              /* canon join across alias spellings */
    cross_repo_fixture_end(&fx);
    PASS();
}
```

- [ ] **Step 2: Run to verify it fails** — `make test-cross_repo` — Expected: `declared_api_edges` is not a member of the result struct.

- [ ] **Step 3: Add result fields** in `pass_cross_repo.h`:

```c
    int declared_api_edges;        /* CROSS_ASYNC_CALLS from catalog provides/consumes */
    int declared_resource_edges;   /* CROSS_CHANNEL + CROSS_DATASTORE from catalog dependsOn */
```

- [ ] **Step 4: Implement the matchers** in `pass_cross_repo.c`, mirroring `match_channels`. `match_declared_apis`: for each `API` node in src with an inbound `DECLARES_PROVIDES`, look up an `API` node in tgt (same canonical `qualified_name`) with an inbound `DECLARES_CONSUMES`; on a hit, `insert_cross_edge(... "CROSS_ASYNC_CALLS" ...)` with `source:catalog`. `match_declared_resources`: for each `Resource` node in src with a `DEPENDS_ON`, find the same-QN `Resource` in tgt with a `DEPENDS_ON`; edge type = `CROSS_DATASTORE` when the canonical prefix is a datastore transport (`registry-pg/mssql/redis4/es5` → derived), else `CROSS_CHANNEL`.

- [ ] **Step 5: Wire into the entry point** after line 1298 (the `match_channels` block):

```c
        if (match_status == CR_RUN_OK) {
            match_status = add_match_count(&result.declared_api_edges,
                match_declared_apis(src_store, project, tgt_store, tgt, &run));
        }
        if (match_status == CR_RUN_OK) {
            match_status = add_match_count(&result.declared_resource_edges,
                match_declared_resources(src_store, project, tgt_store, tgt, &run));
        }
```

Also add both counters to the `total` sum at line ~1345.

- [ ] **Step 6: Run to verify it passes** — `make test-cross_repo` — Expected: PASS.
- [ ] **Step 7: Commit** — `git commit -am "feat(cross-repo): join catalog-declared APIs and resources into CROSS_* edges"`

---

### Task 4: Surface the counts in the MCP summary

**Files:**
- Modify: `src/mcp/mcp.c` → `append_cross_repo_summary` (adds the two new edge types to the emitted `cross_repo_links` object)
- Test: `tests/test_mcp.c` (extend the cross-repo summary assertion)

- [ ] **Step 1: Write the failing test** — assert the JSON summary includes `CROSS_ASYNC_CALLS` sourced from catalog after a declared join. Run: `make test-mcp` → FAIL.
- [ ] **Step 2: Implement** — extend the `edge_types` array `append_cross_repo_summary` walks so `declared_api_edges` / `declared_resource_edges` are reported alongside the code-fact counts. (The function already iterates a `cross_types` table; add the two entries.)
- [ ] **Step 3: Run** — `make test-mcp` → PASS.
- [ ] **Step 4: Commit** — `git commit -am "feat(mcp): report catalog-sourced cross-repo edge counts"`

---

## Self-Review

- **Spec coverage:** canonicalizer (Task 1), catalog ingestion with the multi-doc workaround and the explicit READS/WRITES deferral (Task 2), declared-ref cross-repo joins for both APIs and resources (Task 3), MCP surface (Task 4). The declared-vs-implemented **diff report** (a `dependency_drift` tool) is intentionally out of scope here — it's a follow-up that queries the `source` property this plan establishes; note it, don't build it.
- **Placeholder scan:** The one elision is the per-document handler body in Task 2 Step 3, described precisely (which annotations/keys it reads, which edge type each list maps to) — it composes only functions defined in this task and Task 1. Implement it against the accessor signatures in `foundation/yaml.h`.
- **Type consistency:** `cbm_resource_canon_name` signature (Task 1) matches its calls in Tasks 2–3. `declared_api_edges` / `declared_resource_edges` are declared in Task 3 Step 3 and consumed in Steps 5 and Task 4. Node/edge structs match `store/store.h` (`cbm_node_t`: project/label/name/qualified_name/file_path/…/properties_json; `cbm_edge_t`: project/source_id/target_id/type/properties_json).
- **Known risk to flag at execution:** the multi-document splitter in `for_each_document` is the fragile part — the existing parser was never exercised on `---`-separated input. Its test (Task 2 Step 1) uses a single-doc fixture; add a two-doc fixture before relying on it in production.

## Parity note (binding)

Task 1's rules and the standards-monorepo guardrail's `derive_canon` are one contract in two languages. A change to any prefix/suffix/separator rule must land in both repos in the same change, or the pre-commit gate and this ingestion pass will disagree about whether two refs are the same resource. Cross-link this file and `docs/rearch/catalog-domain-guardrails-plan.md` Task 2 in both PRs.
