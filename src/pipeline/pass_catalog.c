/*
 * pass_catalog.c — predump_catalog: ingest <repo_root>/catalog-info.yaml
 * into the project's graph store. See pass_catalog.h for the node/edge
 * contract and the scope this pass deliberately stops short of (alias-table
 * reconciliation, block-scalar READS/WRITES annotations, component: refs).
 */
#include "pipeline/pass_catalog.h"
#include "pipeline/canon_resource.h"
#include "foundation/yaml.h"
#include "graph_buffer/graph_buffer.h"
#include "store/store.h"

#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>

/* ── Emission sink ────────────────────────────────────────────────
 * The pass must emit through the SAME mechanism as sibling predump passes
 * (route-match, decorator_tags, ...): the in-memory graph buffer (gbuf),
 * which the pipeline dumps to a staging DB and atomic-renames over the
 * final DB. Writing straight to the store here would be discarded on
 * re-index, when the freshly-built staging DB replaces the final DB.
 *
 * cbm_pass_catalog_run_path (the testable seam used by tests/test_catalog.c)
 * still writes directly to the store, since it is documented and exercised
 * as a standalone entry point with no pipeline/gbuf in play. The node/edge
 * emission logic below is shared between both sinks through this small
 * vtable so the contract (labels, qualified_name forms, properties_json)
 * can't drift between the two paths. */
typedef struct {
    /* Returns the node's id (<=0 on failure). */
    int64_t (*upsert_node)(void *sink, const char *label, const char *name, const char *qn,
                           const char *properties_json);
    /* Returns the edge's id (<=0 on failure). */
    int64_t (*insert_edge)(void *sink, int64_t source_id, int64_t target_id, const char *type,
                           const char *properties_json);
    void *sink;
} catalog_emitter_t;

static int64_t gbuf_emit_upsert_node(void *sink, const char *label, const char *name,
                                     const char *qn, const char *properties_json) {
    return cbm_gbuf_upsert_node((cbm_gbuf_t *)sink, label, name, qn, "catalog-info.yaml", 0, 0,
                                properties_json);
}

static int64_t gbuf_emit_insert_edge(void *sink, int64_t source_id, int64_t target_id,
                                     const char *type, const char *properties_json) {
    return cbm_gbuf_insert_edge((cbm_gbuf_t *)sink, source_id, target_id, type, properties_json);
}

typedef struct {
    cbm_store_t *store;
    const char *project;
} store_sink_t;

static int64_t store_emit_upsert_node(void *sink_, const char *label, const char *name,
                                      const char *qn, const char *properties_json) {
    store_sink_t *sink = (store_sink_t *)sink_;
    cbm_node_t n = {0};
    n.project = sink->project;
    n.label = label;
    n.name = name;
    n.qualified_name = qn;
    n.file_path = "catalog-info.yaml";
    n.properties_json = properties_json;
    return cbm_store_upsert_node(sink->store, &n);
}

static int64_t store_emit_insert_edge(void *sink_, int64_t source_id, int64_t target_id,
                                      const char *type, const char *properties_json) {
    store_sink_t *sink = (store_sink_t *)sink_;
    cbm_edge_t e = {0};
    e.project = sink->project;
    e.source_id = source_id;
    e.target_id = target_id;
    e.type = type;
    e.properties_json = properties_json;
    return cbm_store_insert_edge(sink->store, &e);
}

/* True if `p` begins a YAML document-start marker line: exactly three
 * dashes followed by end-of-line (\n or \0), a lone \r (CRLF line ending),
 * or whitespace/'#' introducing trailing content (e.g. "--- # comment").
 * Deliberately excludes four-or-more dashes ("----") and "---foo", since
 * p[3] isn't in the accepted set for either. */
static int is_doc_separator(const char *p) {
    if (strncmp(p, "---", 3) != 0) {
        return 0;
    }
    char c = p[3];
    return c == '\n' || c == '\0' || c == '\r' || c == ' ' || c == '\t' || c == '#';
}

/* Split a multi-document YAML buffer on lines starting with "---" (see
 * is_doc_separator for the exact grammar accepted, including CRLF line
 * endings and trailing comments); call fn per doc. `buf` is mutated in
 * place (temporary NUL splices, restored before returning) so callers must
 * own a writable copy. Stops early and returns fn's result the first time
 * fn returns non-zero. */
static int for_each_document(char *buf, int (*fn)(const char *doc, void *ctx), void *ctx) {
    char *start = buf, *p = buf;
    int rc = 0;
    for (;;) {
        char *nl = strchr(p, '\n');
        int is_sep = is_doc_separator(p);
        if (is_sep || !nl) {
            char *end = is_sep ? p : (nl ? nl + 1 : p + strlen(p));
            char saved = *end;
            *end = '\0';
            if (end > start) {
                rc = fn(start, ctx);
            }
            *end = saved;
            if (rc || !nl) {
                break;
            }
            start = p = (is_sep ? (nl ? nl + 1 : end) : nl + 1);
        } else {
            p = nl + 1;
        }
    }
    return rc;
}

/* Upsert the canonical Resource/API node; return its id (<=0 on failure). */
static int64_t upsert_ref_node(const catalog_emitter_t *em, const char *label, const char *qn,
                               const char *name) {
    return em->upsert_node(em->sink, label, name, qn, "{\"source\":\"catalog\"}");
}

/* Emit one declared edge (component_id -> ref node) of the given type.
 * ref is one of "resource:ns/name", "api:ns/name", or "component:..."
 * (component refs are v2 — skipped here). Returns 0 on success or on a
 * deliberate skip (malformed/unsupported ref), -1 on an emit failure. */
static int emit_declared(const catalog_emitter_t *em, int64_t comp_id, const char *edge_type,
                         const char *ref) {
    const char *body = strchr(ref, ':');
    if (!body) {
        return 0;
    }
    body++;
    const char *slash = strchr(body, '/');
    if (!slash) {
        return 0;
    }
    char ns[64];
    size_t ns_len = (size_t)(slash - body);
    if (ns_len >= sizeof(ns)) {
        return 0;
    }
    memcpy(ns, body, ns_len);
    ns[ns_len] = '\0';
    const char *nm = slash + 1;
    if (!strncmp(ref, "component:", 10)) {
        return 0; /* component refs: v2, deliberately deferred */
    }

    char canon[128];
    if (!cbm_resource_canon_name(ns, nm, canon, sizeof(canon))) {
        return 0;
    }

    bool is_api = !strncmp(ref, "api:", 4);
    const char *label = is_api ? "API" : "Resource";
    char qn[160];
    int qn_wrote = snprintf(qn, sizeof(qn), "__%s__%s", is_api ? "api" : "resource", canon);
    if (qn_wrote < 0 || (size_t)qn_wrote >= sizeof(qn)) {
        return 0; /* qualified_name would be truncated: skip rather than mint a mangled node */
    }

    int64_t ref_id = upsert_ref_node(em, label, qn, canon);
    if (ref_id <= 0) {
        return -1;
    }

    char props[512];
    int props_wrote = snprintf(
        props, sizeof(props),
        "{\"source\":\"catalog\",\"declared_ref\":\"%s\",\"canonical_ref\":\"%s\"}", ref, canon);
    if (props_wrote < 0 || (size_t)props_wrote >= sizeof(props)) {
        return 0; /* properties_json would be truncated: skip the edge rather than persist malformed JSON */
    }
    return em->insert_edge(em->sink, comp_id, ref_id, edge_type, props) > 0 ? 0 : -1;
}

/* Emit every ref-list entry at `path` (e.g. "spec.dependsOn") as an edge of
 * `edge_type` from comp_id. Returns 0 on success, -1 if any emit failed. */
static int emit_ref_list(const cbm_yaml_node_t *root, const catalog_emitter_t *em, int64_t comp_id,
                         const char *path, const char *edge_type) {
    enum { MAX_REFS = 128 };
    const char *refs[MAX_REFS];
    int n = cbm_yaml_get_str_list(root, path, refs, MAX_REFS);
    int rc = 0;
    for (int i = 0; i < n; i++) {
        if (refs[i] && emit_declared(em, comp_id, edge_type, refs[i]) != 0) {
            rc = -1;
        }
    }
    return rc;
}

typedef struct {
    const catalog_emitter_t *em;
    const char *project; /* used for the CatalogComponent name/qualified_name */
} catalog_doc_ctx_t;

/* Per-document handler: only `kind: Component` documents carry the
 * dependsOn/providesApis/consumesApis lists this pass ingests. Any other
 * kind (Resource, API, ...) in the same multi-doc file is silently
 * skipped — v1 mints Resource/API nodes only as edge targets discovered
 * via a Component's declared refs, never from a standalone declaration. */
static int handle_document(const char *doc, void *vctx) {
    catalog_doc_ctx_t *dc = (catalog_doc_ctx_t *)vctx;
    cbm_yaml_node_t *root = cbm_yaml_parse(doc, (int)strlen(doc));
    if (!root) {
        return 0; /* malformed doc: skip, not fatal to the whole file */
    }

    const char *kind = cbm_yaml_get_str(root, "kind");
    if (!kind || strcmp(kind, "Component") != 0) {
        cbm_yaml_free(root);
        return 0;
    }

    /* CatalogComponent qualified_name is keyed by the project the pass is
     * running for, not by a catalog-info.yaml annotation: cbm_yaml_parse
     * (foundation/yaml.h) resolves paths by splitting on every literal '.'
     * in the query, so a key that itself contains dots — like the
     * `github.com/project-slug` annotation — cannot be looked up through
     * the public dot-path accessors (`metadata.annotations.github.com...`
     * splits into segments that don't match the stored key). Reading that
     * annotation would need a parser change out of scope for this pass;
     * the project name is already the project's slug in every call site
     * (both cbm_pass_catalog's ctx->project_name and the test seam's
     * `project` argument), so it is a correct, deterministic stand-in. */
    char comp_qn[300];
    int comp_qn_wrote = snprintf(comp_qn, sizeof(comp_qn), "__component__%s", dc->project);
    if (comp_qn_wrote < 0 || (size_t)comp_qn_wrote >= sizeof(comp_qn)) {
        cbm_yaml_free(root);
        return -1; /* qualified_name would be truncated: skip the whole document rather than mint a mangled component node */
    }
    int64_t comp_id = dc->em->upsert_node(dc->em->sink, "CatalogComponent", dc->project, comp_qn,
                                         "{\"source\":\"catalog\"}");
    if (comp_id <= 0) {
        cbm_yaml_free(root);
        return -1;
    }

    int rc = 0;
    rc |= emit_ref_list(root, dc->em, comp_id, "spec.dependsOn", "DEPENDS_ON");
    rc |= emit_ref_list(root, dc->em, comp_id, "spec.providesApis", "DECLARES_PROVIDES");
    rc |= emit_ref_list(root, dc->em, comp_id, "spec.consumesApis", "DECLARES_CONSUMES");

    cbm_yaml_free(root);
    return rc;
}

/* Slurp a whole file into a NUL-terminated heap buffer. Returns NULL (and
 * leaves *out_missing set) when the file does not exist — that is the
 * pass's deliberate no-op case, not an error. */
static char *slurp_file(const char *path, bool *out_missing) {
    *out_missing = false;
    FILE *f = fopen(path, "rb");
    if (!f) {
        *out_missing = true;
        return NULL;
    }
    if (fseek(f, 0, SEEK_END) != 0) {
        fclose(f);
        return NULL;
    }
    long sz = ftell(f);
    if (sz < 0) {
        fclose(f);
        return NULL;
    }
    rewind(f);
    char *buf = malloc((size_t)sz + 1);
    if (!buf) {
        fclose(f);
        return NULL;
    }
    size_t rd = fread(buf, 1, (size_t)sz, f);
    fclose(f);
    buf[rd] = '\0';
    return buf;
}

int cbm_pass_catalog_run_path(const char *project, const char *catalog_path) {
    if (!project || !catalog_path) {
        return -1;
    }

    bool missing = false;
    char *buf = slurp_file(catalog_path, &missing);
    if (!buf) {
        return missing ? 0 : -1; /* absent file: no-op, not an error */
    }

    cbm_store_t *store = cbm_store_open(project);
    if (!store) {
        free(buf);
        return -1;
    }

    /* nodes.project is a foreign key into projects(name). The predump path
     * this pass is wired into runs on the in-memory graph buffer, which
     * doesn't need a projects row until it's dumped to the store — but this
     * pass writes the store directly (per the node/edge contract), so it
     * must ensure the row exists first. Only create it if missing: this
     * pass must never clobber indexed_at/root_path a real indexing run
     * already recorded. */
    cbm_project_t existing = {0};
    int existing_rc = cbm_store_get_project(store, project, &existing);
    if (existing_rc == CBM_STORE_OK) {
        cbm_project_free_fields(&existing);
    } else if (cbm_store_upsert_project(store, project, "") != CBM_STORE_OK) {
        cbm_store_close(store);
        free(buf);
        return -1;
    }

    store_sink_t sink = {.store = store, .project = project};
    catalog_emitter_t em = {
        .upsert_node = store_emit_upsert_node, .insert_edge = store_emit_insert_edge, .sink = &sink};
    catalog_doc_ctx_t dc = {.em = &em, .project = project};
    int rc = for_each_document(buf, handle_document, &dc);

    cbm_store_close(store);
    free(buf);
    return rc;
}

/* Real pipeline entry point: emits through ctx->gbuf (the SAME in-memory
 * graph buffer sibling predump passes like route-match write to), so
 * catalog nodes/edges land in the staging DB and survive the
 * staging->final atomic rename on re-index. Deliberately does NOT delegate
 * to cbm_pass_catalog_run_path, which writes straight to the store and
 * would be discarded when the next index's staging DB replaces the final
 * DB. */
void cbm_pass_catalog(cbm_pipeline_ctx_t *ctx) {
    if (!ctx || !ctx->repo_path || !ctx->project_name || !ctx->gbuf) {
        return;
    }
    char path[4096];
    int written = snprintf(path, sizeof(path), "%s/catalog-info.yaml", ctx->repo_path);
    if (written <= 0 || (size_t)written >= sizeof(path)) {
        return;
    }

    bool missing = false;
    char *buf = slurp_file(path, &missing);
    if (!buf) {
        return; /* absent file: no-op, not an error */
    }

    catalog_emitter_t em = {
        .upsert_node = gbuf_emit_upsert_node, .insert_edge = gbuf_emit_insert_edge, .sink = ctx->gbuf};
    catalog_doc_ctx_t dc = {.em = &em, .project = ctx->project_name};
    (void)for_each_document(buf, handle_document, &dc);

    free(buf);
}
